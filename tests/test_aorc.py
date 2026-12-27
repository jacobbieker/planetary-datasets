from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr
from helpers import read_store  # noqa: F401

from planetary_datasets.providers.virtualized import aorc as mod
from planetary_datasets.providers.virtualized.aorc import AorcProvider

NT, NY, NX = 10, 4, 6


def _write_source(root, year):
    """A tiny Zarr v2 store shaped like an AORC year (packed int16, float _FillValue coords)."""
    group = zarr.open_group(str(root / f"{year}.zarr"), mode="w", zarr_format=2)
    seconds = (pd.Timestamp(f"{year}-01-01") + pd.to_timedelta(np.arange(NT), "h")).astype(
        "datetime64[s]"
    )
    for name, values, dims in (
        ("time", seconds.astype("int64").astype("float64"), ["time"]),
        ("latitude", np.linspace(25, 26, NY), ["latitude"]),
        ("longitude", np.linspace(-125, -124, NX), ["longitude"]),
    ):
        arr = group.create_array(name, data=values, chunks=(len(values),))
        arr.attrs.update({"_ARRAY_DIMENSIONS": dims, "_FillValue": -32767.0})
    for k, name in enumerate(mod.VARIABLES):
        arr = group.create_array(
            name,
            data=np.full((NT, NY, NX), 2800 + k, dtype="int16"),
            chunks=(NT, NY, NX),
            compressors=None,
        )
        arr.attrs.update(
            {
                "_ARRAY_DIMENSIONS": ["time", "latitude", "longitude"],
                "_FillValue": -32767,
                "scale_factor": 0.1,
            }
        )


def _consolidate(root, year):
    zarr.consolidate_metadata(str(root / f"{year}.zarr"))


def test_regenerated_years_are_gated(local_config):
    assert 2024 not in mod.REGENERATED_YEARS and 2025 in mod.REGENERATED_YEARS
    provider = AorcProvider()
    with pytest.raises(ValueError, match="not a regenerated"):
        provider.fetch(pd.Timestamp("2024-01-01"))
    assert provider.fetch(pd.Timestamp("2025-01-01")) == [mod.year_url(2025)]


def _patch_source(monkeypatch, tmp_path):
    from obstore.store import LocalStore
    from virtualizarr.registry import ObjectStoreRegistry

    src = tmp_path / "src"
    src.mkdir()
    _write_source(src, 2025)
    _consolidate(src, 2025)
    monkeypatch.setattr(mod, "year_url", lambda year: f"file://{src}/{year}.zarr")
    monkeypatch.setattr(mod, "_registry", lambda: ObjectStoreRegistry({"file://": LocalStore()}))
    monkeypatch.setattr(
        mod, "_source_group", lambda year: zarr.open_group(str(src / f"{year}.zarr"), mode="r")
    )
    monkeypatch.setattr(AorcProvider, "virtual_bucket", f"file://{src}/")
    monkeypatch.setattr(mod, "REGENERATED_YEARS", (2025,))
    return src


def test_dagster_partitions_are_the_regenerated_years():
    from dags.assets.aorc import YEARLY

    keys = YEARLY.get_partition_keys()
    assert len(keys) == len(mod.REGENERATED_YEARS) and "2024-01-01" not in keys


def test_year_group_roundtrip(local_config, tmp_path, monkeypatch):
    src = _patch_source(monkeypatch, tmp_path)
    provider = AorcProvider()
    day = pd.Timestamp("2025-01-01")
    assert provider.run_partition(day)
    assert not provider.run_partition(day)
    assert mod.stored_years(provider.get_icechunk_repo()) == {2025}

    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        group="2025",
        consolidated=False,
    )
    assert ds.sizes == {"time": NT, "latitude": NY, "longitude": NX}
    assert ds.time.values[0] == np.datetime64("2025-01-01T00:00")
    assert float(ds["TMP_2maboveground"].isel(time=0, latitude=0, longitude=0)) == 2805 * 0.1
    assert "CC BY" not in ds.attrs["license"] and "NOAA" in ds.attrs["license"]


def test_references_are_virtual_and_fingerprinted(local_config, tmp_path, monkeypatch):
    import zarr

    src = _patch_source(monkeypatch, tmp_path)
    provider = AorcProvider()
    assert provider.run_partition(pd.Timestamp("2025-01-01"))
    repo = provider.get_icechunk_repo()
    session = repo.readonly_session("main")
    locations = session.all_virtual_chunk_locations()
    assert len(locations) == len(mod.VARIABLES) and all(str(src) in loc for loc in locations)
    store_bytes = sum(
        p.stat().st_size
        for p in pathlib.Path(local_config.store_path(provider.store_prefix)).rglob("*")
        if p.is_file() and "chunks" in p.parts
    )
    source_bytes = sum(
        p.stat().st_size for p in (src / "2025.zarr" / "TMP_2maboveground").iterdir()
    )
    assert store_bytes < source_bytes
    group = zarr.open_group(session.store, mode="r", zarr_format=3)
    assert group["2025"].attrs["source_zmetadata_etag"]
    assert mod.verify_years(repo) == []
    (src / "2025.zarr" / ".zmetadata").write_text("{}")
    assert mod.verify_years(repo) == [2025]


def test_commit_retries_after_a_conflict(local_config, tmp_path, monkeypatch):
    import icechunk

    _patch_source(monkeypatch, tmp_path)
    provider = AorcProvider()
    repo = provider.get_icechunk_repo()
    real = icechunk.Session.commit
    calls = []

    def flaky(self, *args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise icechunk.ConflictError("simulated")
        return real(self, *args, **kwargs)

    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    monkeypatch.setattr(icechunk.Session, "commit", flaky)
    assert provider.write_to_icechunk(repo, mod.year_dataset(2025))
    assert len(calls) == 2
    assert not provider.write_to_icechunk(repo, mod.year_dataset(2025))


def test_a_concurrent_duplicate_commit_is_rejected(local_config, tmp_path, monkeypatch):
    import icechunk

    _patch_source(monkeypatch, tmp_path)
    provider = AorcProvider()
    repo = provider.get_icechunk_repo()
    real = icechunk.Session.commit
    state = {"raced": False}

    def racing(self, *args, **kwargs):
        if not state["raced"]:
            state["raced"] = True
            rival = repo.writable_session("main")
            mod.year_dataset(2025).vz.to_icechunk(rival.store, group="2025", mode="w")
            real(rival, "rival writer")
        return real(self, *args, **kwargs)

    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    monkeypatch.setattr(icechunk.Session, "commit", racing)
    assert not provider.write_to_icechunk(repo, mod.year_dataset(2025))
    messages = [c.message for c in repo.ancestry(branch="main")]
    assert sum("rival writer" in m for m in messages) == 1
    assert not any(m.startswith("aorc-1km: 2025") for m in messages)


def test_verify_years_flags_a_changed_last_modified_alone(local_config, tmp_path, monkeypatch):
    _patch_source(monkeypatch, tmp_path)
    provider = AorcProvider()
    assert provider.run_partition(pd.Timestamp("2025-01-01"))
    repo = provider.get_icechunk_repo()
    real = mod.source_fingerprint
    monkeypatch.setattr(
        mod,
        "source_fingerprint",
        lambda year: {**real(year), "source_zmetadata_last_modified": "2030-01-01T00:00:00"},
    )
    assert mod.verify_years(repo) == [2025]
