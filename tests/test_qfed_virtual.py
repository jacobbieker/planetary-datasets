"""QFED references: tiny local netCDF4 files stand in for NCCS, no network."""

from __future__ import annotations

import datetime as dt
import json
import pathlib
import threading
import time

import h5py
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.virtualized import earthdata_virtual as ev
from planetary_datasets.providers.virtualized import qfed
from planetary_datasets.providers.virtualized.earthdata_virtual import virtual_dataset

NY, NX = 4, 6


def write_file(path: pathlib.Path, day: dt.date, seed: float) -> None:
    """A file shaped like QFED's: biomass and a part, lat, lon, minutes since the day at noon."""
    with h5py.File(path, "w") as f:
        lat = f.create_dataset("lat", data=np.linspace(-1.5, 1.5, NY))
        lon = f.create_dataset("lon", data=np.linspace(0.0, 5.0, NX))
        t = f.create_dataset("time", data=np.array([0], dtype="int32"))
        t.attrs["units"] = f"minutes since {day:%Y-%m-%d} 12:00:00"
        for scale, name in ((t, "time"), (lat, "lat"), (lon, "lon")):
            scale.make_scale(name)
        for name in ("biomass", "biomass_gl"):
            data = np.full((1, NY, NX), seed, dtype="float32")
            d = f.create_dataset(name, data=data, chunks=(1, 2, 3), compression="gzip")
            for axis, scale in enumerate((t, lat, lon)):
                d.dims[axis].attach_scale(scale)


@pytest.fixture
def source(tmp_path):
    """Local copies of 17 files for each requested day; the provider's opener reads them."""
    state = {"calls": [], "peak": 0, "running": 0, "lock": threading.Lock()}

    def make(*days: dt.date) -> None:
        for day in days:
            for i, species in enumerate(qfed.SPECIES):
                path = tmp_path / pathlib.Path(qfed.file_url(species, day)).name
                write_file(path, day, float(i))

    def opener(url: str) -> xr.Dataset:
        with state["lock"]:
            state["running"] += 1
            state["peak"] = max(state["peak"], state["running"])
        time.sleep(0.01)
        try:
            state["calls"].append(url)
            path = tmp_path / url.rsplit("/", 1)[1]
            ds = virtual_dataset(path, loadable_variables=["lat", "lon", "time"])
            return ds.vz.rename_paths(lambda p, url=url: url)
        finally:
            with state["lock"]:
                state["running"] -= 1

    state["make"], state["opener"] = make, opener
    return state


def listing(days_by_root: dict[str, list[dt.date]], partial: dict | None = None):
    """A lister returning the files of the given days (all species unless ``partial``)."""
    partial = partial or {}

    def lister(root: str, year: int, month: int) -> list[str]:
        names = []
        for day in days_by_root.get(root, []):
            if (day.year, day.month) == (year, month):
                species = partial.get(day, qfed.SPECIES)
                names += [f"qfed2.emis_{s}.061.{day:%Y%m%d}.nc4" for s in species]
        return names

    return lister


@pytest.fixture
def provider(local_config, source):
    """A provider reading the local files, in a local store."""
    days = [dt.date(2025, 12, 30), dt.date(2025, 12, 31)]
    source["make"](*days, dt.date(2026, 12, 6), dt.date(2026, 12, 7))
    lister = listing(
        {qfed.ARCHIVE: days, qfed.ROLLING: [dt.date(2026, 12, 6), dt.date(2026, 12, 7)]}
    )
    p = qfed.QfedProvider(config=local_config, opener=source["opener"], lister=lister)
    return p


def stored(provider) -> xr.Dataset:
    """The store as written (not decoded)."""
    return xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        consolidated=False,
        mask_and_scale=False,
    )


def test_a_day_is_one_step_of_species_prefixed_variables(provider):
    """Seventeen files become one step; variables are named <species>_<variable>."""
    assert provider.run_days([pd.Timestamp("2025-12-30")]) == 1
    ds = stored(provider)
    assert ds.sizes["time"] == 1 and ds.time.values[0] == np.datetime64("2025-12-30T12:00", "ns")
    assert len(ds.data_vars) == 2 * len(qfed.SPECIES)
    assert {"bc_biomass", "so2_biomass_gl"} <= set(ds.data_vars)
    assert ds["bc_biomass"].dims == ("time", "lat", "lon")


def test_references_point_at_nccs_and_a_rerun_opens_nothing(provider, source):
    """Chunks are the NCCS files; a stored day is skipped before any file is opened."""
    provider.run_days([pd.Timestamp("2025-12-30")])
    locations = set(
        provider.get_icechunk_repo().readonly_session("main").all_virtual_chunk_locations()
    )
    assert locations and all(loc.startswith(f"{qfed.ARCHIVE}/Y2025/M12/") for loc in locations)
    before = len(source["calls"])
    assert provider.run_days([pd.Timestamp("2025-12-30")]) == 0
    assert len(source["calls"]) == before


def test_connections_are_capped(provider, source, monkeypatch):
    """Files of several days open at once but never more than CONNECTIONS together."""
    monkeypatch.setattr(qfed, "CONNECTIONS", 4)
    provider.run_days([pd.Timestamp("2025-12-30"), pd.Timestamp("2025-12-31")])
    assert 1 < source["peak"] <= 4


def test_unpublished_day_is_skipped_and_logged_not_written(provider):
    """A day with no files is not an error and writes nothing."""
    assert provider.run_days([pd.Timestamp("2026-06-01")]) == 0


def test_a_partial_archive_day_raises(local_config, source):
    """Some of the 17 files missing in the archive is an error, not a skipped day."""
    day = dt.date(2025, 12, 30)
    lister = listing({qfed.ARCHIVE: [day]}, partial={day: qfed.SPECIES[:5]})
    p = qfed.QfedProvider(config=local_config, opener=source["opener"], lister=lister)
    with pytest.raises(RuntimeError, match="only 5 of 17"):
        p.run_days([pd.Timestamp(day)])


def test_a_partial_rolling_day_waits(local_config, source):
    """The newest rolling day may still be filling: it waits for the next run."""
    day = dt.date(2026, 12, 7)
    lister = listing({qfed.ROLLING: [day]}, partial={day: qfed.SPECIES[:5]})
    p = qfed.QfedProvider(config=local_config, opener=source["opener"], lister=lister)
    assert p.run_days([pd.Timestamp(day)]) == 0 and source["calls"] == []


def serve_locally(monkeypatch, source_dir: pathlib.Path):
    """Make ``requests.get`` serve the local files by name."""
    import requests

    class Reply:
        def __init__(self, path):
            self.data = path.read_bytes()
            self.headers = {"Content-Length": str(len(self.data))}

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def raise_for_status(self):
            pass

        def iter_content(self, size):
            yield self.data

    monkeypatch.setattr(
        requests, "get", lambda url, **kw: Reply(source_dir / url.rsplit("/", 1)[1])
    )


def test_rolling_days_are_bytes_with_raw_copies_after_the_archive(provider, tmp_path, monkeypatch):
    """The archive goes in first; rolling days are copied raw, hashed, and stored as chunks."""
    import hashlib

    serve_locally(monkeypatch, tmp_path)
    raw = tmp_path / "raw"
    with pytest.raises(RuntimeError, match="archive.*must be in the store"):
        provider.run_rolling(raw, today=dt.date(2026, 12, 8))
    assert provider.run_days([pd.Timestamp("2025-12-30"), pd.Timestamp("2025-12-31")]) == 2
    assert provider.run_rolling(raw, today=dt.date(2026, 12, 8)) == 2
    assert provider.run_rolling(raw, today=dt.date(2026, 12, 8)) == 0  # idempotent
    rows = [json.loads(line) for line in (raw / "manifest.jsonl").read_text().splitlines()]
    assert len(rows) == 2 * len(qfed.SPECIES)
    for row in rows:
        assert hashlib.sha256((raw / row["name"]).read_bytes()).hexdigest() == row["sha256"]
        assert (raw / row["name"]).read_bytes() == (tmp_path / row["name"]).read_bytes()
    ds = stored(provider)
    assert ds.sizes["time"] == 4
    assert bool((np.diff(ds.time.values) > np.timedelta64(0, "ns")).all())
    assert str(ds.time.values[-1]).startswith("2026-12-07T12:00")
    # bytes equal the source values, unmasked, and sit beside references with the same dtype
    assert float(ds["bc_biomass"].isel(time=-1).values.mean()) == float(qfed.SPECIES.index("bc"))
    assert ds["bc_biomass"].dtype == np.float32
    attrs = json.loads(ds.attrs[qfed.UNPUBLISHED_ATTR])
    assert list(attrs) == ["2026-01-01..2026-12-05"]
    assert next(iter(attrs.values())).startswith("not published")


def test_a_rolling_day_older_than_the_store_is_refused(provider, source, tmp_path, monkeypatch):
    """Bytes are never written out of time order."""
    serve_locally(monkeypatch, tmp_path)
    provider.run_days([pd.Timestamp("2025-12-30"), pd.Timestamp("2025-12-31")])
    provider.run_rolling(tmp_path / "raw", today=dt.date(2026, 12, 8))
    source["make"](dt.date(2026, 12, 5))
    paths = provider.fetch_raw(dt.date(2026, 12, 5), tmp_path / "raw")
    with pytest.raises(ev.GranuleRefused):
        provider.commit_local(provider.local_dataset(paths), dt.date(2026, 12, 5))


def test_open_remote_backs_off_and_then_raises(local_config, monkeypatch):
    """Transfer errors are retried with growing pauses and then raised."""
    import virtualizarr as vz

    pauses = []
    p = qfed.QfedProvider(config=local_config, sleep=pauses.append)

    def boom(*args, **kwargs):
        raise OSError("slow down")

    monkeypatch.setattr(vz, "open_virtual_dataset", boom)
    with pytest.raises(OSError, match="slow down"):
        p.open_remote(qfed.file_url("bc", dt.date(2025, 12, 30)))
    assert pauses == [5.0, 10.0, 20.0]


def test_older_day_is_refused_unless_the_provider_sorts_afterwards(provider, monkeypatch):
    """The base guard still refuses an older day when out-of-order mode is off."""
    monkeypatch.setattr(qfed.QfedProvider, "append_any_order", False)
    provider.run_days([pd.Timestamp("2025-12-31")])
    with pytest.raises(ev.GranuleRefused, match="oldest first"):
        provider.run_partition(pd.Timestamp("2025-12-30"))
