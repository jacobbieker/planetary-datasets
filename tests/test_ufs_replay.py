from __future__ import annotations

import datetime
import os
import time

import icechunk
import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr

from planetary_datasets.providers.virtualized import ufs_replay as mod
from planetary_datasets.providers.virtualized.ufs_replay import UfsReplayProvider

NT, NY, NX = 8, 3, 4


def _write_source(root):
    """A tiny Zarr v2 store shaped like GEFSv13 Replay: 3-hourly, one chunk per time step."""
    path = root / "fv3.zarr"
    group = zarr.open_group(str(path), mode="w", zarr_format=2)

    def add(name, data, dims, chunks=None, **attrs):
        chunks = chunks or data.shape
        arr = group.create_array(name, data=data, chunks=chunks, compressors=None)
        arr.attrs.update({"_ARRAY_DIMENSIONS": dims, **attrs})

    time_units = "hours since 1993-12-31 18:00:00"
    steps = np.arange(NT, dtype="int64") * 3
    add("time", steps, ["time"], (NT // 2,), units=time_units, calendar="proleptic_gregorian")
    add("cftime", steps, ["time"], (NT // 2,), units=time_units, calendar="julian")
    add("ftime", np.where(np.arange(NT) % 2 == 0, -6, -3), ["time"], (NT // 2,), units="hours")
    add("grid_xt", np.arange(NX) * 0.25, ["grid_xt"])
    add("grid_yt", np.arange(NY) * 0.25, ["grid_yt"])
    dims = ["time", "grid_yt", "grid_xt"]
    add("tmp2m", np.full((NT, NY, NX), 280.0, "f4"), dims, (1, NY, NX), units="K")
    add("snod", np.full((NT, NY, NX), 0.5, "f4"), dims, (1, NY, NX), units="m")
    add("clwmr", np.zeros((NT, NY, NX), "f4"), dims, (1, NY, NX))
    (path / "time" / "2").write_bytes(b"stray")
    zarr.consolidate_metadata(str(path), zarr_format=2)
    return path


def _patch_source(monkeypatch, tmp_path):
    from obstore.store import LocalStore
    from virtualizarr.registry import ObjectStoreRegistry

    src = tmp_path / "src"
    src.mkdir()
    path = _write_source(src)
    monkeypatch.setattr(mod, "_registry", lambda: ObjectStoreRegistry({"file://": LocalStore()}))
    monkeypatch.setattr(UfsReplayProvider, "source", f"file://{path}")
    monkeypatch.setattr(UfsReplayProvider, "virtual_bucket", f"file://{src}/")
    return src


def test_references_roundtrip_and_skip_unlisted_variables(local_config, tmp_path, monkeypatch):
    src = _patch_source(monkeypatch, tmp_path)
    provider = UfsReplayProvider()
    assert provider.run_partition(mod.START)
    assert not provider.run_partition(mod.START)
    repo = provider.get_icechunk_repo()
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert {"tmp2m", "snod"} <= set(ds.data_vars) and "clwmr" not in ds
    assert ds.sizes == {"time": NT, "grid_yt": NY, "grid_xt": NX}
    assert ds.time.values[0] == np.datetime64("1993-12-31T18:00")
    assert float(ds["tmp2m"].isel(time=0, grid_yt=0, grid_xt=0)) == 280.0
    assert "CC BY 4.0" in ds.attrs["license"] and "psl.noaa.gov" in ds.attrs["attribution"]
    locations = repo.readonly_session("main").all_virtual_chunk_locations()
    assert locations and all(str(src) in loc for loc in locations)
    assert provider.missing_timesteps([mod.START]) == []


def test_missing_source_fails_and_writes_nothing(local_config, tmp_path, monkeypatch):
    _patch_source(monkeypatch, tmp_path)
    monkeypatch.setattr(UfsReplayProvider, "source", f"file://{tmp_path}/absent.zarr")
    provider = UfsReplayProvider()
    with pytest.raises(Exception):
        provider.run_partition(mod.START)
    assert not mod.is_written(provider.get_icechunk_repo())


def test_commit_retries_after_a_conflict(local_config, tmp_path, monkeypatch):
    import icechunk

    _patch_source(monkeypatch, tmp_path)
    provider = UfsReplayProvider()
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
    assert provider.write_to_icechunk(repo, provider.process([provider.source], mod.START))
    assert len(calls) == 2


def test_variable_list_has_no_duplicates():
    assert len(set(mod.VARIABLES)) == len(mod.VARIABLES)
    assert not set(mod.VARIABLES) & set(mod.LOADABLE)


def _open(provider):
    return xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )


def test_time_axis_first_last_and_three_hourly_spacing(local_config, tmp_path, monkeypatch):
    _patch_source(monkeypatch, tmp_path)
    provider = UfsReplayProvider()
    assert provider.run_partition(mod.START)
    times = pd.DatetimeIndex(_open(provider).time.values)
    assert len(times) == NT
    assert times[0] == pd.Timestamp("1993-12-31 18:00")
    assert times[-1] == pd.Timestamp("1993-12-31 18:00") + pd.Timedelta(hours=3 * (NT - 1))
    assert set(np.diff(times)) == {np.timedelta64(3, "h")}
    assert times.is_monotonic_increasing


def test_cftime_and_ftime_round_trip(local_config, tmp_path, monkeypatch):
    _patch_source(monkeypatch, tmp_path)
    provider = UfsReplayProvider()
    assert provider.run_partition(mod.START)
    ds = _open(provider)
    assert ds.cftime.sizes == {"time": NT}
    assert ds.cftime.values[0].isoformat().startswith("1993-12-31T18:00")
    assert ds.cftime.values[-1] - ds.cftime.values[0] == datetime.timedelta(hours=3 * (NT - 1))
    assert ds.ftime.attrs["units"] == "hours"
    assert list(ds.ftime.values) == [-6, -3] * (NT // 2)
    assert "source quirk" in ds.ftime.attrs["source_note"]
    assert "-6" in ds.attrs["ftime_note"]


def test_one_chunk_per_time_step_is_referenced_for_every_variable(
    local_config, tmp_path, monkeypatch
):
    src = _patch_source(monkeypatch, tmp_path)
    provider = UfsReplayProvider()
    assert provider.run_partition(mod.START)
    locations = provider.get_icechunk_repo().readonly_session("main").all_virtual_chunk_locations()
    root = f"file://{src}/fv3.zarr"
    expected = {f"{root}/{name}/{step}.0.0" for name in ("tmp2m", "snod") for step in range(NT)}
    assert set(locations) == expected
    assert len(locations) == len(expected)


def test_a_source_chunk_replaced_after_listing_fails_to_read(local_config, tmp_path, monkeypatch):
    src = _patch_source(monkeypatch, tmp_path)
    provider = UfsReplayProvider()
    assert provider.run_partition(mod.START)
    assert float(_open(provider)["tmp2m"].isel(time=0, grid_yt=0, grid_xt=0)) == 280.0
    chunk = src / "fv3.zarr" / "tmp2m" / "0.0.0"
    os.utime(chunk, (chunk.stat().st_atime, time.time() + 100))
    with pytest.raises(icechunk.StorageError, match="checksum"):
        float(_open(provider)["tmp2m"].isel(time=0, grid_yt=0, grid_xt=0))


def test_writing_without_processing_first_is_refused(local_config, tmp_path, monkeypatch):
    _patch_source(monkeypatch, tmp_path)
    provider = UfsReplayProvider()
    with pytest.raises(RuntimeError, match="listing time"):
        provider.write_to_icechunk(
            provider.get_icechunk_repo(), mod.source_dataset(source=provider.source)
        )
    assert not mod.is_written(provider.get_icechunk_repo())
