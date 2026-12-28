from __future__ import annotations

import os
import time

import icechunk
import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr

from planetary_datasets.providers.virtualized import conus404 as mod
from planetary_datasets.providers.virtualized.conus404 import Conus404Provider

NT, NY, NX = 6, 3, 4


def _write_source(root):
    """A tiny Zarr v2 store shaped like CONUS404 hourly, with one unreferenced variable."""
    path = root / "conus404_hourly.zarr"
    group = zarr.open_group(str(path), mode="w", zarr_format=2)

    def add(name, data, dims, **attrs):
        arr = group.create_array(name, data=data, chunks=data.shape, compressors=None)
        arr.attrs.update({"_ARRAY_DIMENSIONS": dims, **attrs})

    add(
        "time",
        np.arange(NT, dtype="int64"),
        ["time"],
        units="hours since 1979-10-01",
        calendar="standard",
    )
    add("x", np.arange(NX) * 4000.0, ["x"])
    add("y", np.arange(NY) * 4000.0, ["y"])
    add("lat", np.full((NY, NX), 40.0, "f4"), ["y", "x"])
    add("lon", np.full((NY, NX), -100.0, "f4"), ["y", "x"])
    add(
        "crs",
        np.array(0, "i4"),
        [],
        grid_mapping_name="lambert_conformal_conic",
        standard_parallel=[30.0, 50.0],
        longitude_of_central_meridian=-97.9,
        latitude_of_projection_origin=39.1,
    )
    add(
        "T2",
        np.full((NT, NY, NX), 280.0, "f4"),
        ["time", "y", "x"],
        units="K",
        grid_mapping="crs",
    )
    add("TK", np.full((NT, NY, NX), 270.0, "f4"), ["time", "y", "x"], units="K")
    add("SNOW", np.full((NT, NY, NX), 5.0, "f4"), ["time", "y", "x"], units="kg m-2")
    add("UNREFERENCED", np.zeros((NT, NY, NX), "f4"), ["time", "y", "x"])
    zarr.consolidate_metadata(str(path), zarr_format=2)
    return path


def _patch_source(monkeypatch, tmp_path):
    from obstore.store import LocalStore
    from virtualizarr.registry import ObjectStoreRegistry

    src = tmp_path / "src"
    src.mkdir()
    path = _write_source(src)
    monkeypatch.setattr(mod, "_registry", lambda: ObjectStoreRegistry({"file://": LocalStore()}))
    monkeypatch.setattr(mod, "_to_http", lambda p: p)
    monkeypatch.setattr(Conus404Provider, "source", f"file://{path}")
    monkeypatch.setattr(Conus404Provider, "virtual_bucket", f"file://{src}/")
    return src


def test_references_roundtrip_and_skip_unlisted_variables(local_config, tmp_path, monkeypatch):
    src = _patch_source(monkeypatch, tmp_path)
    provider = Conus404Provider()
    assert provider.run_partition(mod.START)
    assert not provider.run_partition(mod.START)
    repo = provider.get_icechunk_repo()
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert {"T2", "SNOW"} <= set(ds.data_vars) and "UNREFERENCED" not in ds
    assert ds.sizes == {"time": NT, "y": NY, "x": NX}
    assert ds.time.values[0] == np.datetime64("1979-10-01T00:00")
    assert float(ds["T2"].isel(time=0, y=0, x=0)) == 280.0
    assert "CC BY" in ds.attrs["license"] and "P9PHPK4F" in ds.attrs["attribution"]
    locations = repo.readonly_session("main").all_virtual_chunk_locations()
    assert locations and all(str(src) in loc for loc in locations)
    assert provider.missing_timesteps([mod.START]) == []


def test_missing_source_fails_and_writes_nothing(local_config, tmp_path, monkeypatch):
    _patch_source(monkeypatch, tmp_path)
    monkeypatch.setattr(Conus404Provider, "source", f"file://{tmp_path}/absent.zarr")
    provider = Conus404Provider()
    with pytest.raises(Exception):
        provider.run_partition(mod.START)
    assert not mod.is_written(provider.get_icechunk_repo())


def test_references_use_the_https_prefix_of_the_osn():
    assert (
        mod._to_http("s3://hytest/conus404/conus404_hourly.zarr/T2/0.0.0")
        == "https://usgs.osn.mghpcc.org/hytest/conus404/conus404_hourly.zarr/T2/0.0.0"
    )


def test_commit_retries_after_a_conflict(local_config, tmp_path, monkeypatch):
    import icechunk

    _patch_source(monkeypatch, tmp_path)
    provider = Conus404Provider()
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


def test_time_axis_first_last_and_spacing(local_config, tmp_path, monkeypatch):
    _patch_source(monkeypatch, tmp_path)
    provider = Conus404Provider()
    assert provider.run_partition(mod.START)
    times = pd.DatetimeIndex(_open(provider).time.values)
    assert len(times) == NT
    assert times[0] == pd.Timestamp("1979-10-01 00:00")
    assert times[-1] == pd.Timestamp("1979-10-01") + pd.Timedelta(hours=NT - 1)
    assert set(np.diff(times)) == {np.timedelta64(1, "h")}


def test_grid_mapping_round_trips(local_config, tmp_path, monkeypatch):
    _patch_source(monkeypatch, tmp_path)
    provider = Conus404Provider()
    assert provider.run_partition(mod.START)
    ds = _open(provider)
    assert ds["crs"].attrs["grid_mapping_name"] == "lambert_conformal_conic"
    assert list(ds["crs"].attrs["standard_parallel"]) == [30.0, 50.0]
    assert ds["T2"].attrs["grid_mapping"] == "crs"


def test_lowest_level_variables_say_so(local_config, tmp_path, monkeypatch):
    _patch_source(monkeypatch, tmp_path)
    provider = Conus404Provider()
    assert provider.run_partition(mod.START)
    ds = _open(provider)
    assert "lowest model level only" in ds["TK"].attrs["vertical_coverage"]
    assert "vertical_coverage" not in ds["T2"].attrs
    assert "TK" in ds.attrs["vertical_coverage_note"]


def test_a_source_chunk_replaced_after_listing_fails_to_read(local_config, tmp_path, monkeypatch):
    src = _patch_source(monkeypatch, tmp_path)
    provider = Conus404Provider()
    assert provider.run_partition(mod.START)
    assert float(_open(provider)["T2"].isel(time=0, y=0, x=0)) == 280.0
    chunk = src / "conus404_hourly.zarr" / "T2" / "0.0.0"
    os.utime(chunk, (chunk.stat().st_atime, time.time() + 100))
    with pytest.raises(icechunk.StorageError, match="checksum"):
        float(_open(provider)["T2"].isel(time=0, y=0, x=0))


def test_writing_without_processing_first_is_refused(local_config, tmp_path, monkeypatch):
    _patch_source(monkeypatch, tmp_path)
    provider = Conus404Provider()
    with pytest.raises(RuntimeError, match="listing time"):
        provider.write_to_icechunk(
            provider.get_icechunk_repo(), mod.source_dataset(source=provider.source)
        )
    assert not mod.is_written(provider.get_icechunk_repo())
