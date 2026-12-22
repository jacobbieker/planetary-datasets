"""Offline tests for the Atlas 14 store builder: a tiny file shaped like HDSC's NetCDF."""

from __future__ import annotations

import numpy as np
import pytest
import xarray as xr

from helpers import read_store as stored
from planetary_datasets.providers import noaa_atlas14 as a14


def fake_hdsc(path, hours=(1, 24), nlat=5, nlon=6):
    """Write a small NetCDF with HDSC's layout: int16 packed ``pf_<hhh>_hr(lat, lon, ari)``."""
    ari = np.array([2, 5, 10, 25, 50, 100, 200, 500, 1000], dtype="float32")
    ds = xr.Dataset(
        coords={
            "lat": np.linspace(30, 30.04, nlat, dtype="float32"),
            "lon": np.linspace(-100, -99.95, nlon, dtype="float32"),
            "ari": ari,
        }
    )
    for k, h in enumerate(hours):
        vals = np.broadcast_to(np.arange(1, 10) * (k + 1) / 10, (nlat, nlon, 9)).copy()
        vals[0, 0, :] = np.nan
        ds[f"pf_{h:03d}_hr"] = (("lat", "lon", "ari"), vals, {"units": "inches"})
    enc = {
        v: {"dtype": "int16", "scale_factor": 0.01, "_FillValue": np.int16(-9)}
        for v in ds.data_vars
    }
    ds.to_netcdf(path, encoding=enc)


def test_build_dataset_stacks_durations_and_units(tmp_path):
    path = tmp_path / "a.nc"
    fake_hdsc(path)
    ds = a14.build_dataset(path)
    pf = ds.precip_freq
    assert pf.dims == ("duration", "ari", "lat", "lon")
    assert list(ds.duration.values) == [1, 24]
    assert pf.dtype == np.float32 and pf.attrs["units"] == "inches"
    assert float(pf.sel(duration=24, ari=100)[2, 2]) == pytest.approx(1.2, abs=0.01)
    assert bool(np.isnan(pf[0, 0, 0, 0]))
    assert "public domain" in ds.attrs["license"]
    assert "Atlas 15" in ds.attrs["status"]


def test_write_store_round_trip_and_refuses_overwrite(tmp_path, local_config):
    path = tmp_path / "a.nc"
    fake_hdsc(path)
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(a14.STORE_PREFIX)
    assert a14.write_store(a14.build_dataset(path), repo)
    ds = stored(repo)
    assert ds.precip_freq.shape == (2, 9, 5, 6)
    with pytest.raises(RuntimeError):
        a14.write_store(a14.build_dataset(path), repo)


def test_rejects_file_without_pf_variables(tmp_path):
    xr.Dataset({"x": ("a", [1.0])}).to_netcdf(tmp_path / "b.nc")
    with pytest.raises(ValueError):
        a14.build_dataset(tmp_path / "b.nc")
