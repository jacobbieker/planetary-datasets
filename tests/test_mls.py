"""Aura MLS humidity profiles and zonal means: synthetic files, no network."""

from __future__ import annotations

import pathlib

import h5py
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.polar import mls

PROFILES, LEVELS = 5, 4
#: TAI93 seconds of 2023-06-01T00:00:00 UTC: 11108 days plus the 10 leap seconds so far.
START = 11108 * 86400 + 10


def write_l2(path: pathlib.Path) -> None:
    """A swath file shaped like ML2RHI: a profile swath and a single-level one."""
    with h5py.File(path, "w") as f:
        for swath, levels in (("RHI", LEVELS), ("UTRHI", 1)):
            g = f.create_group(f"HDFEOS/SWATHS/{swath}")
            geo, data = g.create_group("Geolocation Fields"), g.create_group("Data Fields")
            geo["Time"] = START + 24.0 * np.arange(PROFILES, dtype="float64") - 30.0
            for name in mls.GEOLOCATION:
                geo[name] = np.linspace(-80, 80, PROFILES, dtype="float32")
            geo["Pressure"] = np.geomspace(1000, 1, levels).astype("float32")
            value = np.full((PROFILES, levels), 50.0, "float32")
            value[0, 0] = mls.FILL
            data["L2gpValue"] = value
            data["L2gpPrecision"] = np.full((PROFILES, levels), 2.0, "float32")
            for name in ("Quality", "Convergence"):
                data[name] = np.ones(PROFILES, "float32")
            data["Status"] = np.zeros(PROFILES, "int32")


def write_l3(path: pathlib.Path, days: int = 4) -> None:
    """A year file shaped like ML3DZRHI with its four grids."""
    time = pd.date_range("2005-01-01", periods=days)
    for group, aux in (
        ("RHI PressureZM", False),
        ("RHI EqLZM", False),
        ("RHI ThetaZM", False),
        ("RHI VortexAvg", True),
    ):
        lat = np.array([-90.0, 90.0], "float32") if aux else np.array([-4, 4], "float32")
        lev = np.array([100.0, 10.0, 1.0], "float32")
        shape = (3, days, 3, 2) if aux else (days, 3, 2)
        dims = ("aux", "time", "lev", "lat") if aux else ("time", "lev", "lat")
        ds = xr.Dataset(
            {
                name: (dims, np.full(shape, 7.0, "float32"))
                for name in ("value", "std_dev", "rms_uncertainty", "minimum", "maximum", "nvalues")
            },
            coords={"time": time, "lev": lev, "lat": lat},
        )
        ds["lat_bnds"] = (("lat", "nv"), np.zeros((2, 2), "float32"))
        ds["time_bnds"] = (("time", "nv"), np.zeros((days, 2), "datetime64[ns]"))
        if aux:
            ds["vtx"] = ("aux", np.arange(3, dtype="float32"))
            ds["vortex_edge"] = (("aux", "lev", "lat"), np.ones((3, 3, 2), "float32"))
        ds.to_netcdf(path, group=group, mode="a" if path.exists() else "w", engine="h5netcdf")


def test_tai93_counts_leap_seconds():
    """Midnight 2023-06-01 is 10 leap seconds into TAI93 days; 2005 has five."""
    assert mls.tai93_to_utc(np.array([START]))[0] == np.datetime64("2023-06-01T00:00:00", "ns")
    tai = 4383 * 86400 + 5  # 2005-01-01 (4383 days after 1993-01-01), 5 leap seconds so far
    assert mls.tai93_to_utc(np.array([tai]))[0] == np.datetime64("2005-01-01T00:00:00", "ns")


def test_read_swaths_layout_and_fill(tmp_path):
    """Profiles on ``time`` x ``pressure``, fill as NaN, the single level as a time series."""
    write_l2(tmp_path / "f.he5")
    ds = mls.read_swaths(tmp_path / "f.he5", {"RHI": "rhi", "UTRHI": "utrhi"})
    assert ds.rhi.dims == ("time", "pressure") and ds.rhi.shape == (PROFILES, LEVELS)
    assert np.isnan(ds.rhi.values[0, 0]) and ds.rhi.values[1, 0] == 50.0
    assert ds.utrhi.dims == ("time",) and ds.utrhi.attrs["pressure_hpa"] == 1000.0
    assert {"latitude", "rhi_precision", "rhi_status", "utrhi_quality"} <= set(ds.variables)
    assert ds.time.values[0] == np.datetime64("2023-05-31T23:59:30", "ns")


def test_l2_provider_clips_to_the_day(local_config, tmp_path, monkeypatch):
    """The 30 s before midnight belongs to the previous day; a day is not written twice."""
    write_l2(tmp_path / "f.he5")
    monkeypatch.setattr(mls, "download", lambda url, d, config=None: tmp_path / "f.he5")
    p = mls.MlsL2RhiProvider(config=local_config)
    monkeypatch.setattr(p, "list_files", lambda s, e: [{"links": [{"href": mls.HOST + "/a.he5"}]}])
    day = pd.Timestamp("2023-06-01")
    assert p.run_partition(day)
    assert not p.run_partition(day)
    ds = xr.open_zarr(p.get_icechunk_repo().readonly_session("main").store, consolidated=False)
    assert ds.sizes["time"] == PROFILES - 2
    assert ds.attrs["doi"] == "10.5067/Aura/MLS/DATA/2519"


def test_read_l3_keeps_every_grid(tmp_path):
    """Each grid keeps its own level and latitude axes; time leads."""
    write_l3(tmp_path / "f.nc")
    ds = mls.read_l3(tmp_path / "f.nc")
    assert ds.sizes["time"] == 4
    assert ds.pressure_zm_value.dims == ("time", "pressure", "pressure_zm_lat")
    assert ds.vortex_value.dims == ("time", "vortex_region", "theta_vortex_level", "vortex_lat")
    assert {"eql_zm_nvalues", "theta_zm_std_dev", "vortex_vtx"} <= set(ds.variables)


def test_l3_provider_year_partition(local_config, tmp_path, monkeypatch):
    """A year file is one partition, found by any of its days and not written twice."""
    write_l3(tmp_path / "f.nc")
    monkeypatch.setattr(mls, "download", lambda url, d, config=None: tmp_path / "f.nc")
    p = mls.MlsL3ZmRhiProvider(config=local_config)
    monkeypatch.setattr(p, "list_files", lambda s, e: [{"links": [{"href": mls.HOST + "/a.nc"}]}])
    assert p.run_partition(pd.Timestamp("2005-01-01"))
    assert not p.run_partition(pd.Timestamp("2005-01-01"))
    ds = xr.open_zarr(p.get_icechunk_repo().readonly_session("main").store, consolidated=False)
    assert ds.sizes["time"] == 4
    assert float(ds.pressure_zm_value.mean()) == pytest.approx(7.0)


def test_download_removes_a_short_file(tmp_path, monkeypatch):
    class Short:
        def __init__(self, *args, **kwargs):
            pass

        def head(self, key):
            return {"size": 10}

        def get_range(self, key, start, end):
            return b"abc"

    monkeypatch.setattr(mls, "EarthdataHttpStore", Short)
    with pytest.raises(OSError):
        mls.download(f"{mls.HOST}/dir/file.he5", tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_l3_start_inside_a_year_runs_that_year(monkeypatch):
    seen = []

    class Recorder:
        def run_partition(self, stamp):
            seen.append(stamp)

    monkeypatch.setattr(mls, "MlsL3ZmRhiProvider", Recorder)
    mls.main(["--product", "l3", "--start", "2005-06-15", "--end", "2006-12-31"])
    assert [t.year for t in seen] == [2005, 2006]
