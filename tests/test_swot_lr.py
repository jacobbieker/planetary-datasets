"""SWOT low-rate passes: synthetic netCDF files, no network."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers.polar import swot_lr


def write_pass(path: pathlib.Path, start: str, lines: int, cycle: int, number: int) -> None:
    """A pass-shaped file: scaled int32 ssha, fills, 0-360 longitudes, a fill time."""
    t0 = (pd.Timestamp(start) - pd.Timestamp("2000-01-01")).total_seconds()
    time = t0 + np.arange(lines) * 1.0
    time[-1] = 9.96920997e36
    ssha = np.arange(lines * 3, dtype="int32").reshape(lines, 3)
    ssha[0, 0] = 2147483647
    ds = xr.Dataset(
        {
            "time": ("num_lines", time, {"units": "seconds since 2000-01-01 00:00:00.0"}),
            "time_tai": ("num_lines", time),
            "latitude": (("num_lines", "num_pixels"), np.full((lines, 3), 10_000_000, "int32")),
            "longitude": (("num_lines", "num_pixels"), np.full((lines, 3), 270_000_000, "int32")),
            "ssha_karin": (("num_lines", "num_pixels"), ssha),
        },
        attrs={"cycle_number": np.array([cycle]), "pass_number": np.array([number])},
    )
    ds["latitude"].attrs.update(scale_factor=1e-6, _FillValue=2147483647)
    ds["longitude"].attrs.update(scale_factor=1e-6, _FillValue=2147483647)
    ds["ssha_karin"].attrs.update(scale_factor=1e-4, _FillValue=2147483647)
    ds["time"].encoding["_FillValue"] = 9.96920997e36
    ds.to_netcdf(path, engine="h5netcdf")


def test_read_pass_decodes(tmp_path):
    """Scale factors apply, fills are NaN, longitudes wrap, the fill-time line goes."""
    write_pass(tmp_path / "a.nc", "2024-06-01T00:00:00", 5, 16, 80)
    ds = swot_lr.read_pass(tmp_path / "a.nc")
    assert dict(ds.sizes) == {"time": 4, "pixel": 3}
    assert np.isnan(ds.ssha_karin.values[0, 0]) and ds.ssha_karin.values[0, 1] == np.float32(1e-4)
    np.testing.assert_allclose(ds.longitude, -90.0)
    assert ds.cycle.dtype == np.int16 and set(ds.pass_number.values) == {80}


def test_day_from_overlapping_passes(local_config, tmp_path, monkeypatch):
    """Passes overlap, lines clip to the day, a re-run adds nothing."""
    files = {
        "p1": ("2024-05-31T23:00:00", 3700, 79),
        "p2": ("2024-06-01T00:00:00", 3700, 80),
    }
    for k, (s, n, num) in files.items():
        write_pass(tmp_path / f"{k}.nc", s, n, 16, num)
    p = swot_lr.SwotLrProvider(config=local_config)
    monkeypatch.setattr(
        p, "list_passes", lambda day: [{"links": [{"href": f"x/{k}"}]} for k in files]
    )
    monkeypatch.setattr(swot_lr, "data_link", lambda e: e["links"][0]["href"])
    monkeypatch.setattr(p, "download", lambda url, d: tmp_path / f"{url.split('/')[-1]}.nc")
    day = pd.Timestamp("2024-06-01")
    assert p.run_partition(day)
    store = p.get_icechunk_repo().readonly_session("main").store
    ds = xr.open_zarr(store, consolidated=False)
    t = ds.time.values
    assert t.min() >= np.datetime64("2024-06-01") and (np.diff(t) > np.timedelta64(0)).all()
    assert len(t) == 3699  # the 99 s overlap is kept once
    assert ds.attrs["doi"] == "10.5067/SWOT-SSH-D"
    assert not p.missing_timesteps(pd.DatetimeIndex([day]))
