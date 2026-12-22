"""OSTIA L4: a synthetic daily file, no network."""

from __future__ import annotations

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers import ostia


def write_day(path, day: str) -> None:
    """A small file shaped like the PO.DAAC one: int16 SST with scale/offset, 12:00 time."""
    t = (pd.Timestamp(day) + pd.Timedelta(12, "h") - pd.Timestamp("1981-01-01")).total_seconds()
    sst = np.arange(24, dtype="int16").reshape(1, 4, 6)
    sst[0, 0, 0] = -32768
    ds = xr.Dataset(
        {
            "analysed_sst": (("time", "lat", "lon"), sst),
            "analysis_error": (("time", "lat", "lon"), np.ones((1, 4, 6), "int16")),
            "sea_ice_fraction": (("time", "lat", "lon"), np.zeros((1, 4, 6), "int8")),
            "mask": (("time", "lat", "lon"), np.ones((1, 4, 6), "int8")),
        },
        coords={
            "time": ("time", [int(t)], {"units": "seconds since 1981-01-01 00:00:00"}),
            "lat": np.linspace(-80, 80, 4, dtype="float32"),
            "lon": np.linspace(-170, 170, 6, dtype="float32"),
        },
        attrs={"title": "OSTIA test"},
    )
    ds["analysed_sst"].attrs.update(scale_factor=0.01, add_offset=273.15)
    ds["analysed_sst"].encoding["_FillValue"] = np.int16(-32768)
    ds.to_netcdf(path, engine="h5netcdf")


def test_process_keeps_published_values(tmp_path):
    """Values decode, time is 12:00, attrs carry the licence."""
    write_day(tmp_path / "a.nc", "2026-12-20")
    p = ostia.OstiaProvider.__new__(ostia.OstiaProvider)
    ds = p.process([str(tmp_path / "a.nc")], pd.Timestamp("2026-12-20"))
    np.testing.assert_allclose(ds.analysed_sst.values[0, 0, 1], 273.16, atol=1e-3)
    assert ds.time.values[0] == np.datetime64("2026-12-20T12:00")
    assert {"license", "source", "source_url", "attribution", "snapshot_date"} <= set(ds.attrs)


def test_day_roundtrip_and_rerun(local_config, tmp_path, monkeypatch):
    """A day is written once and decodes; a second run adds nothing."""
    write_day(tmp_path / "a.nc", "2026-12-20")
    p = ostia.OstiaProvider(config=local_config)
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **k: [str(tmp_path / "a.nc")])
    assert p.run_partition(pd.Timestamp("2026-12-20"))
    assert not p.run_partition(pd.Timestamp("2026-12-20"))
    ds = xr.open_zarr(p.get_icechunk_repo().readonly_session("main").store, consolidated=False)
    assert ds.sizes["time"] == 1
    assert ds.analysed_sst.encoding["dtype"] == "int16"
    np.testing.assert_allclose(ds.analysed_sst.values[0, 0, 1], 273.16, atol=1e-3)
    assert np.isnan(ds.analysed_sst.values[0, 0, 0])
