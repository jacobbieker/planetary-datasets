"""Offline tests for CAMS-GLOB-ANT (synthetic NetCDF in the ADS layout)."""

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.emissions import cams_glob_ant as c


def _nc(path, year=2020, nlat=8, nlon=16):
    lat = np.linspace(89.95, -89.95, nlat)
    lon = np.linspace(-179.95, 179.95, nlon)
    data = {
        s: (
            ("time", "lat", "lon"),
            np.full((12, nlat, nlon), i + 1.0, "float32"),
            {"long_name": f"Emissions of NOx for {s} sector"},
        )
        for i, s in enumerate(["agl", "ene", "sum"])
    }
    ds = xr.Dataset(
        data,
        coords={
            "time": ("time", np.arange(12, dtype="int32"), {"units": f"months since {year}-01-01"}),
            "lat": lat,
            "lon": lon,
        },
    )
    ds.to_netcdf(path)


def test_open_species(tmp_path):
    p = tmp_path / "CAMS-GLOB-ANT_v6.2_nitrogen-oxides_2020.nc"
    _nc(p)
    da = c.open_species(p, "nox")
    assert da.dims == ("time", "sector", "lat", "lon")
    assert list(da.sector.values) == ["agl", "ene"]  # sum dropped
    assert pd.Timestamp(da.time.values[2]) == pd.Timestamp("2020-03-01")
    assert float(da.sel(sector="ene").isel(time=0, lat=0, lon=0)) == 2.0


def test_process_and_attrs(tmp_path, local_config):
    p = tmp_path / "CAMS-GLOB-ANT_v6.2_nitrogen-oxides_2020.nc"
    _nc(p)
    prov = c.CAMSGlobANTProvider(local_config, species={"nitrogen_oxides": "nox"})
    ds = prov.process([str(p)], pd.Timestamp("2020-01-01"))
    assert "nox" in ds and float(ds.lat[0]) < float(ds.lat[-1])
    assert "CC-BY-4.0" in ds.attrs["license"] and ds.attrs["source_url"].startswith("https://ads")
    assert prov.store_prefix.endswith("cams_glob_ant_v6_2.icechunk")


def test_roundtrip_write(tmp_path, local_config, monkeypatch):
    p = tmp_path / "CAMS-GLOB-ANT_v6.2_nitrogen-oxides_2020.nc"
    _nc(p)
    prov = c.CAMSGlobANTProvider(local_config, species={"nitrogen_oxides": "nox"})
    monkeypatch.setattr(prov, "fetch", lambda it, temp_dir=None, **k: [str(p)])
    assert prov.run_partition(pd.Timestamp("2020-01-01"))
    assert not prov.run_partition(pd.Timestamp("2020-01-01"))
    out = xr.open_zarr(prov.get_icechunk_repo().readonly_session("main").store, consolidated=False)
    assert out.sizes["time"] == 12 and out.sizes["sector"] == 2
