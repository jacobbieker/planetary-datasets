"""Offline tests for the Urban-PLUMBER v1 loader with a tiny zip laid out like the Zenodo one."""

from __future__ import annotations

import zipfile

import numpy as np
import pandas as pd
import xarray as xr

from helpers import read_store
from planetary_datasets.providers.observations import urban_plumber as up


def nc(path, site, singleton):
    t = pd.date_range("2004-01-01", periods=6, freq="30min")
    dims = ("time", "y", "x") if singleton else ("time",)
    shape = (6, 1, 1) if singleton else (6,)
    ds = xr.Dataset(
        {"Qh": (dims, np.arange(6, dtype="float32").reshape(shape), {"units": "W/m2"})},
        coords={"time": t},
        attrs={"license": "CC-BY-4.0", "sitename": site},
    )
    if singleton:
        ds["latitude"] = (("y", "x"), np.array([[51.5]], dtype="float32"))
    ds.to_netcdf(path)


def make_zip(tmp_path, sites=("UK-Test", "XX-Other")):
    z = tmp_path / "up.zip"
    with zipfile.ZipFile(z, "w") as f:
        for s in sites:
            for kind, single in (
                ("metforcing", True),
                ("clean_observations", False),
                ("junk", False),
            ):
                p = tmp_path / f"{s}_{kind}_v1.nc"
                nc(p, s, single)
                f.write(p, f"{s}/timeseries/{s}_{kind}_v1.nc")
            f.writestr(
                f"{s}/{s}_sitedata_v1.csv",
                "id,parameter,value,units,source\n1,latitude,51.5,degrees_north,Test (2020)\n",
            )
            f.writestr(f"{s}/index.html", "<html/>")
    return z


def test_site_members_ignores_other_kinds_and_files(tmp_path):
    with zipfile.ZipFile(make_zip(tmp_path)) as z:
        m = up.site_members(z.namelist())
    assert sorted(m) == ["UK-Test", "XX-Other"]
    assert sorted(m["UK-Test"]) == ["clean_observations", "metforcing"]


def test_sitedata_parse():
    assert up.sitedata(
        b"id,parameter,value,units,source\n1,latitude,51.5,degrees_north,Test\n"
    ) == {"latitude": {"value": "51.5", "units": "degrees_north", "source": "Test"}}


def test_run_writes_groups_skips_known(tmp_path, local_config):
    import zarr

    from planetary_datasets.config import get_config

    z = make_zip(tmp_path)
    repo = get_config().icechunk_repo(up.STORE_PREFIX)
    assert up.run(repo, z, tmp=str(tmp_path)) == 2
    assert up.run(repo, z, tmp=str(tmp_path)) == 0
    store = repo.readonly_session("main").store
    g = xr.open_zarr(store, group="UK-Test/metforcing", consolidated=False)
    assert g.sizes == {"time": 6} and "y" not in g.dims and float(g.latitude) == 51.5
    assert g.attrs["license"] == "CC BY 4.0"
    root = zarr.open_group(store, mode="r")
    assert "51.5" in root["UK-Test"].attrs["sitedata"]
    assert root.attrs["license"] == "CC BY 4.0" and read_store(repo).attrs["license"] == "CC BY 4.0"
