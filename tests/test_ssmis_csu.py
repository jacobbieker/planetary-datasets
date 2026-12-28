"""CSU SSMIS gridded CDR provider, exercised offline with synthetic per-satellite files."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from helpers import read_store
from planetary_datasets.providers import ssmis_csu


def write_file(path, value, nlat=4, nlon=8):
    lat = np.linspace(-1, 1, nlat, dtype="float32")
    lon = np.linspace(0, 7, nlon, dtype="float32")
    tb = np.full((nlat, nlon), value, dtype="float32")
    tb[0, 0] = np.nan
    ds = xr.Dataset(
        {
            "fcdr_tb19v_asc": (("lat", "lon"), tb, {"units": "K"}),
            "nobs_19v_asc": (("lat", "lon"), np.full((nlat, nlon), 3, dtype="int16")),
            "lat_bounds": (("lat", "bnds"), np.zeros((nlat, 2), dtype="float32")),
        },
        coords={"lat": lat, "lon": lon},
    )
    ds.to_netcdf(path)
    return str(path)


class Offline(ssmis_csu.SSMISCSUProvider):
    def fetch(self, it, temp_dir=None, **kwargs):
        paths = [write_file(temp_dir / f"F16_{it:%Y%m%d}.nc", 250.0)]
        if it.day == 1:
            paths.append(write_file(temp_dir / f"F18_{it:%Y%m%d}.nc", 260.0))
        return paths


def test_urls_prefer_the_reprocessed_record():
    urls = ssmis_csu.file_urls(pd.Timestamp("2026-03-04"), "F17")
    assert urls[0].endswith("FCDR-GRID/2026/CSU_SSMIS_FCDR-GRID_V02R00_F17_D20260304.nc")
    assert "ICDR-GRID" in urls[1]


def test_days_stack_satellites_and_fill_the_missing_ones(local_config):
    provider = Offline(config=local_config)
    assert provider.run_partition(pd.Timestamp("2020-01-01")) is True
    assert provider.run_partition(pd.Timestamp("2020-01-02")) is True

    stored = read_store(provider)
    assert list(stored.platform.values) == ["F16", "F17", "F18", "F19"]
    assert stored.sizes["time"] == 2
    tb = stored.fcdr_tb19v_asc
    assert float(tb.isel(time=0).sel(platform="F18").max()) == pytest.approx(260.0, abs=0.1)
    assert bool(tb.isel(time=1).sel(platform="F18").isnull().all())
    assert int(stored.nobs_19v_asc.isel(time=1).sel(platform="F17").max()) == 0
    assert "lat_bounds" not in stored
    assert "public domain" in stored.attrs["license"]


def test_before_the_record_starts_nothing_is_fetched(local_config):
    provider = ssmis_csu.SSMISCSUProvider(config=local_config)
    assert provider.fetch(pd.Timestamp("2001-01-01")) == []
