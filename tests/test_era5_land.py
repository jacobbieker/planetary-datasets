"""ERA5-Land provider, offline against a synthetic CDS file."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers import era5_land

DAY = pd.Timestamp("2024-01-01")


def make_nc(path, day=DAY, hours=24):
    times = pd.date_range(day, periods=hours, freq="h")
    ds = xr.Dataset(
        {
            "t2m": (
                ("valid_time", "latitude", "longitude"),
                np.full((hours, 3, 4), 280.0, "float32"),
            ),
            "tp": (
                ("valid_time", "latitude", "longitude"),
                np.cumsum(np.full((hours, 3, 4), 0.001, "float32"), axis=0),
            ),
        },
        coords={
            "valid_time": times,
            "latitude": [10.0, 0.0, -10.0],
            "longitude": [0.0, 90.0, 180.0, 270.0],
            "expver": "0001",
            "number": 0,
        },
    )
    ds.to_netcdf(path, engine="h5netcdf")
    return path


def test_request_is_one_day_of_all_hours(local_config):
    request = era5_land.ERA5LandProvider(config=local_config).request_for(DAY)
    assert request["day"] == "01" and len(request["time"]) == 24
    assert request["variable"] == list(era5_land.DEFAULT_VARIABLES)
    assert "area" not in request


def test_recent_days_are_not_fetched(local_config):
    provider = era5_land.ERA5LandProvider(config=local_config)
    assert provider.fetch(pd.Timestamp.now().normalize()) == []


def test_process_and_write_round_trip(local_config, tmp_path):
    provider = era5_land.ERA5LandProvider(config=local_config)
    path = make_nc(tmp_path / "day.nc")
    ds = provider.process([str(path)], DAY, temp_dir=tmp_path)
    assert set(ds.dims) == {"time", "latitude", "longitude"}
    assert ds["latitude"].values.tolist() == [-10.0, 0.0, 10.0]
    assert ds.attrs["license"] == "Licence to Use Copernicus Products"
    assert provider.write_to_icechunk(provider.get_icechunk_repo(), ds)


def test_incomplete_day_is_refused(local_config, tmp_path):
    provider = era5_land.ERA5LandProvider(config=local_config)
    with pytest.raises(ValueError, match="expected 24"):
        provider.process([str(make_nc(tmp_path / "d.nc", hours=12))], DAY, temp_dir=tmp_path)


def test_deaccumulate():
    da = xr.DataArray(np.array([5.0, 1.0, 3.0, 6.0]), dims="time")
    out = era5_land.deaccumulate(da, previous_last=xr.DataArray(4.0))
    assert out.values.tolist() == [1.0, -4.0, 2.0, 3.0]
    assert np.isnan(era5_land.deaccumulate(da).values[0])
