"""Appends whose grid differs from the store's only by float rounding."""

from __future__ import annotations

import icechunk
import numpy as np
import pytest
import xarray as xr

from planetary_datasets.common.store import write_to_icechunk
from planetary_datasets.providers.silam import SILAMDustProvider, SILAMDustV61Provider

LAT = np.linspace(-88.85, 88.85, 5)


def step(t: int, lat: np.ndarray) -> xr.Dataset:
    return xr.Dataset(
        {"v": (("time", "latitude"), np.full((1, lat.size), float(t)))},
        coords={
            "time": np.array([np.datetime64("2026-12-01T00:00") + np.timedelta64(t, "D")]),
            "latitude": lat,
        },
    )


def repo_at(tmp_path) -> icechunk.Repository:
    return icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path)))


def test_an_ulp_shift_is_refused_without_a_tolerance(tmp_path):
    repo = repo_at(tmp_path)
    assert write_to_icechunk(repo, step(0, LAT))
    assert not write_to_icechunk(repo, step(1, LAT + 7.6e-6))


def test_an_ulp_shift_within_the_tolerance_is_written_on_the_store_grid(tmp_path):
    repo = repo_at(tmp_path)
    assert write_to_icechunk(repo, step(0, LAT))
    assert write_to_icechunk(repo, step(1, LAT + 7.6e-6), coord_atol=1e-4)
    got = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert got.sizes["time"] == 2
    assert np.array_equal(got["latitude"].values, LAT)


def test_a_real_grid_change_is_still_refused_with_a_tolerance(tmp_path):
    repo = repo_at(tmp_path)
    assert write_to_icechunk(repo, step(0, LAT))
    assert not write_to_icechunk(repo, step(1, LAT + 0.05), coord_atol=1e-4)


def forecast(day: int, lat: np.ndarray) -> xr.Dataset:
    return xr.Dataset(
        {"v": (("init_time", "step", "latitude"), np.full((1, 2, lat.size), float(day)))},
        coords={
            "init_time": [np.datetime64("2026-12-01T00:00") + np.timedelta64(day, "D")],
            "step": np.array([1, 2], dtype="timedelta64[h]").astype("timedelta64[ns]"),
            "latitude": lat,
        },
    )


@pytest.mark.parametrize("provider", [SILAMDustProvider, SILAMDustV61Provider])
def test_a_silam_dust_forecast_on_a_float_noisy_grid_is_written(tmp_path, provider):
    repo = repo_at(tmp_path)
    p = provider()
    assert p.write_to_icechunk(repo, forecast(0, LAT))
    assert p.write_to_icechunk(repo, forecast(1, LAT + 7.6e-6))
    got = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert got.sizes["init_time"] == 2
    assert np.array_equal(got["latitude"].values, LAT)
