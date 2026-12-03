"""Appends whose grid differs from the store's only by float rounding."""

from __future__ import annotations

import icechunk
import numpy as np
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


def test_the_silam_dust_providers_tolerate_float_noise_in_the_grid():
    assert SILAMDustProvider.coord_atol == SILAMDustV61Provider.coord_atol == 1e-4
