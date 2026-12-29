"""Manifest splitting along the append dimension (``split_manifests_along``)."""

from __future__ import annotations

import pathlib

import icechunk
import numpy as np
import pytest
import xarray as xr

from planetary_datasets.common.store import split_manifests_along, write_to_icechunk


def step(t: int) -> xr.Dataset:
    values = np.random.default_rng(t).normal(size=(1, 8)).astype("float32")
    return xr.Dataset(
        {"t2m": (("time", "values"), values)},
        coords={"time": [np.datetime64("2026-12-01T00:00", "ns") + np.timedelta64(t, "h")]},
    )


def manifests(path: pathlib.Path) -> set[str]:
    return set(p.name for p in (path / "manifests").iterdir())


def test_rejects_an_empty_piece():
    with pytest.raises(ValueError):
        split_manifests_along("time", 0)


def test_an_append_rewrites_only_the_last_piece(tmp_path):
    storage = icechunk.local_filesystem_storage(str(tmp_path))
    repo = icechunk.Repository.create(storage, config=split_manifests_along("time", 2))
    for t in range(6):
        assert write_to_icechunk(repo, step(t))
    reopened = icechunk.Repository.open(storage)
    assert repr(reopened.config.manifest.splitting.split_sizes) == repr(
        split_manifests_along("time", 2).manifest.splitting.split_sizes
    )
    before = manifests(tmp_path)
    assert write_to_icechunk(reopened, step(6))
    # One new piece for each of t2m and time, not a manifest of all seven steps.
    assert len(manifests(tmp_path) - before) == 2
    stored = xr.open_zarr(reopened.readonly_session("main").store, consolidated=False)
    xr.testing.assert_identical(stored.load(), xr.concat([step(t) for t in range(7)], dim="time"))
