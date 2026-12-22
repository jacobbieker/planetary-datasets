"""Offline tests for the LCZ store: a tiny EPSG:4326 GeoTIFF shaped like the Zenodo file."""

from __future__ import annotations

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

from helpers import read_store
from planetary_datasets.providers import lcz_global as lcz


def fake(path, value, h=20, w=30):
    arr = np.full((h, w), value, dtype="uint8")
    arr[0, :] = 0
    with rasterio.open(
        path, "w", driver="GTiff", height=h, width=w, count=1, dtype="uint8", crs="EPSG:4326",
        transform=from_origin(-10.0, 55.0, 0.1, 0.1), tiled=True, blockxsize=16, blockysize=16,
    ) as f:  # fmt: skip
        f.write(arr, 1)


def test_grid_centres(tmp_path):
    fake(tmp_path / "a.tif", 5)
    h, w, lat, lon = lcz.grid(tmp_path / "a.tif")
    assert (h, w) == (20, 30)
    assert lat[0] == pytest.approx(54.95) and lon[0] == pytest.approx(-9.95)


def test_write_store_round_trip_and_refuses_overwrite(tmp_path, local_config):
    fake(tmp_path / "a.tif", 5)
    fake(tmp_path / "b.tif", 9)
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(lcz.STORE_PREFIX)
    lcz.write_store(
        repo, {"lcz": str(tmp_path / "a.tif"), "lcz_filter": str(tmp_path / "b.tif")}, 8
    )
    ds = read_store(repo)
    assert ds.lcz.shape == (20, 30) and int(ds.lcz[5, 5]) == 5 and int(ds.lcz[0, 0]) == 0
    assert int(ds.lcz_filter[5, 5]) == 9
    assert ds.attrs["license"] == "CC BY 4.0" and "zenodo" in ds.attrs["citation"]
    with pytest.raises(RuntimeError):
        lcz.write_store(repo, {"lcz": str(tmp_path / "a.tif")}, 8)


def test_rejects_projected_grid(tmp_path):
    p = tmp_path / "m.tif"
    with rasterio.open(
        p, "w", driver="GTiff", height=4, width=4, count=1, dtype="uint8", crs="EPSG:3857",
        transform=from_origin(0, 0, 10, 10),
    ) as f:  # fmt: skip
        f.write(np.zeros((4, 4), "uint8"), 1)
    with pytest.raises(ValueError):
        lcz.grid(p)
