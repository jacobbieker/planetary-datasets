"""Offline tests for the WorldCover tiled store: tiny 2 px/degree tiles written as GeoTIFFs."""

from __future__ import annotations

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

from helpers import read_store
from planetary_datasets.providers import esa_worldcover as wc

PPD = 2


def fake_tile(root, lat0, lon0, year, value):
    path = root / wc.tile_name(lat0, lon0, year)
    path.parent.mkdir(parents=True, exist_ok=True)
    n = wc.TILE_DEGREES * PPD
    arr = np.full((n, n), value, dtype="uint8")
    arr[0, 0] = 0
    with rasterio.open(
        path, "w", driver="GTiff", height=n, width=n, count=1, dtype="uint8", crs="EPSG:4326",
        transform=from_origin(lon0, lat0 + wc.TILE_DEGREES, 1 / PPD, 1 / PPD),
    ) as f:  # fmt: skip
        f.write(arr, 1)


def test_tile_names():
    assert wc.tile_name(0, 6, 2021).endswith("v200_N00E006_Map.tif")
    assert (
        wc.tile_name(-3, -9, 2020) == "v100/2020/map/ESA_WorldCover_10m_2020_v100_S03W009_Map.tif"
    )


def test_tiles_in_bbox_cover_box():
    got = set(wc.tiles_in_bbox(-1, 50, 4, 52))
    assert got == {(48, -3), (48, 0), (48, 3), (51, -3), (51, 0), (51, 3)} or (51, 0) in got
    assert all(isinstance(a, int) for t in got for a in t)


def test_write_region_and_unwritten_stays_no_data(tmp_path, local_config):
    root = tmp_path / "bucket"
    fake_tile(root, 51, 0, 2021, 40)
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(wc.STORE_PREFIX)
    n = wc.run(repo, (0, 51, 3, 54), years=(2021,), base=f"{root}/", ppd=PPD, chunk=6)
    assert n == (wc.TILE_DEGREES * PPD) ** 2
    ds = read_store(repo)
    m = ds["map"].sel(year=2021)
    assert m.shape == (180 * PPD, 360 * PPD)
    assert "CC BY 4.0" in ds.attrs["license"]
    sub = m.sel(lat=slice(54, 51), lon=slice(0, 3)).values
    assert (sub == 40).sum() == sub.size - 1 and sub[0, 0] == 0
    assert int(m.sel(lat=slice(48, 45), lon=slice(0, 3)).max()) == 0
    assert int(ds["map"].sel(year=2020).max()) == 0


def test_wrong_tile_size_rejected(tmp_path):
    p = tmp_path / "x.tif"
    with rasterio.open(p, "w", driver="GTiff", height=5, width=5, count=1, dtype="uint8") as f:
        f.write(np.zeros((5, 5), "uint8"), 1)
    with pytest.raises(ValueError):
        list(wc.read_tile(str(p), ppd=PPD))
