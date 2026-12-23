"""Offline tests for the GHS-BUILT-S store: tiles written as in-memory GeoTIFFs."""

from __future__ import annotations

import numpy as np
import pytest
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from helpers import read_store
from planetary_datasets.providers import ghsl_built as g


def tif(res, x0, y0, h, w, value):
    arr = np.full((h, w), value, dtype="float32")
    arr[0, 0] = -200.0
    with MemoryFile() as mf:
        with mf.open(
            driver="GTiff", height=h, width=w, count=1, dtype="float32", crs="ESRI:54009",
            transform=from_origin(x0, y0, res, res),
        ) as f:  # fmt: skip
            f.write(arr, 1)
        return mf.read()


def test_urls():
    assert g.zip_url(2020, 1000).endswith(
        "E2020_GLOBE_R2023A_54009_1000/V1-0/GHS_BUILT_S_E2020_GLOBE_R2023A_54009_1000_V1_0.zip"
    )
    assert g.zip_url(2020, 100, 5, 9).endswith(
        "tiles/GHS_BUILT_S_E2020_GLOBE_R2023A_54009_100_V1_0_R5_C9.zip"
    )
    assert g.grid_shape(1000) == (18000, 36082)


def test_tile_placed_at_its_transform(tmp_path, local_config, monkeypatch):
    from planetary_datasets.config import get_config

    res = 1000
    repo = get_config().icechunk_repo(g.store_prefix(res))
    monkeypatch.setattr(g, "EPOCHS", (2020, 2025))
    calls = []

    def fake(url):
        calls.append(url)
        return tif(res, g.X0 + 10 * res, g.Y0 - 20 * res, 6, 8, 12.7)

    assert g.run(repo, res, [2020], fetch=fake) == 48
    ds = read_store(repo)
    a = ds["built_s"].sel(epoch=2020)
    assert a.shape == (18000, 36082)
    assert int(a[20 + 3, 10 + 3]) == 12
    assert int(a[20, 10]) == 0 and int(a[0, 0]) == 0
    assert "CC BY 4.0" in ds.attrs["license"]
    assert len(calls) == 1


def test_wrong_resolution_and_outside_grid_rejected():
    import zarr

    store = zarr.storage.MemoryStore()
    g.create(store, 1000, epochs=(2020,))
    with pytest.raises(ValueError):
        g.write_raster(store, 2020, 1000, tif(100, g.X0, g.Y0, 4, 4, 1), epochs=(2020,))
    with pytest.raises(ValueError):
        g.write_raster(store, 2020, 1000, tif(1000, g.X0 - 5000, g.Y0, 4, 4, 1), epochs=(2020,))
