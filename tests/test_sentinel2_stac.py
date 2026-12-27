from __future__ import annotations

import datetime

import numpy as np
import pandas as pd
import pystac
import pytest
import rasterio
from pyproj import Transformer
from rasterio.transform import from_origin

from planetary_datasets.providers.geo import sentinel2_stac as mod

X0, Y0, SIZE, PIXEL = 648000.0, 5322000.0, 40, 10.0
EPSG = 32632
PROJ = "https://stac-extensions.github.io/projection/v1.1.0/schema.json"


def _bbox():
    to_lonlat = Transformer.from_crs(EPSG, 4326, always_xy=True)
    west, north = to_lonlat.transform(X0 + 50, Y0 - 50)
    east, south = to_lonlat.transform(X0 + 350, Y0 - 350)
    return (west, south, east, north)


def _write(path, data):
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=SIZE,
        width=SIZE,
        count=1,
        dtype=data.dtype,
        crs=f"EPSG:{EPSG}",
        transform=from_origin(X0, Y0, PIXEL, PIXEL),
        nodata=0,
    ) as dst:
        dst.write(data, 1)


def _item(tmp_path, name, when, red_value, offset=-0.1):
    red = np.full((SIZE, SIZE), red_value, "uint16")
    red[10, 10] = 0
    _write(tmp_path / f"{name}_red.tif", red)
    _write(tmp_path / f"{name}_scl.tif", np.full((SIZE, SIZE), 4, "uint8"))
    item = pystac.Item(
        id=name,
        geometry=None,
        bbox=None,
        datetime=when,
        properties={"proj:epsg": EPSG, "eo:cloud_cover": 12.5},
        stac_extensions=[PROJ],
    )
    spatial = {
        "proj:shape": [SIZE, SIZE],
        "proj:transform": [PIXEL, 0, X0, 0, -PIXEL, Y0, 0, 0, 1],
    }
    for asset, dtype, extra in (
        ("red", "uint16", {"scale": 0.0001, "offset": offset}),
        ("scl", "uint8", {}),
    ):
        item.add_asset(
            asset,
            pystac.Asset(
                href=str(tmp_path / f"{name}_{asset}.tif"),
                media_type=pystac.MediaType.COG,
                extra_fields={
                    **spatial,
                    "raster:bands": [{"nodata": 0, "data_type": dtype, **extra}],
                },
            ),
        )
    return item


class FakeCatalog:
    def __init__(self, items, failures=0):
        self.items = items
        self.failures = failures
        self.calls = []

    def search(self, **kwargs):
        self.calls.append(kwargs)
        if self.failures:
            self.failures -= 1
            raise ConnectionError("catalogue overloaded")
        items = self.items

        class Result:
            def items(self):
                return iter(items)

        return Result()


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr(mod._with_retries.__globals__["time"], "sleep", lambda s: None)


@pytest.fixture
def catalog(tmp_path):
    when = datetime.datetime(2024, 6, 19, 10, 27, tzinfo=datetime.timezone.utc)
    later = when + datetime.timedelta(days=3)
    return FakeCatalog(
        [_item(tmp_path, "later", later, 3000), _item(tmp_path, "first", when, 2000)]
    )


def test_integers_are_returned_by_default_with_licence_and_citation(catalog):
    ds = mod.load_sentinel2(_bbox(), "2024-06-15", "2024-06-25", ["B04", "SCL"], catalog=catalog)
    assert list(ds.time.values) == sorted(ds.time.values)
    assert ds.sizes["time"] == 2 and ds.sizes["x"] > 20 and ds.sizes["y"] > 20
    assert ds.red.dtype == np.uint16 and set(np.unique(ds.red.values)) <= {0, 2000, 3000}
    assert (ds.scl.values == 4).all()
    assert ds.attrs["stac_items"] == ["first", "later"]
    assert "Copernicus" in ds.attrs["license"] and "1159/2013" in ds.attrs["license"]
    assert "Contains modified Copernicus Sentinel data 2024" in ds.attrs["attribution"]
    assert ds.attrs["level"] == "L2A" and ds.attrs["reflectance"] is False


def test_reflectance_applies_the_catalogued_offset_and_masks_nodata(catalog):
    ds = mod.load_sentinel2(
        _bbox(), "2024-06-15", "2024-06-25", ["red"], reflectance=True, catalog=catalog
    )
    assert ds.red.dtype == np.float32
    assert np.allclose(ds.red.isel(time=0, y=20, x=20), 2000 * 1e-4 - 0.1)
    assert np.allclose(ds.red.isel(time=1, y=20, x=20), 3000 * 1e-4 - 0.1)
    assert ds.red.attrs["units"] == "1" and ds.attrs["reflectance"] is True
    assert bool(np.isnan(ds.red.values).any())


def test_search_passes_the_box_interval_and_cloud_limit(catalog):
    mod.load_sentinel2(_bbox(), "2024-06-15", "2024-06-25", ["red"], max_cloud=30, catalog=catalog)
    call = catalog.calls[0]
    assert call["collections"] == ["sentinel-2-l2a"]
    assert call["bbox"] == list(_bbox())
    assert call["datetime"] == "2024-06-15T00:00:00Z/2024-06-25T00:00:00Z"
    assert call["query"] == {"eo:cloud_cover": {"lt": 30.0}}


def test_the_search_is_retried_then_fails_loudly(tmp_path):
    flaky = FakeCatalog([], failures=mod.ATTEMPTS - 1)
    with pytest.raises(LookupError):
        mod.load_sentinel2(_bbox(), "2024-06-15", "2024-06-25", ["red"], catalog=flaky)
    assert len(flaky.calls) == mod.ATTEMPTS
    dead = FakeCatalog([], failures=mod.ATTEMPTS + 5)
    with pytest.raises(ConnectionError):
        mod.search_items(_bbox(), "2024-06-15", "2024-06-25", catalog=dead)
    assert len(dead.calls) == mod.ATTEMPTS


def test_no_matching_scene_is_an_error_not_an_empty_dataset():
    with pytest.raises(LookupError, match="no Sentinel-2"):
        mod.load_sentinel2(_bbox(), "2024-06-15", "2024-06-25", ["red"], catalog=FakeCatalog([]))


def test_band_names_accept_sentinel_names_and_reject_unknown_ones():
    assert mod.band_names(["B04", "b8a", "red", "SCL", "B04"]) == ["red", "nir08", "scl"]
    with pytest.raises(ValueError):
        mod.band_names(["B13"])
    with pytest.raises(ValueError):
        mod.band_names([])


def test_level_1c_is_refused_with_the_reason():
    with pytest.raises(NotImplementedError, match="requester-pays"):
        mod.load_sentinel2(_bbox(), "2024-06-15", "2024-06-25", ["red"], level="L1C")


def test_a_non_network_error_is_raised_at_once_not_retried():
    class Broken:
        calls = 0

        def search(self, **kwargs):
            Broken.calls += 1
            raise ValueError("bad request")

    with pytest.raises(ValueError, match="bad request"):
        mod.search_items(_bbox(), "2024-06-15", "2024-06-25", catalog=Broken())
    assert Broken.calls == 1
