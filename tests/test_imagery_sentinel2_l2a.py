"""Sentinel-2 L2A reader: STAC row building, scale and offset, 20 m bands, offline."""

from __future__ import annotations

import datetime as dt

import numpy as np
import pystac
import pytest
import rasterio
from pyproj import Transformer
from rasterio.transform import from_origin

from planetary_datasets.providers.imagery import sentinel2_l2a as l2a

ZONE = "EPSG:32630"
WEST, NORTH = 500000.0, 5700500.0


def write(path, size, res, dtype, value):
    data = np.full((1, size, size), value, dtype=dtype)
    data[0, 0, 0] = 0
    with rasterio.open(
        path, "w", driver="GTiff", width=size, height=size, count=1, dtype=dtype, crs=ZONE,
        transform=from_origin(WEST, NORTH, res, res), nodata=0,
    ) as dst:  # fmt: skip
        dst.write(data)


def make_item(tmp_path, with_offset=True):
    item = pystac.Item(
        id="S2B_30UXC_20240626_0_L2A",
        geometry=None,
        bbox=None,
        datetime=dt.datetime(2024, 6, 26, 11, 0, tzinfo=dt.UTC),
        properties={
            "eo:cloud_cover": 12.5,
            "proj:code": ZONE,
            "grid:code": "MGRS-30UXC",
            "s2:processing_baseline": "05.10",
        },
    )
    spec = {"blue": ("B02", 10.0, 2000), "red": ("B04", 10.0, 3000), "swir16": ("B11", 20.0, 4000)}
    for key, (band, res, value) in spec.items():
        path = tmp_path / f"{band}.tif"
        write(path, int(500 / res), res, "uint16", value)
        info = {"scale": 0.0001, "nodata": 0}
        if with_offset:
            info["offset"] = -0.1
        item.add_asset(key, pystac.Asset(href=str(path), extra_fields={"raster:bands": [info]}))
    path = tmp_path / "SCL.tif"
    write(path, 25, 20.0, "uint8", 4)
    item.add_asset("scl", pystac.Asset(href=str(path), extra_fields={"raster:bands": [{}]}))
    return item


class FakeClient:
    def __init__(self, items):
        self.items = items
        self.calls = []

    def search(self, **kwargs):
        self.calls.append(kwargs)
        items = self.items
        return type("Result", (), {"items": lambda self_: iter(items)})()


def box():
    to_wgs = Transformer.from_crs(ZONE, "EPSG:4326", always_xy=True)
    lon, lat = to_wgs.transform([WEST + 100, WEST + 300], [NORTH - 300, NORTH - 100])
    return min(lon), min(lat), max(lon), max(lat)


def test_attribution_and_bbox_check():
    assert l2a.attribution(2024) == "Contains modified Copernicus Sentinel data 2024"
    with pytest.raises(ValueError, match="west, south, east, north"):
        l2a.search((2.0, 1.0, 1.0, 2.0), "2024-06-01", "2024-06-30", client=FakeClient([]))


def test_search_builds_one_row_per_scene_with_scales(tmp_path):
    client = FakeClient([make_item(tmp_path)])
    rows = l2a.search(box(), "2024-06-01", "2024-06-30", max_cloud=30, client=client)
    call = client.calls[0]
    assert call["collections"] == ["sentinel-2-l2a"]
    assert call["datetime"] == "2024-06-01/2024-06-30"
    assert call["query"] == {"eo:cloud_cover": {"lte": 30}}
    (row,) = rows.to_dict("records")
    assert row["id"] == "S2B_30UXC_20240626_0_L2A" and row["cloud_cover"] == 12.5
    assert row["crs"] == ZONE and row["scale_B04"] == 0.0001 and row["offset_B04"] == -0.1
    assert "href_B08" not in row
    assert l2a.search(box(), "2024-06-01", "2024-06-30", client=FakeClient([])).empty


def test_read_applies_offset_resamples_20m_and_masks_nodata(tmp_path):
    scene = l2a.search(box(), "2024-06-01", "2024-06-30", client=FakeClient([make_item(tmp_path)]))
    array = l2a.read(box(), scene.iloc[0], bands=("B04", "B02", "B11", "SCL"))
    assert array.dims == ("band", "y", "x") and float(array.x[1] - array.x[0]) == 10.0
    assert array.attrs["attribution"] == "Contains modified Copernicus Sentinel data 2024"
    assert float(array.sel(band="B04").mean()) == pytest.approx(0.2)
    assert float(array.sel(band="B02").mean()) == pytest.approx(0.1)
    assert float(array.sel(band="B11").mean()) == pytest.approx(0.3)
    codes = array.sel(band="SCL").values
    assert set(np.unique(codes[~np.isnan(codes)])) == {4.0}
    assert array.shape[1] > 10 and array.shape[1] == array.shape[2]
    with pytest.raises(ValueError, match="has no bands"):
        l2a.read(box(), scene.iloc[0], bands=("B12",))


def test_a_scene_without_offset_metadata_uses_its_processing_baseline(tmp_path):
    item = make_item(tmp_path, with_offset=False)
    scene = l2a.search(box(), "2024-06-01", "2024-06-30", client=FakeClient([item])).iloc[0]
    assert float(l2a.read(box(), scene, bands=("B04",)).mean()) == pytest.approx(0.2)
    old = scene.copy()
    old["baseline"] = "03.00"
    assert float(l2a.read(box(), old, bands=("B04",)).mean()) == pytest.approx(0.3)
    unknown = scene.copy()
    unknown["baseline"] = None
    with pytest.raises(ValueError, match="neither an offset"):
        l2a.read(box(), unknown, bands=("B04",))


def test_limit_is_passed_to_the_search(tmp_path):
    client = FakeClient([make_item(tmp_path)])
    l2a.search(box(), "2024-06-01", "2024-06-30", limit=7, client=client)
    assert client.calls[0]["max_items"] == 7
