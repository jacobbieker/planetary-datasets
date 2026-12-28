"""Sentinel-2 L2A reader: STAC row building, scale and offset, 20 m bands, offline."""

from __future__ import annotations

import datetime as dt

import numpy as np
import pandas as pd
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


class IndexClient:
    def __init__(self, items):
        self.items = items

    def search(self, **kwargs):
        start, end = (pd.Timestamp(t) for t in kwargs["datetime"].split("/"))
        hit = [i for i in self.items if start <= pd.Timestamp(i.datetime) <= end]
        return type("R", (), {"items": lambda s: iter(hit)})()


def index_item(name, when, cloud, west=-0.5, with_scl=True):
    ring = [[west, 51.0], [west + 1, 51.0], [west + 1, 52.0], [west, 52.0], [west, 51.0]]
    item = pystac.Item(
        id=name,
        geometry={"type": "Polygon", "coordinates": [ring]},
        bbox=[west, 51.0, west + 1, 52.0],
        datetime=when,
        properties={
            "eo:cloud_cover": cloud,
            "proj:code": ZONE,
            "grid:code": "MGRS-30UXC",
            "platform": "sentinel-2b",
            "s2:processing_baseline": "05.10",
            "s2:nodata_pixel_percentage": 1.5,
        },
    )
    item.add_asset("red", pystac.Asset(href=f"s3://sentinel-cogs/{name}/B04.tif"))
    if with_scl:
        item.add_asset("scl", pystac.Asset(href=f"s3://sentinel-cogs/{name}/SCL.tif"))
    return item


def test_month_index_has_footprints_and_no_pixels_and_appends_once(local_config):
    import xarray as xr

    items = [
        index_item("B", dt.datetime(2026, 12, 11, 11, 0, 5, tzinfo=dt.UTC), 80.0),
        index_item("A", dt.datetime(2026, 12, 3, 11, 0, 0, tzinfo=dt.UTC), 5.0, west=10.0),
        index_item("C", dt.datetime(2026, 12, 4, 11, 0, 0, tzinfo=dt.UTC), 5.0, with_scl=False),
    ]
    repo = local_config.icechunk_repo("test/s2_index.icechunk")
    assert l2a.append_month(repo, 2026, 12, IndexClient(items)) == 2
    assert l2a.append_month(repo, 2026, 12, IndexClient(items)) == 0
    got = xr.open_zarr(repo.readonly_session("main").store, consolidated=False).load()
    assert got.scene_id.values.tolist() == ["A", "B"]
    assert got.corner_lat.shape == (2, 4) and got.cloud_cover.values.tolist() == [5.0, 80.0]
    assert got.href_B04.values[0].startswith("s3://sentinel-cogs/")
    assert got.mgrs.values[0] == "MGRS-30UXC" and got.baseline.values[0] == "05.10"
    from planetary_datasets.common.period_index import read_ledger

    assert read_ledger(repo)["2026-12"]["skipped"] == 1


def test_from_index_filters_by_box_time_and_cloud():
    items = [
        index_item("B", dt.datetime(2026, 12, 11, 11, 0, 5, tzinfo=dt.UTC), 80.0),
        index_item("A", dt.datetime(2026, 12, 3, 11, 0, 0, tzinfo=dt.UTC), 5.0, west=10.0),
        index_item("D", dt.datetime(2026, 12, 20, 11, 0, 0, tzinfo=dt.UTC), 5.0),
    ]
    index = l2a.index_month(2026, 12, IndexClient(items))
    got = l2a.from_index(index, (-0.2, 51.2, 0.2, 51.8))
    assert got["scene_id"].tolist() == ["B", "D"]
    got = l2a.from_index(index, (-0.2, 51.2, 0.2, 51.8), max_cloud=10.0)
    assert got["scene_id"].tolist() == ["D"]
    got = l2a.from_index(index, (-0.2, 51.2, 0.2, 51.8), end="2026-12-15")
    assert got["scene_id"].tolist() == ["B"]
    assert l2a.from_index(index, (30.0, 0.0, 31.0, 1.0)).empty
    with pytest.raises(ValueError):
        l2a.index_month(2026, 12, IndexClient([]))


def test_a_failing_day_is_retried_and_then_raises(monkeypatch):
    monkeypatch.setattr(l2a.time, "sleep", lambda seconds: None)

    class Flaky:
        calls = 0

        def search(self, **kwargs):
            Flaky.calls += 1
            if Flaky.calls == 1:
                raise RuntimeError("Internal server error")
            return type("R", (), {"items": lambda s: iter([])})()

    rows, skipped = l2a._day_rows(Flaky(), pd.Timestamp("2026-12-01"), 1000)
    assert rows == [] and Flaky.calls == 2

    class Down:
        def search(self, **kwargs):
            raise RuntimeError("down")

    with pytest.raises(RuntimeError, match="failed 4 times"):
        l2a._day_rows(Down(), pd.Timestamp("2026-12-01"), 1000)
