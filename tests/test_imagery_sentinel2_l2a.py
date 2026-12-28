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

from planetary_datasets.common.period_index import read_ledger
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


NOW = pd.Timestamp("2027-02-01")
BOX = (-0.2, 51.2, 0.2, 51.8)


class Found:
    def __init__(self, hit, matched):
        self.hit, self._matched = hit, matched

    def items(self):
        return iter(self.hit)

    def matched(self):
        return self._matched


class IndexClient:
    """Filters its items by the requested interval; ``lie`` shifts the reported count."""

    def __init__(self, items, lie=0, duplicate=False):
        self.items, self.lie, self.duplicate, self.calls = items, lie, duplicate, 0

    def search(self, **kwargs):
        self.calls += 1
        start, end = (pd.Timestamp(t) for t in kwargs["datetime"].split("/"))
        hit = [i for i in self.items if start <= pd.Timestamp(i.datetime) <= end]
        count = len(hit) + (self.lie if hit else 0)
        return Found(hit + hit if self.duplicate else hit, count)


def ring_item(name, when, cloud, ring, geometry_type="Polygon", with_scl=True, **props):
    coordinates = [ring] if geometry_type == "Polygon" else [[ring]]
    lons = [p[0] for p in ring]
    item = pystac.Item(
        id=name,
        geometry={"type": geometry_type, "coordinates": coordinates},
        bbox=[min(lons), min(p[1] for p in ring), max(lons), max(p[1] for p in ring)],
        datetime=when,
        properties={
            "eo:cloud_cover": cloud,
            "proj:code": ZONE,
            "grid:code": "MGRS-30UXC",
            "platform": "sentinel-2b",
            "s2:processing_baseline": "05.10",
            "s2:nodata_pixel_percentage": 1.5,
            **props,
        },
    )
    item.add_asset("red", pystac.Asset(href=f"s3://sentinel-cogs/{name}/B04.tif"))
    if with_scl:
        item.add_asset("scl", pystac.Asset(href=f"s3://sentinel-cogs/{name}/SCL.tif"))
    return item


def index_item(name, when, cloud, west=-0.5, with_scl=True, **props):
    ring = [[west, 51.0], [west + 1, 51.0], [west + 1, 52.0], [west, 52.0], [west, 51.0]]
    return ring_item(name, when, cloud, ring, with_scl=with_scl, **props)


def at(day, hour=11):
    return dt.datetime(2026, 12, day, hour, 0, 0, tzinfo=dt.UTC)


def test_month_index_has_footprints_and_every_scene_and_appends_once(local_config):
    import xarray as xr

    items = [
        index_item("B", at(11), 80.0),
        index_item("A", at(3), 5.0, west=10.0),
        index_item("C", at(4), 5.0, with_scl=False),
        index_item("N", at(5), None),
    ]
    repo = local_config.icechunk_repo("test/s2_index.icechunk")
    assert l2a.append_month(repo, 2026, 12, IndexClient(items), now=NOW) == 4
    assert l2a.append_month(repo, 2026, 12, IndexClient(items), now=NOW) == 0
    got = xr.open_zarr(repo.readonly_session("main").store, consolidated=False).load()
    assert got.scene_id.values.tolist() == ["A", "C", "N", "B"]
    assert got.href_SCL.values.tolist()[1] == ""
    assert np.isnan(got.cloud_cover.values[2]) and got.cloud_cover.values[3] == 80.0
    assert got.corner_lat.shape == (4, l2a.MAX_VERTICES)
    assert np.isfinite(got.corner_lon.values[0, :4]).all()
    assert np.isnan(got.corner_lon.values[0, 4:]).all()
    assert got.west.values[0] == 10.0 and got.east.values[0] == 11.0
    assert got.mgrs.values[0] == "MGRS-30UXC" and got.baseline.values[0] == "05.10"
    entry = read_ledger(repo)["2026-12"]
    assert entry["incomplete"] == 1 and entry["matched"] == 4 and entry["complete"] is True


def test_a_month_that_has_not_settled_is_left_alone(local_config):
    repo = local_config.icechunk_repo("test/s2_unsettled.icechunk")
    client = IndexClient([index_item("B", at(11), 80.0)])
    assert l2a.append_month(repo, 2026, 12, client, now=pd.Timestamp("2027-01-02")) == 0
    assert client.calls == 0


def test_a_day_whose_count_differs_from_the_service_raises(monkeypatch):
    monkeypatch.setattr(l2a.time, "sleep", lambda seconds: None)
    item = index_item("B", at(11), 80.0)
    with pytest.raises(RuntimeError, match="returned 1 scenes, service counts 2"):
        l2a.index_month(2026, 12, IndexClient([item], lie=1))


def test_an_empty_day_needs_a_zero_count_on_the_second_query():
    class Quiet(IndexClient):
        def search(self, **kwargs):
            self.calls += 1
            return Found([], 0 if self.calls == 1 else 7)

    with pytest.raises(RuntimeError, match="returned 0 scenes, service counts 7"):
        l2a._day_rows(Quiet([]), pd.Timestamp("2026-12-01"), 200)


def test_a_truly_empty_day_is_accepted():
    client = IndexClient([])
    assert l2a._day_rows(client, pd.Timestamp("2026-12-01"), 200) == ([], 0, 0)


def test_duplicate_ids_are_dropped_and_only_api_errors_are_retried(monkeypatch):
    monkeypatch.setattr(l2a.time, "sleep", lambda seconds: None)
    items = [index_item("B", at(11), 80.0)]
    rows, incomplete, matched = l2a._day_rows(
        IndexClient(items, duplicate=True), pd.Timestamp("2026-12-11"), 200
    )
    assert len(rows) == 1 and matched == 1

    class Broken:
        calls = 0

        def search(self, **kwargs):
            Broken.calls += 1
            raise ValueError("a bug")

    with pytest.raises(ValueError):
        l2a._day_rows(Broken(), pd.Timestamp("2026-12-11"), 200)
    assert Broken.calls == 1


def test_a_failing_service_is_retried_and_then_raises_from_the_last_error(monkeypatch):
    from pystac_client.exceptions import APIError

    monkeypatch.setattr(l2a.time, "sleep", lambda seconds: None)

    class Down:
        calls = 0

        def search(self, **kwargs):
            Down.calls += 1
            raise APIError("Internal server error")

    with pytest.raises(RuntimeError, match="failed 4 times") as caught:
        l2a._day_rows(Down(), pd.Timestamp("2026-12-01"), 200)
    assert isinstance(caught.value.__cause__, APIError) and Down.calls == 4


def test_a_scene_published_out_of_time_order_raises(local_config):
    repo = local_config.icechunk_repo("test/s2_late.icechunk")
    later = [index_item("B", at(20), 5.0)]
    assert l2a.append_month(repo, 2026, 12, IndexClient(later), now=NOW) == 1
    with pytest.raises(ValueError, match="older than the store's newest row"):
        l2a.append_period(
            repo,
            l2a.index_month(2026, 12, IndexClient([index_item("E", at(2), 5.0)])),
            "2026-12-b",
            pd.Timestamp("2027-01-01"),
            "scene_id",
            "x",
            late="raise",
        )


def test_values_longer_than_their_columns_are_refused():
    item = index_item("B" * 60, at(11), 5.0)
    with pytest.raises(ValueError, match="longer than the 48 characters"):
        l2a._index_rows([item])
    long_href = index_item("B", at(11), 5.0)
    long_href.assets["red"].href = "s3://" + "x" * 300
    with pytest.raises(ValueError, match="longer than the 200 characters"):
        l2a._index_rows([long_href])


def test_footprints_in_the_antimeridian_frame_multipolygons_and_poles():
    ring = [[179.5, -17.0], [180.0, -17.0], [180.0, -16.0], [179.5, -16.0], [179.5, -17.0]]
    ring2 = [[-180.0, -17.0], [-179.4, -17.0], [-179.4, -16.0], [-180.0, -16.0], [-180.0, -17.0]]
    multi = {"type": "MultiPolygon", "coordinates": [[ring], [ring2]]}
    fp = l2a.footprint(multi)
    assert fp["crosses"] and fp["box"][0] == 179.5 and abs(fp["box"][2] - 180.6) < 1e-9
    assert len(fp["hull"]) == 4 + 0 or len(fp["hull"]) >= 4
    wrap = {
        "type": "Polygon",
        "coordinates": [
            [[179.0, 10.0], [-179.0, 10.0], [-179.0, 11.0], [179.0, 11.0], [179.0, 10.0]]
        ],
    }
    fp = l2a.footprint(wrap)
    assert fp["box"][0] == 179.0 and fp["box"][2] == 181.0
    polar = {
        "type": "Polygon",
        "coordinates": [
            [
                [-180.0, 80.0],
                [-90.0, 80.0],
                [0.0, 80.0],
                [90.0, 80.0],
                [180.0, 80.0],
                [-180.0, 80.0],
            ]
        ],
    }
    fp = l2a.footprint(polar)
    assert fp["polar"] and fp["box"] == (-180.0, 80.0, 180.0, 90.0)
    assert l2a.footprint(None, [1, 2, 3, 4])["box"] == (1.0, 2.0, 3.0, 4.0)
    with pytest.raises(ValueError):
        l2a.footprint({"type": "Point", "coordinates": [0, 0]})


def test_from_index_filters_by_box_time_cloud_and_across_the_antimeridian(monkeypatch):
    fiji = [
        [179.5, -17.0],
        [180.5 - 360, -17.0],
        [180.5 - 360, -16.0],
        [179.5, -16.0],
        [179.5, -17.0],
    ]
    items = [
        index_item("B", at(11), 80.0),
        index_item("A", at(3), 5.0, west=10.0),
        index_item("D", at(20), 5.0),
        ring_item("F", at(6), 1.0, fiji),
    ]
    index = l2a.index_month(2026, 12, IndexClient(items))
    assert l2a.from_index(index, BOX)["scene_id"].tolist() == ["B", "D"]
    assert l2a.from_index(index, BOX, max_cloud=10.0)["scene_id"].tolist() == ["D"]
    assert l2a.from_index(index, BOX, end="2026-12-15")["scene_id"].tolist() == ["B"]
    assert l2a.from_index(index, (30.0, 0.0, 31.0, 1.0)).empty
    assert l2a.from_index(index, (179.9, -16.8, -179.9, -16.2))["scene_id"].tolist() == ["F"]
    assert l2a.from_index(index, (-179.9, -16.8, -179.6, -16.2))["scene_id"].tolist() == ["F"]
    with pytest.raises(l2a.NoScenes):
        l2a.index_month(2026, 12, IndexClient([]))


def test_an_over_width_value_aborts_the_month_and_an_empty_month_is_skipped(local_config):
    repo = local_config.icechunk_repo("test/s2_wide.icechunk")
    wide = index_item("B" * 60, at(11), 5.0)
    with pytest.raises(ValueError, match="longer than the 48 characters"):
        l2a.append_month(repo, 2026, 12, IndexClient([wide]), now=NOW)
    assert l2a.append_month(repo, 2026, 12, IndexClient([]), now=NOW) == 0


def test_nan_cloud_passes_the_cloud_filter_and_boxes_normalise():
    item = index_item("N", at(11), 5.0)
    del item.properties["eo:cloud_cover"]
    index = l2a.index_month(2026, 12, IndexClient([item]))
    assert l2a.from_index(index, BOX, max_cloud=10.0)["scene_id"].tolist() == ["N"]
    assert l2a.footprint(None, [179.0, 10.0, -179.0, 11.0])["box"] == (179.0, 10.0, 181.0, 11.0)
    assert l2a.footprint(None, [1, 2, 0, 3, 4, 9])["box"] == (1.0, 2.0, 3.0, 4.0)


def test_verify_and_reconcile_keep_scenes_published_later(local_config):
    repo = local_config.icechunk_repo("test/s2_rec.icechunk")
    late = local_config.icechunk_repo("test/s2_rec_late.icechunk")
    first = [index_item("B", at(11), 5.0), index_item("D", at(20), 5.0)]
    assert l2a.append_month(repo, 2026, 12, IndexClient(first), now=NOW) == 2
    now = [*first, index_item("A", at(3), 5.0)]
    fields = l2a.verify_month(repo, late, 2026, 12, IndexClient(now), now=NOW)
    assert fields["missing_ids_count"] == 1 and fields["new_ids_count"] == 0
    assert fields["matched_now"] == 3
    entry = read_ledger(repo)["2026-12"]
    assert entry["missing_ids_count"] == 1 and entry["rows"] == 2
    assert l2a.reconcile_month(repo, late, 2026, 12, IndexClient(now), now=NOW) == 1
    assert l2a.reconcile_month(repo, late, 2026, 12, IndexClient(now), now=NOW) == 0
    entry = read_ledger(repo)["2026-12"]
    assert entry["revisions_total"] == 1 and entry["revisions"][0]["added"] == 1
    assert entry["missing_ids_count"] == 1  # carried until verified again
    # a scene that left the service stays stored and is only counted
    gone = l2a.verify_month(repo, late, 2026, 12, IndexClient(first[:1]), now=NOW)
    assert gone["new_ids_count"] == 2 and gone["missing_ids_count"] == 0


def test_late_ids_of_other_months_are_not_counted(local_config):
    repo = local_config.icechunk_repo("test/s2_multi.icechunk")
    late = local_config.icechunk_repo("test/s2_multi_late.icechunk")
    dec = [index_item("D1", at(11), 5.0)]
    nov = [index_item("N1", dt.datetime(2026, 11, 5, 11, tzinfo=dt.UTC), 5.0)]
    assert l2a.append_month(repo, 2026, 11, IndexClient(nov), now=NOW) == 1
    assert l2a.append_month(repo, 2026, 12, IndexClient(dec), now=NOW) == 1
    extra_nov = [*nov, index_item("N2", dt.datetime(2026, 11, 6, 11, tzinfo=dt.UTC), 5.0)]
    assert l2a.reconcile_month(repo, late, 2026, 11, IndexClient(extra_nov), now=NOW) == 1
    fields = l2a.verify_month(repo, late, 2026, 12, IndexClient(dec), now=NOW)
    assert fields["new_ids_count"] == 0 and fields["missing_ids_count"] == 0
    assert read_ledger(repo)["2026-12"].get("revisions_total") is None


def test_verify_and_reconcile_refuse_unindexed_and_incomplete_months(local_config):
    repo = local_config.icechunk_repo("test/s2_refuse.icechunk")
    late = local_config.icechunk_repo("test/s2_refuse_late.icechunk")
    client = IndexClient([index_item("B", at(11), 5.0)])
    with pytest.raises(ValueError, match="never indexed"):
        l2a.verify_month(repo, late, 2026, 12, client)
    with pytest.raises(ValueError, match="never indexed"):
        l2a.reconcile_month(repo, late, 2026, 12, client)
    soon = pd.Timestamp("2027-01-02")
    assert l2a.append_month(repo, 2026, 12, client, now=soon) == 0  # unsettled: not written
    from planetary_datasets.common.period_index import append_period

    ds = l2a.index_month(2026, 12, client)
    append_period(repo, ds, "2026-12", pd.Timestamp("2027-01-01"), "scene_id", "x", now=soon)
    with pytest.raises(ValueError, match="not complete"):
        l2a.verify_month(repo, late, 2026, 12, client)


def test_a_service_without_a_count_raises():
    class NoCount(IndexClient):
        def search(self, **kwargs):
            return Found([], None)

    with pytest.raises(RuntimeError, match="service counts None"):
        l2a._service_ids(NoCount([]), 2026, 12)


def test_a_failing_day_stops_the_month(monkeypatch):
    class Down:
        def search(self, **kwargs):
            raise ValueError("a bug")

    with pytest.raises(ValueError, match="a bug"):
        l2a._service_ids(Down(), 2026, 12)


def test_a_bad_geometry_aborts_the_month(local_config):
    repo = local_config.icechunk_repo("test/s2_bad.icechunk")
    point = index_item("P", at(11), 5.0)
    point.geometry = {"type": "Point", "coordinates": [0, 0]}
    with pytest.raises(ValueError):
        l2a.append_month(repo, 2026, 12, IndexClient([point]), now=NOW)


def _polygon(count, radius=1.0):
    import math

    return [
        [
            10 + radius * math.cos(2 * math.pi * k / count),
            50 + radius * math.sin(2 * math.pi * k / count),
        ]
        for k in range(count)
    ]


def _contains(polygon, point, tolerance=1e-9):
    """Whether the convex counter-clockwise ``polygon`` contains ``point``."""
    n = len(polygon)
    for i in range(n):
        a, b = polygon[i], polygon[(i + 1) % n]
        cross = (b[0] - a[0]) * (point[1] - a[1]) - (b[1] - a[1]) * (point[0] - a[0])
        if cross < -tolerance:
            return False
    return True


def _inside_box(box, points):
    return all(
        box[0] - 1e-9 <= x <= box[2] + 1e-9 and box[1] - 1e-9 <= y <= box[3] + 1e-9
        for x, y in points
    )


def test_a_hull_over_the_vertex_limit_is_enclosed_not_cut_and_flagged():
    ring = _polygon(60)
    ring.append(ring[0])
    fp = l2a.footprint({"type": "Polygon", "coordinates": [ring]})
    original = l2a._hull([tuple(p) for p in ring])
    assert len(original) == 60 and fp["simplified"] == 1 and len(fp["hull"]) <= l2a.MAX_VERTICES
    assert all(_contains(fp["hull"], p) for p in original)
    assert _inside_box(fp["box"], fp["hull"]) and _inside_box(fp["box"], original)
    small = l2a.footprint({"type": "Polygon", "coordinates": [[*_polygon(8), _polygon(8)[0]]]})
    assert small["simplified"] == 0 and len(small["hull"]) == 8


def test_an_antimeridian_hull_over_the_limit_is_enclosed_in_the_shifted_frame():
    ring = [[179.0 + 2.0 * (x - 10) + 1.0, y] for x, y in _polygon(60)]
    ring = [[lon - 360 if lon > 180 else lon, lat] for lon, lat in ring]
    ring.append(ring[0])
    fp = l2a.footprint({"type": "Polygon", "coordinates": [ring]})
    shifted = [(lon + 360 if lon < 0 else lon, lat) for lon, lat in ring]
    original = l2a._hull(shifted)
    assert fp["crosses"] and fp["simplified"] == 1 and len(fp["hull"]) <= l2a.MAX_VERTICES
    assert fp["box"][2] > 180 and all(_contains(fp["hull"], p) for p in original)
    assert _inside_box(fp["box"], fp["hull"])


def test_a_spike_is_refused_and_the_box_is_used_when_nothing_can_be_bridged():
    # a long thin sliver: neighbouring edges are nearly parallel, so any bridge flies far out
    top = [(k * 0.1, 0.0001 * (k - 17) ** 2) for k in range(34)]
    hull = l2a._hull(top)
    bounds = (-0.1, -0.1, 3.5, 0.2)
    reduced, code = l2a._enclosing(hull, 32, bounds)
    assert all(_contains(reduced, p) for p in hull)
    assert all(bounds[0] <= x <= bounds[2] and bounds[1] <= y <= bounds[3] for x, y in reduced)
    # bounds that no bridge point can satisfy force the box
    tight = (0.0, 0.0, 0.0, 0.0)
    boxed, code = l2a._enclosing(hull, 32, tight)
    assert code == l2a.BOXED and len(boxed) == 4
    assert all(_contains(boxed, p) for p in hull)
    wide = [[x, y] for x, y in _polygon(60, radius=1.0)]
    wide.append(wide[0])
    assert l2a.footprint({"type": "Polygon", "coordinates": [wide]})["simplified"] in (1, 2)


def test_a_pole_bridge_is_refused():
    hull = l2a._hull([(float(k), 89.9 + 0.001 * (k % 3)) for k in range(34)])
    reduced, code = l2a._enclosing(hull, 32, (-5.0, 80.0, 40.0, 95.0))
    assert all(y <= 90.0 for _, y in reduced) and all(_contains(reduced, p) for p in hull)


def test_a_simplified_scene_is_written_and_old_stores_gain_the_flag(local_config):
    import zarr

    repo = local_config.icechunk_repo("test/s2_hull.icechunk")
    many = ring_item("H", at(11), 5.0, [*_polygon(60), _polygon(60)[0]])
    first = [index_item("P", at(3), 5.0), index_item("Q", at(4), 5.0), index_item("R", at(5), 5.0)]
    assert l2a.append_month(repo, 2026, 12, IndexClient(first), now=NOW) == 3
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+").__delitem__("hull_simplified")
    session.commit("simulate an older store")
    ds = l2a.index_month(2026, 12, IndexClient([many]))
    assert int(ds["hull_simplified"].values[0]) == 1
    assert l2a.ensure_hull_flag(repo) is True and l2a.ensure_hull_flag(repo) is False
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    flag, like = group["hull_simplified"], group["polar"]
    assert flag.shape == like.shape == (3,) and flag.chunks == like.chunks
    assert flag[:].tolist() == [0, 0, 0]
    assert "hull_simplified" in group.attrs["revisions"]
    # a month with a simplified scene appends cleanly to the migrated store
    assert l2a.append_month(repo, 2026, 12, IndexClient([many]), now=NOW) == 0  # complete: kept


def test_reconcile_adds_the_flag_to_a_late_store_written_before_it(local_config):
    import zarr

    repo = local_config.icechunk_repo("test/s2_late_flag.icechunk")
    late = local_config.icechunk_repo("test/s2_late_flag_late.icechunk")
    plain = [index_item("P", at(3), 5.0)]
    l2a.append_month(repo, 2026, 12, IndexClient(plain), now=NOW)
    more = [*plain, index_item("Q", at(4), 5.0)]
    assert l2a.reconcile_month(repo, late, 2026, 12, IndexClient(more), now=NOW) == 1
    session = late.writable_session("main")
    zarr.open_group(session.store, mode="r+").__delitem__("hull_simplified")
    session.commit("simulate an older late store")
    many = ring_item("H", at(11), 5.0, [*_polygon(60), _polygon(60)[0]])
    both = [*more, many]
    later = NOW + pd.Timedelta(hours=1)
    assert l2a.reconcile_month(repo, late, 2026, 12, IndexClient(both), now=later) == 1
    group = zarr.open_group(late.readonly_session("main").store, mode="r")
    assert group["hull_simplified"][:].tolist() == [0, 1]
