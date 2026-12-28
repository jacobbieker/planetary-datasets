"""Landsat C2 L2 index and in-place reader, offline, on tiny GeoTIFFs and fake STAC items."""

from __future__ import annotations

import datetime as dt

import numpy as np
import pandas as pd
import pystac
import pytest
import rasterio
from pyproj import Transformer
from rasterio.transform import from_origin

from planetary_datasets.providers.imagery import landsat_c2l2 as ls

ZONE = "EPSG:32630"
WEST, NORTH = 500000.0, 5700000.0


def write(path, dn):
    data = np.full((1, 40, 40), dn, dtype="uint16")
    data[0, 0, 0] = 0
    with rasterio.open(
        path, "w", driver="GTiff", width=40, height=40, count=1, dtype="uint16", crs=ZONE,
        transform=from_origin(WEST, NORTH, 30.0, 30.0), nodata=0,
    ) as dst:  # fmt: skip
        dst.write(data)


def make_item(tmp_path, name, when, cloud=10.0, st_dn=40000):
    ring = [[-0.5, 51.0], [0.5, 51.0], [0.5, 52.0], [-0.5, 52.0], [-0.5, 51.0]]
    item = pystac.Item(
        id=name,
        geometry={"type": "Polygon", "coordinates": [ring]},
        bbox=[-0.5, 51.0, 0.5, 52.0],
        datetime=when,
        properties={
            "proj:code": ZONE,
            "platform": "landsat-9",
            "eo:cloud_cover": cloud,
            "landsat:cloud_cover_land": cloud + 1,
            "landsat:wrs_path": "202",
            "landsat:wrs_row": "024",
            "landsat:collection_category": "T1",
            "view:sun_elevation": 14.0,
            "view:off_nadir": 0,
        },
    )
    for band, dn in (("lwir11", st_dn), ("red", 20000), ("qa_pixel", 21824)):
        path = tmp_path / f"{name}_{band}.tif"
        write(path, dn)
        item.add_asset(band, pystac.Asset(href=str(path)))
    return item


class FakeClient:
    def __init__(self, items):
        self.items, self.calls = items, []

    def search(self, **kwargs):
        self.calls.append(kwargs)
        return type("R", (), {"items": lambda s: iter(self.items)})()


def box():
    to_wgs = Transformer.from_crs(ZONE, "EPSG:4326", always_xy=True)
    lon, lat = to_wgs.transform([WEST + 100, WEST + 400], [NORTH - 400, NORTH - 100])
    return min(lon), min(lat), max(lon), max(lat)


def test_search_rows_are_unsigned_and_sorted(tmp_path):
    late = make_item(tmp_path, "LC09_B", dt.datetime(2026, 12, 11, 10, 58, 47, 7, tzinfo=dt.UTC))
    early = make_item(tmp_path, "LC09_A", dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.UTC), 80.0)
    client = FakeClient([late, early])
    frame = ls.search(box(), "2026-12-01", "2026-12-27", max_cloud=90, client=client)
    assert frame["id"].tolist() == ["LC09_A", "LC09_B"]
    assert client.calls[0]["query"] == {"eo:cloud_cover": {"lte": 90}}
    assert frame.loc[0, "wrs_path"] == 202 and len(frame.loc[0, "corner_lon"]) == 4
    assert "?" not in frame.loc[0, "href_lwir11"]


def test_read_calibrates_st_reflectance_and_keeps_qa(tmp_path):
    item = make_item(tmp_path, "LC09_A", dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.UTC))
    scene = ls.search(box(), "2026-12-01", "2026-12-27", client=FakeClient([item])).iloc[0]
    out = ls.read(box(), scene, ("lwir11", "red", "qa_pixel"), sign=False)
    st, red, qa = (
        out.sel(band="lwir11").values,
        out.sel(band="red").values,
        out.sel(band="qa_pixel"),
    )
    assert np.nanmax(st) == pytest.approx(40000 * 0.00341802 + 149.0, rel=1e-5)
    assert np.nanmax(red) == pytest.approx(20000 * 2.75e-05 - 0.2, rel=1e-5)
    assert float(qa.max()) == 21824.0
    assert out.attrs["license"].startswith("Public domain")
    with pytest.raises(ValueError):
        ls.read(box(), scene, ("swir16",), sign=False)


def test_month_index_appends_once_and_is_ascending(tmp_path, local_config):
    items = [
        make_item(tmp_path, "LC09_B", dt.datetime(2026, 12, 11, 10, 58, 47, 700, tzinfo=dt.UTC)),
        make_item(tmp_path, "LC09_A", dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.UTC), 80.0),
    ]
    repo = local_config.icechunk_repo("test/landsat_index.icechunk")
    assert ls.append_month(repo, 2026, 12, FakeClient(items)) == 2
    assert ls.append_month(repo, 2026, 12, FakeClient(items)) == 0
    import xarray as xr

    got = xr.open_zarr(repo.readonly_session("main").store, consolidated=False).load()
    assert got.scene_id.values.tolist() == ["LC09_A", "LC09_B"]
    assert (np.diff(got.time.values.astype("int64")) >= 0).all()
    assert got.corner_lat.shape == (2, 4) and got.cloud_cover.values.tolist() == [80.0, 10.0]
    assert pd.Timestamp(got.time.values[1]).second == 47


def test_partial_month_is_completed_and_naive_times_are_accepted(tmp_path, local_config):
    from planetary_datasets.common.period_index import read_ledger

    first = make_item(tmp_path, "LC09_A", dt.datetime(2026, 12, 3, 10, 0, 0, tzinfo=dt.UTC))
    second = make_item(tmp_path, "LC09_B", dt.datetime(2026, 12, 11, 10, 0, 0, tzinfo=dt.UTC))
    repo = local_config.icechunk_repo("test/landsat_partial.icechunk")
    in_month = pd.Timestamp("2026-12-15")
    assert ls.append_month(repo, 2026, 12, FakeClient([first]), now=in_month) == 1
    assert read_ledger(repo)["2026-12"]["complete"] is False
    assert ls.append_month(repo, 2026, 12, FakeClient([first, second]), now=in_month) == 1
    done = pd.Timestamp("2027-01-10")
    assert ls.append_month(repo, 2026, 12, FakeClient([first, second]), now=done) == 0
    entry = read_ledger(repo)["2026-12"]
    assert entry["rows"] == 2 and entry["complete"] is True and entry["skipped"] == 0
    naive = make_item(tmp_path, "LC09_C", dt.datetime(2026, 12, 20, 10, 0, 0))
    ds = ls.index_month(2026, 12, FakeClient([naive]))
    assert pd.Timestamp(ds.time.values[0]) == pd.Timestamp("2026-12-20 10:00:00")
