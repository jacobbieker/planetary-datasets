"""Sentinel-1 RTC reader: STAC rows, SAS signing, window reads and nodata, offline."""

from __future__ import annotations

import datetime as dt
import io
import json

import numpy as np
import pystac
import pytest
import rasterio
from pyproj import Transformer
from rasterio.transform import from_origin

from planetary_datasets.providers.imagery import sentinel1_rtc as s1

ZONE = "EPSG:32630"
WEST, NORTH = 500000.0, 5700500.0


def write(path, value):
    data = np.full((1, 60, 60), value, dtype="float32")
    data[0, 0, 0] = s1.NODATA
    with rasterio.open(
        path, "w", driver="GTiff", width=60, height=60, count=1, dtype="float32", crs=ZONE,
        transform=from_origin(WEST, NORTH, 10.0, 10.0), nodata=s1.NODATA,
    ) as dst:  # fmt: skip
        dst.write(data)


def make_item(tmp_path):
    item = pystac.Item(
        id="S1C_IW_GRDH_1SDV_20261227T060558_rtc",
        geometry=None,
        bbox=[-0.4, 50.4, 3.6, 52.3],
        datetime=dt.datetime(2026, 12, 27, 6, 6, 10, tzinfo=dt.UTC),
        properties={
            "proj:code": ZONE,
            "sat:orbit_state": "descending",
            "sat:relative_orbit": 8,
            "platform": "sentinel-1c",
        },
    )
    for band, value in (("vv", 0.2), ("vh", 0.05)):
        path = tmp_path / f"{band}.tiff"
        write(path, value)
        item.add_asset(band, pystac.Asset(href=str(path)))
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
    lon, lat = to_wgs.transform([WEST + 100, WEST + 400], [NORTH - 400, NORTH - 100])
    return min(lon), min(lat), max(lon), max(lat)


@pytest.fixture(autouse=True)
def clear_caches():
    s1._SEARCHES.clear()
    s1._TOKENS.clear()


def test_search_returns_plain_links_and_is_cached(tmp_path):
    client = FakeClient([make_item(tmp_path)])
    rows = s1.search(box(), "2026-12-20", "2026-12-28", limit=7, client=client)
    call = client.calls[0]
    assert call["collections"] == ["sentinel-1-rtc"] and call["max_items"] == 7
    assert call["datetime"] == "2026-12-20/2026-12-28"
    (row,) = rows.to_dict("records")
    assert row["crs"] == ZONE and row["orbit_state"] == "descending" and row["north"] == 52.3
    assert "?" not in row["href_vv"] and "st=" not in json.dumps(row, default=str)
    again = s1.search(box(), "2026-12-20", "2026-12-28", limit=7, client=FakeClient([]))
    assert again is rows
    assert s1.search(box(), "2020-01-01", "2020-01-02", client=FakeClient([])).empty
    with pytest.raises(ValueError):
        s1.search((2.0, 1.0, 1.0, 2.0), "2026-12-20", "2026-12-28")


def test_read_masks_nodata_and_attribution_carries_no_token(tmp_path):
    scene = s1.search(box(), "2026-12-20", "2026-12-28", client=FakeClient([make_item(tmp_path)]))
    array = s1.read(box(), scene.iloc[0], sign=False)
    assert array.dims == ("band", "y", "x") and list(array.band.values) == ["vv", "vh"]
    assert float(array.sel(band="vv").mean()) == pytest.approx(0.2)
    assert float(array.sel(band="vh").mean()) == pytest.approx(0.05)
    assert array.attrs["attribution"].startswith("Contains modified Copernicus Sentinel data 2026")
    assert "st=" not in json.dumps(array.attrs)
    with pytest.raises(ValueError, match="has no bands"):
        s1.read(box(), scene.iloc[0], bands=("hh",), sign=False)


def test_sas_token_is_cached_until_near_expiry(monkeypatch):
    calls = []

    def fake_open(request, timeout=0):
        calls.append(request.full_url)
        expiry = dt.datetime.now(dt.UTC) + dt.timedelta(hours=1)
        body = {"token": "st=abc&sig=def", "msft:expiry": expiry.isoformat()}
        return io.BytesIO(json.dumps(body).encode())

    monkeypatch.setattr(s1.urllib.request, "urlopen", lambda r, timeout=0: fake_open(r, timeout))
    assert s1.signed("https://x/y.tiff") == "https://x/y.tiff?st=abc&sig=def"
    s1.signed("https://x/z.tiff")
    assert len(calls) == 1 and calls[0].endswith("/sentinel1euwestrtc/sentinel1-grd-rtc")
    s1._TOKENS[(s1.ACCOUNT, s1.CONTAINER)] = ("old", 0.0)
    assert s1.sas_token() == "st=abc&sig=def" and len(calls) == 2
