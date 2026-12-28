"""Sentinel-1 RTC reader: STAC rows, SAS signing, window reads and nodata, offline."""

from __future__ import annotations

import datetime as dt
import io
import json
import logging
import urllib.parse
import traceback

import numpy as np
import pandas as pd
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


def make_item(tmp_path, code=ZONE, pols=("vv", "vh"), name="S1C_IW_GRDH_1SDV_20261227T060558_rtc"):
    item = pystac.Item(
        id=name,
        geometry=None,
        bbox=[-0.4, 50.4, 3.6, 52.3],
        datetime=dt.datetime(2026, 12, 27, 6, 6, 10, tzinfo=dt.UTC),
        properties={
            "proj:code": code,
            "sat:orbit_state": "descending",
            "sat:relative_orbit": 8,
            "platform": "sentinel-1c",
        },
    )
    for band, value in zip(pols, (0.2, 0.05), strict=False):
        path = tmp_path / f"{name}-{band}.tiff"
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
    yield
    s1._SEARCHES.clear()


def test_search_returns_plain_links_and_is_cached(tmp_path):
    client = FakeClient([make_item(tmp_path)])
    rows = s1.search(box(), "2026-05-01", "2026-06-01", limit=7, client=client)
    call = client.calls[0]
    assert call["collections"] == ["sentinel-1-rtc"] and call["max_items"] == 7
    assert call["datetime"] == "2026-05-01/2026-06-01"
    (row,) = rows.to_dict("records")
    assert row["crs"] == ZONE and row["orbit_state"] == "descending" and row["north"] == 52.3
    assert "?" not in row["href_vv"] and "st=" not in json.dumps(row, default=str)
    rows.loc[0, "id"] = "mutated"
    old = s1.search(box(), "2026-05-01", "2026-06-01", limit=7, client=FakeClient([]))
    assert old.loc[0, "id"] == "S1C_IW_GRDH_1SDV_20261227T060558_rtc"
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


def test_recent_queries_are_not_served_from_the_cache(tmp_path):
    end = pd.Timestamp.now(tz="UTC").strftime("%Y-%m-%d")
    first = FakeClient([make_item(tmp_path)])
    s1.search(box(), "2026-12-01", end, client=first)
    second = FakeClient([])
    assert s1.search(box(), "2026-12-01", end, client=second).empty and len(second.calls) == 1


def test_old_cache_entries_expire(tmp_path, monkeypatch):
    client = FakeClient([make_item(tmp_path)])
    s1.search(box(), "2026-05-01", "2026-06-01", client=client)
    key = next(iter(s1._SEARCHES))
    s1._SEARCHES[key] = (s1._SEARCHES[key][0] - s1.CACHE_TTL_S - 1, s1._SEARCHES[key][1])
    assert s1.search(box(), "2026-05-01", "2026-06-01", client=FakeClient([])).empty


def test_mixed_crs_other_pols_and_unusable_scenes(tmp_path):
    items = [
        make_item(tmp_path, name="a"),
        make_item(tmp_path, code="EPSG:32631", name="b"),
        make_item(tmp_path, pols=("hh", "hv"), name="c"),
        make_item(tmp_path, code=None, name="d"),
        make_item(tmp_path, pols=(), name="e"),
    ]
    rows = s1.search(box(), "2026-05-01", "2026-06-01", client=FakeClient(items))
    assert sorted(rows["id"]) == ["a", "b", "c"] and rows.attrs["skipped"] == 2
    assert dict(zip(rows["id"], rows["crs"], strict=True))["b"] == "EPSG:32631"
    assert dict(zip(rows["id"], rows["pols"], strict=True)) == {
        "a": "vv+vh", "b": "vv+vh", "c": "hh+hv"
    }  # fmt: skip
    hh = s1.read(box(), rows[rows["id"] == "c"].iloc[0], sign=False)
    assert list(hh.band.values) == ["hh", "hv"]


def test_a_failed_read_leaks_no_sas_token(tmp_path, monkeypatch):
    scene = s1.search(
        box(), "2026-05-01", "2026-06-01", client=FakeClient([make_item(tmp_path)])
    ).iloc[0]
    secret = "st=2026-12-27T10%3A00&se=2026-12-28&sig=SECRETSIG%2Fabc"
    s1._TOKENS[(s1.ACCOUNT, s1.CONTAINER)] = (secret, 9e12)

    def boom(paths, *args, **kwargs):
        raise OSError(f"'/vsicurl/{paths[0]}' not recognized as a supported file format")

    monkeypatch.setattr(s1._cog, "read_window", boom)
    with pytest.raises(RuntimeError) as caught:
        s1.read(box(), scene)
    chain = "".join(traceback.format_exception(caught.value))
    for text in (str(caught.value), chain, repr(caught.value.__context__)):
        assert "sig=" not in text.replace("sig=<redacted>", "") and "SECRETSIG" not in text
        assert "st=2026" not in text
    assert str(scene["href_vv"]) in str(caught.value)
    assert "sig=SECRET" not in s1.scrub("x.tiff?st=a&se=b&sig=SECRETSIG")


def test_a_refused_token_endpoint_raises_a_clear_error(monkeypatch):
    def refuse(request, timeout=0):
        raise s1.urllib.error.HTTPError(request.full_url, 403, "Forbidden", {}, None)

    monkeypatch.setattr(s1.urllib.request, "urlopen", refuse)
    with pytest.raises(RuntimeError, match="may now require an account"):
        s1.sas_token()


def test_gdal_log_records_are_scrubbed_during_a_read(tmp_path, monkeypatch, caplog):
    scene = s1.search(
        box(), "2026-05-01", "2026-06-01", client=FakeClient([make_item(tmp_path)])
    ).iloc[0]
    url = "https://acct.blob.core.windows.net/c/x/iw-vv.rtc.tiff?st=2026&se=2027&sig=LOGSECRET%2F1"

    def noisy(paths, *args, **kwargs):
        logging.getLogger("rasterio._env").error("CPLE_HttpResponse: GET %s failed", url)
        logging.getLogger("rasterio").warning("retry %s", url)
        raise OSError("failed")

    monkeypatch.setattr(s1._cog, "read_window", noisy)
    with caplog.at_level(logging.DEBUG), pytest.raises(RuntimeError):
        s1.read(box(), scene, sign=False)
    assert "LOGSECRET" not in caplog.text and "sig=" not in caplog.text
    assert "iw-vv.rtc.tiff" in caplog.text
    assert not any(isinstance(f, s1._ScrubFilter) for f in logging.getLogger("rasterio").filters)


def test_scrub_handles_blob_urls_and_encoded_tokens():
    token = "st=2026-12-27T10:00:00Z&se=2026-12-28&sig=ABC/def+ghi="
    s1._TOKENS[(s1.ACCOUNT, s1.CONTAINER)] = (token, 9e12)
    encoded = urllib.parse.quote(token, safe="")
    for text in (
        f"x https://a.blob.core.windows.net/c/f.tiff?{token} y",
        f"open failed: {encoded}",
        f"https://a.blob.core.windows.net/c/f.tiff?{encoded}",
        "fields sig%3DABC%2Fdef and st=2026",
    ):
        out = s1.scrub(text)
        assert "ABC" not in out and "2026-12-27" not in out and "st=2026" not in out
    assert s1.scrub("https://a.blob.core.windows.net/c/f.tiff?st=1&sig=2") == (
        "https://a.blob.core.windows.net/c/f.tiff"
    )


def test_cache_is_capped_and_evicts_the_oldest(tmp_path):
    client = FakeClient([make_item(tmp_path)])
    ends = [f"{d:%Y-%m-%d}" for d in pd.date_range("2025-02-01", periods=s1.CACHE_MAX + 1)]
    for end in ends:
        s1.search(box(), "2025-01-01", end, client=client)
    assert len(s1._SEARCHES) == s1.CACHE_MAX
    assert (tuple(box()), "2025-01-01", "2025-02-01", 200) not in s1._SEARCHES


def test_near_now_queries_are_not_stored(tmp_path):
    end = pd.Timestamp.now(tz="UTC").strftime("%Y-%m-%d")
    s1.search(box(), "2026-12-01", end, client=FakeClient([make_item(tmp_path)]))
    assert not s1._SEARCHES
