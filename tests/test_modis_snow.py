from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import rasterio
from helpers import read_store
from rasterio.transform import Affine

from planetary_datasets.providers import modis_snow as mod
from planetary_datasets.providers.modis_snow import CellAccumulator, ModisSnowProvider

PIXEL = 463.3127165279165
EQUATOR_TRANSFORM = Affine(PIXEL, 0, 0.0, 0, -PIXEL, 0.0)


def _tile(path, values, transform=EQUATOR_TRANSFORM):
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=values.shape[0],
        width=values.shape[1],
        count=1,
        dtype="uint8",
        transform=transform,
    ) as dst:
        dst.write(values, 1)


@pytest.fixture(autouse=True)
def _few_tiles(monkeypatch):
    monkeypatch.setattr(mod, "MIN_TILES", 1)


def test_cell_reduction_counts_classes():
    values = np.full((24, 24), 239, np.uint8)
    values[:12, :12] = [[0, 50, 100, 250] * 3] * 12
    acc = CellAccumulator()
    acc.add_tile(values, EQUATOR_TRANSFORM)
    out = acc.finalize()
    assert out["land_pixel_count"].sum() == 144
    assert acc.clear.sum() == 108
    assert acc.snow.sum() == 72
    assert acc.cloud.sum() == 36
    cell = np.unravel_index(np.argmax(out["land_pixel_count"]), out["land_pixel_count"].shape)
    assert out["land_pixel_count"][cell] > 0
    assert out["snow_cover_fraction"][cell] == round(100 * 2 / 3)
    assert out["mean_ndsi"][cell] == 50
    assert out["clear_fraction"][cell] == 75
    assert out["cloud_fraction"][cell] == 25
    assert (out["snow_cover_fraction"][out["land_pixel_count"] == 0] == 255).all()


def test_ocean_and_fill_are_not_land():
    acc = CellAccumulator()
    acc.add_tile(np.full((8, 8), 239, np.uint8), EQUATOR_TRANSFORM)
    acc.add_tile(np.full((8, 8), 255, np.uint8), EQUATOR_TRANSFORM)
    assert not acc.touched and acc.land.sum() == 0


def test_cell_geometry_north_of_equator():
    transform = Affine(PIXEL, 0, 0.0, 0, -PIXEL, 1111950.52)
    acc = CellAccumulator()
    acc.add_tile(np.full((4, 4), 100, np.uint8), transform)
    rows, cols = np.nonzero(acc.land)
    lat = -90 + (rows + 0.5) * mod.CELL_DEGREES
    lon = -180 + (cols + 0.5) * mod.CELL_DEGREES
    assert lat.min() > 9.9 and lat.max() < 10.01
    assert lon.min() > 0 and lon.max() < 0.1


def test_run_partition_roundtrip(local_config, tmp_path, monkeypatch):
    src = tmp_path / "src"
    src.mkdir()
    day = pd.Timestamp("2026-12-02")
    values = np.full((24, 24), 100, np.uint8)
    values[:, 12:] = 250
    _tile(src / "terra.tif", values)
    monkeypatch.setattr(mod, "list_tiles", lambda d: [("terra", 18, 4, "terra.tif")])

    def fake_download(url, dest, tokens):
        dest.write_bytes((src / url).read_bytes())
        return dest

    monkeypatch.setattr(mod, "_download", fake_download)
    provider = ModisSnowProvider()
    assert provider.run_partition(day)
    assert not provider.run_partition(day)
    ds = read_store(provider)
    assert ds.snow_cover_fraction.dims == ("time", "platform", "latitude", "longitude")
    assert list(ds.platform.values) == ["terra", "aqua"]
    assert int(ds.land_pixel_count.sel(platform="terra").sum()) == 24 * 24
    assert int(ds.land_pixel_count.sel(platform="aqua").sum()) == 0
    assert "NASA" in ds.attrs["license"]
    assert ds.snow_cover_fraction.sel(platform="aqua").isnull().all()
    assert ds.snow_cover_fraction.attrs["valid_range"] == [0, 100]
    assert ds.land_pixel_count.attrs["units"] == "1"
    assert ds.latitude.attrs["units"] == "degrees_north"


def test_unobservable_classes_leave_the_denominator():
    values = np.full((24, 24), 239, np.uint8)
    block = np.array([[0, 100, 250, 211, 254, 200]] * 12)
    values[:12, :12] = np.tile(block, (1, 2))
    acc = CellAccumulator()
    acc.add_tile(values, EQUATOR_TRANSFORM)
    assert acc.land.sum() == 144 and acc.observable.sum() == 144 * 4 // 6
    out = acc.finalize()
    cell = np.unravel_index(np.argmax(out["land_pixel_count"]), out["land_pixel_count"].shape)
    assert out["clear_fraction"][cell] == 50 and out["cloud_fraction"][cell] == 25


def test_classes_200_to_254_are_never_snow_or_clear():
    values = np.full((24, 24), 200, np.uint8)
    for cls in (200, 201, 211, 237, 239, 250, 254, 255):
        values[:] = cls
        acc = CellAccumulator()
        acc.add_tile(values, EQUATOR_TRANSFORM)
        assert acc.snow.sum() == 0 and acc.clear.sum() == 0 and acc.ndsi_sum.sum() == 0


class _Resp:
    def __init__(self, status, body=b"abc"):
        self.status_code, self.body = status, body

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def iter_content(self, size):
        yield self.body


class _Tokens:
    def __init__(self):
        self.invalidated = 0

    def sign(self, url):
        return mod._Signed(f"{url}?sig=SECRET123")

    def invalidate(self, signed):
        self.invalidated += 1


URL = "https://example.blob.core.windows.net/c/tile.tif"


def _get_sequence(monkeypatch, outcomes):
    calls = []

    def fake_get(url, **kwargs):
        calls.append(url)
        outcome = outcomes[min(len(calls) - 1, len(outcomes) - 1)]
        if isinstance(outcome, Exception):
            raise outcome
        return _Resp(outcome)

    monkeypatch.setattr(mod.requests, "get", fake_get)
    monkeypatch.setattr(mod.time, "sleep", lambda s: None)
    return calls


def test_download_404_is_none(monkeypatch, tmp_path):
    _get_sequence(monkeypatch, [404])
    assert mod._download(URL, tmp_path / "t.tif", _Tokens(), backoff=0) is None


def test_download_retries_403_and_5xx_then_succeeds(monkeypatch, tmp_path):
    calls = _get_sequence(monkeypatch, [403, 503, 429, 200])
    tokens = _Tokens()
    out = mod._download(URL, tmp_path / "t.tif", tokens, backoff=0)
    assert out.read_bytes() == b"abc" and len(calls) == 4 and tokens.invalidated == 1


def test_download_connection_errors_are_retried_and_then_raised(monkeypatch, tmp_path):
    exc = mod.requests.ConnectionError("failed https://x/t.tif?sig=SECRET123")
    _get_sequence(monkeypatch, [exc])
    try:
        mod._download(URL, tmp_path / "t.tif", _Tokens(), retries=3, backoff=0)
    except mod.TileDownloadError as err:
        assert "SECRET123" not in str(err) and "SECRET123" not in repr(err)
        assert "SECRET123" not in "".join(__import__("traceback").format_exception(err))
    else:
        raise AssertionError("expected TileDownloadError")


def test_download_5xx_exhaustion_does_not_leak_token(monkeypatch, tmp_path):
    messages = []
    sink = mod.logger.add(lambda m: messages.append(str(m)), level="DEBUG")
    try:
        _get_sequence(monkeypatch, [500])
        try:
            mod._download(URL, tmp_path / "t.tif", _Tokens(), retries=2, backoff=0)
        except mod.TileDownloadError as err:
            assert "SECRET123" not in str(err)
    finally:
        mod.logger.remove(sink)
    assert messages and not any("SECRET123" in m for m in messages)


def test_signed_url_repr_hides_token():
    assert "SECRET123" not in repr(mod._Signed(f"{URL}?sig=SECRET123"))


def test_fetch_fails_the_day_when_a_tile_is_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "list_tiles", lambda d: [("aqua", 1, 1, "u1"), ("aqua", 1, 2, "u2")])
    monkeypatch.setattr(mod, "_download", lambda url, dest, tokens: dest if url == "u1" else None)
    provider = ModisSnowProvider()
    try:
        provider.fetch(pd.Timestamp("2026-12-02"), temp_dir=tmp_path)
    except RuntimeError as err:
        assert "1 of 2 tiles" in str(err)
    else:
        raise AssertionError("expected RuntimeError")


def test_sas_token_cache_refreshes_near_expiry_and_invalidates(monkeypatch):
    calls = []

    class Resp:
        def raise_for_status(self):
            pass

        def json(self):
            calls.append(1)
            expiry = pd.Timestamp.now(tz="UTC") + pd.Timedelta(minutes=5)
            return {"token": f"t{len(calls)}", "msft:expiry": expiry.isoformat()}

    monkeypatch.setattr(mod.requests, "get", lambda *a, **k: Resp())
    cache = mod.SasTokenCache()
    first = cache.sign("u")
    assert str(first) == "u?t1"
    assert str(cache.sign("u")) == "u?t2"
    stale = cache.sign("u")
    cache.invalidate(first)
    assert cache._token is not None
    cache.invalidate(stale)
    assert cache._token is None


def test_thin_listing_fails_the_day(tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "MIN_TILES", 150)
    provider = ModisSnowProvider()
    for listing in ([], [("aqua", 1, 1, "u1")]):
        monkeypatch.setattr(mod, "list_tiles", lambda d, listing=listing: listing)
        try:
            provider.fetch(pd.Timestamp("2026-12-02"), temp_dir=tmp_path)
        except RuntimeError as err:
            assert "tiles listed" in str(err)
        else:
            raise AssertionError("expected RuntimeError")


def test_sas_token_is_reused_while_it_has_time_left(monkeypatch):
    calls = []

    class Resp:
        def raise_for_status(self):
            pass

        def json(self):
            calls.append(1)
            expiry = pd.Timestamp.now(tz="UTC") + pd.Timedelta(hours=1)
            return {"token": "tok", "msft:expiry": expiry.isoformat()}

    monkeypatch.setattr(mod.requests, "get", lambda *a, **k: Resp())
    cache = mod.SasTokenCache()
    for _ in range(5):
        cache.sign("u")
    assert len(calls) == 1


def _forbid_listing(monkeypatch):
    def boom(day):
        raise AssertionError("the catalogue must not be listed")

    monkeypatch.setattr(mod, "list_tiles", boom)


def test_known_gap_days_are_skipped_without_listing(tmp_path, monkeypatch):
    _forbid_listing(monkeypatch)
    provider = ModisSnowProvider()
    for day in ("2001-06-15", "2001-06-20", "2001-07-02"):
        assert provider.fetch(pd.Timestamp(day), temp_dir=tmp_path) == []


def test_days_around_the_known_gap_are_still_checked(tmp_path, monkeypatch):
    monkeypatch.setattr(mod, "MIN_TILES", 150)
    monkeypatch.setattr(mod, "list_tiles", lambda d: [])
    provider = ModisSnowProvider()
    for day in ("2001-06-14", "2001-07-03"):
        with pytest.raises(RuntimeError, match="tiles listed"):
            provider.fetch(pd.Timestamp(day), temp_dir=tmp_path)


def test_unpublished_days_are_deferred_not_failed(tmp_path, monkeypatch):
    _forbid_listing(monkeypatch)
    monkeypatch.setattr(mod, "_today", lambda: pd.Timestamp("2026-12-27"))
    provider = ModisSnowProvider()
    for day in ("2026-12-24", "2026-12-26"):
        assert provider.fetch(pd.Timestamp(day), temp_dir=tmp_path) == []
    monkeypatch.setattr(mod, "list_tiles", lambda d: [])
    monkeypatch.setattr(mod, "MIN_TILES", 150)
    with pytest.raises(RuntimeError, match="tiles listed"):
        provider.fetch(pd.Timestamp("2026-12-23"), temp_dir=tmp_path)
