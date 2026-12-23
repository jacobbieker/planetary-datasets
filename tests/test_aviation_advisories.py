"""Offline tests for the aviation advisory stores (AWC Data API and IEM AFOS text)."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.observations import aviation_advisories as av

HOUR = pd.Timestamp("2026-12-01 12:00")
SEC = int(HOUR.timestamp()) + 600  # 12:10 UTC

GAIRMET = {
    "tag": "4C", "forecastHour": 3, "validTime": "2026-12-01T15:00:00.000Z", "hazard": "ICE",
    "geometryType": "AREA", "frequency": None, "severity": "MOD", "due_to": "ICE", "status": "NRML",
    "top": "250", "base": "FZL", "fzltop": "130", "fzlbase": "SFC", "level": None,
    "receiptTime": SEC, "issueTime": SEC - 60, "expireTime": SEC + 3 * 3600, "product": "ZULU",
    "coords": [{"lat": "40.0", "lon": "-100.0"}, {"lat": "41.0", "lon": "-99.0"},
               {"lat": "40.0", "lon": "-98.0"}],
}  # fmt: skip
FZLVL = {**GAIRMET, "tag": "1C", "hazard": "FZLVL", "geometryType": "LINE", "level": "080",
         "top": None, "base": None, "fzltop": None, "fzlbase": None}  # fmt: skip
SIGMET = {
    "icaoId": "WAAA", "firId": "WAAF", "firName": "WAAF UJUNG PANDANG",
    "receiptTime": "2026-12-01T12:20:32.169Z", "issueTime": "2026-12-01T12:20:00.000Z",
    "validTimeFrom": SEC, "validTimeTo": SEC + 3600, "sigmetType": "OBS", "seriesId": "17",
    "hazard": "VA", "qualifier": "ERUPTION", "base": 0, "top": 16000, "geom": "AREAS",
    "coords": [[{"lon": 1, "lat": 2}, {"lon": 2, "lat": 2}, {"lon": 2, "lat": 3}]],
    "dir": "N", "spd": "5", "chng": "NC", "rawSigmet": "WVID21 WAAA 011220\nWAAF SIGMET 17",
}  # fmt: skip
AIRSIGMET = {
    "icaoId": "KKCI", "alphaChar": "I", "seriesId": "WHISKEY 24",
    "receiptTime": "2026-12-01T12:57:46.655Z", "creationTime": "2026-12-01T12:57:00.000Z",
    "validTimeFrom": SEC, "validTimeTo": SEC + 3600, "airSigmetType": "SIGMET", "hazard": "TURB",
    "altitudeHi1": None, "altitudeHi2": 15000, "altitudeLow1": None, "altitudeLow2": None,
    "movementDir": 180, "movementSpd": 0, "rawAirSigmet": "WSUS05 KKCI 011257", "severity": 5,
    "coords": [{"lon": -107.7, "lat": 46.3}, {"lon": -104.2, "lat": 43.5},
               {"lon": -111.7, "lat": 40.3}, {"lon": -107.7, "lat": 46.3}],
}  # fmt: skip


@pytest.fixture
def awc(monkeypatch):
    """Serve fixed items for the API calls, as a stand-in for the AWC Data API."""
    monkeypatch.setattr(av, "AWC_SETTLE", pd.Timedelta(0))
    monkeypatch.setattr(av, "AWC_HISTORY", pd.Timedelta(days=20000))
    calls = []

    def fake(endpoint, date, **params):
        calls.append((endpoint, pd.Timestamp(date), params))
        items = {"gairmet": [GAIRMET, FZLVL], "sigmet": [SIGMET], "airsigmet": [AIRSIGMET]}
        return [dict(i) for i in items[endpoint]]

    monkeypatch.setattr(av, "awc_json", fake)
    return calls


def stored(provider) -> xr.Dataset:
    repo = provider.get_icechunk_repo()
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False).load()


def test_wkt_shapes():
    pts = [{"lat": 1, "lon": 2}, {"lat": 3, "lon": 4}, {"lat": 5, "lon": 6}]
    assert av.wkt("AREA", pts) == "POLYGON((2 1, 4 3, 6 5, 2 1))"
    assert av.wkt("LINE", pts) == "LINESTRING(2 1, 4 3, 6 5)"
    assert av.wkt("AREA", pts[:1]) == "POINT(2 1)"
    assert av.wkt("AREAS", [pts, pts]).startswith("MULTIPOLYGON(((2 1")
    assert av.wkt("AREA", None) == ""
    assert av.bbox(pts) == (1, 5, 2, 6)


def test_levels_become_metres_and_keep_codes():
    assert av.level_m("240") == pytest.approx(7315.2)
    assert av.level_m("SFC") == 0.0
    assert np.isnan(av.level_m("FZL")) and np.isnan(av.level_m(None))
    assert av.feet_m(16000) == pytest.approx(4876.8)


def test_gairmet_hour_lands_once(local_config, awc):
    provider = av.AWCGAirmetProvider(config=local_config)
    assert provider.run_partition(HOUR)
    ds = stored(provider)
    assert ds.sizes["time"] == 2  # two dates queried, duplicates dropped
    assert {c[2]["fore"] for c in awc} == {"all"} and len(awc) == 2
    ice = ds.isel(time=np.flatnonzero(ds["hazard"].values == "ICE"))
    assert ice["top_m"].item() == pytest.approx(25000 * 0.3048)
    assert np.isnan(ice["base_m"].item()) and ice["base_code"].item() == "FZL"
    assert ice["fzl_base_m"].item() == 0.0 and ice["fzl_base_code"].item() == "SFC"
    assert ice["wkt"].item().startswith("POLYGON((-100 40")
    fz = ds.isel(time=np.flatnonzero(ds["hazard"].values == "FZLVL"))
    assert fz["freezing_level_m"].item() == pytest.approx(8000 * 0.3048)
    assert str(ds["time"].values[0]) == str(np.datetime64(SEC, "s").astype("datetime64[ns]"))
    # rerun is a no-op, next hour has nothing received in it
    assert not provider.run_partition(HOUR)
    assert not provider.run_partition(HOUR + pd.Timedelta(hours=1))


def test_international_sigmet(local_config, awc):
    provider = av.AWCInternationalSigmetProvider(config=local_config)
    assert provider.run_partition(HOUR)
    ds = stored(provider)
    assert ds.sizes["time"] == 1
    assert ds["top_m"].item() == pytest.approx(4876.8) and ds["base_m"].item() == 0.0
    assert ds["wkt"].item().startswith("MULTIPOLYGON")
    assert ds["raw_text"].item().startswith("WVID21")
    assert ds["valid_to"].item() > ds["valid_from"].item()


def test_us_sigmet_airmet(local_config, awc):
    provider = av.AWCUSSigmetAirmetProvider(config=local_config)
    assert provider.run_partition(HOUR)
    ds = stored(provider)
    assert ds["altitude_hi2_m"].item() == pytest.approx(4572.0)
    assert np.isnan(ds["altitude_low1_m"].item())
    assert ds["series_id"].item() == "WHISKEY 24"


def test_unfinished_hour_waits(local_config, awc, monkeypatch):
    monkeypatch.setattr(av, "AWC_SETTLE", pd.Timedelta(days=20000))
    provider = av.AWCGAirmetProvider(config=local_config)
    assert not provider.run_partition(HOUR)
    assert awc == []


def test_history_limit(local_config, awc, monkeypatch):
    monkeypatch.setattr(av, "AWC_HISTORY", pd.Timedelta(days=30))
    provider = av.AWCGAirmetProvider(config=local_config)
    with pytest.raises(ValueError, match="30 days"):
        provider.fetch(pd.Timestamp("2020-01-01"), temp_dir=local_config.data_dir)


TEXT = (
    "\x01\r\r\n000 \r\r\nWAUS41 KKCI 022045\r\r\nWA4Z  \r\r\nSLCZ WA 022045\r\r\n"
    "AIRMET ZULU UPDT 2 FOR ICE AND FRZLVL VALID UNTIL 030300\r\r\n"
    "FRZLVL...RANGING FROM SFC-080 ACRS AREA\r\r\n\x03"
    "\x01\r\r\n000 \r\r\nWSUS31 KKCI 292355\r\r\nSIGE  \r\r\nMKCE WS 292355\r\r\nCONVECTIVE SIGMET 1E\r\r\n\x03"
    "\x01\r\r\nnot a product\r\r\n\x03"
)


def test_split_and_parse_products():
    bodies = av.split_products(TEXT)
    assert len(bodies) == 3
    start, end = pd.Timestamp("2024-03-01"), pd.Timestamp("2024-04-01")
    first = av.parse_product(bodies[0], start, end)
    assert first["pil"] == "WA4Z" and first["time"] == np.datetime64("2024-03-02T20:45")
    assert first["wmo_header"] == "WAUS41 KKCI 022045"
    # product entered just after midnight, header from the end of the previous month
    second = av.parse_product(bodies[1], start, end)
    assert second["time"] == np.datetime64("2024-02-29T23:55")
    assert av.parse_product(bodies[2], start, end) is None


def test_iem_text_month(local_config, monkeypatch):
    seen = []

    def fake(url, params, pace, timeout=0, tries=0):
        seen.append(params)

        class R:
            text = TEXT

        return R()

    monkeypatch.setattr(av, "_get", fake)
    provider = av.IEMAviationTextProvider(config=local_config)
    assert provider.run_partition(pd.Timestamp("2024-03-01"))
    ds = stored(provider)
    assert ds.sizes["time"] == 2
    assert "WS1A" not in seen[0]["pil"] and "WA4Z" in seen[0]["pil"]  # text-only after 2005
    assert set(ds["pil"].values) == {"WA4Z", "SIGE"}
    assert "FRZLVL" in ds["text"].values[ds["pil"].values == "WA4Z"][0]
    assert not provider.run_partition(pd.Timestamp("2024-03-01"))


def test_iem_splits_when_capped(monkeypatch):
    monkeypatch.setattr(av, "IEM_LIMIT", 2)
    calls = []

    def fake(url, params, pace, timeout=0, tries=0):
        calls.append((params["sdate"], params["edate"]))

        class R:
            text = TEXT if len(calls) == 1 else "\x01\r\r\nWAUS41 KKCI 022045\r\r\n\x03"

        return R()

    monkeypatch.setattr(av, "_get", fake)
    out = av.IEMAviationTextProvider().request(
        pd.Timestamp("2024-03-01"), pd.Timestamp("2024-04-01")
    )
    assert len(calls) == 3 and len(out) == 2
