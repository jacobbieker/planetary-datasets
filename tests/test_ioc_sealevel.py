"""Offline tests for the IOC SLSMF provider: the web service is replaced by a fake.

The answers mirror the version 1 service's JSON as sampled on 2026-12-04 (stationlist,
sensorlist and data queries); field names and value formats are as served.
"""

from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import ioc_sealevel
from planetary_datasets.providers.observations.ioc_sealevel import (
    EMPTY_SOURCE,
    IOCSeaLevelProvider,
    ServiceError,
    StationRoster,
    code_of,
    data_url,
    open_ioc_sealevel,
    parse_data,
    parse_sensorlist,
    parse_stationlist,
    settled,
)

#: A real answer for acaj, 2015-01-01T00:00 to 00:05 (inclusive), as served.
REAL_SAMPLE = (
    '[{"slevel":0.059999999999999998,"stime":"2015-01-01 00:01:00","sensor":"atm"},'
    '{"slevel":2.7949999999999999,"stime":"2015-01-01 00:01:00","sensor":"bat"},'
    '{"slevel":6.0510000000000002,"stime":"2015-01-01 00:01:00","sensor":"prs"},'
    '{"slevel":6.0679999999999996,"stime":"2015-01-01 00:02:00","sensor":"prs"},'
    '{"slevel":6.0579999999999998,"stime":"2015-01-01 00:03:00","sensor":"prs"},'
    '{"slevel":6.0529999999999999,"stime":"2015-01-01 00:04:00","sensor":"prs"},'
    '{"slevel":6.0460000000000003,"stime":"2015-01-01 00:05:00","sensor":"prs"},'
    '{"slevel":0.0126,"stime":"2015-01-01 00:01:00","sensor":"ra2"},'
    '{"slevel":2.444,"stime":"2015-01-01 00:01:00","sensor":"rad"},'
    '{"slevel":2.4350000000000001,"stime":"2015-01-01 00:02:00","sensor":"rad"},'
    '{"slevel":2.431,"stime":"2015-01-01 00:03:00","sensor":"rad"},'
    '{"slevel":2.4249999999999998,"stime":"2015-01-01 00:04:00","sensor":"rad"},'
    '{"slevel":2.4249999999999998,"stime":"2015-01-01 00:05:00","sensor":"rad"},'
    '{"slevel":0.059999999999999998,"stime":"2015-01-01 00:01:00","sensor":"sw1"}]'
)


def station(code, name, country, lat, lon, gloss=None, sensor="rad", **extra):
    """A stationlist row with the fields the service sends (most of them null here)."""
    row = {
        "Code": code, "Location": name, "country": country, "type": "SL", "DCP_ID": None,
        "WMO": "SZXX01", "XMtInt": 5, "Lat": lat, "Lon": lon, "Har": None, "GlossID": gloss,
        "UTCOffset": 0, "status": 1, "code": code, "sensorid": 1, "sensor": sensor,
        "rate": 1, "samples": 1, "units": "M", "lasttime": "2026-12-04 20:29:00.000",
        "connect": "SZXX01", "lat": round(lat, 3), "lon": round(lon, 3),
        "countryname": extra.get("countryname", "Somewhere"),
    }  # fmt: skip
    return row


STATIONLIST = [
    station("acaj", "Acajutla_SV", "SVD", 13.573792, -89.838128, "182", countryname="El Salvador"),
    # The list repeats a station once per joined performance row.
    station("acaj", "Acajutla_SV", "SVD", 13.573792, -89.838128, "182", countryname="El Salvador"),
    station("abas", "Abashiri", "JAP", 44.02, 144.29, "327", countryname="Japan"),
    station("gone", "Retired", "XXX", 0.0, 0.0),
]


def sensor(code, kind, sid, last="2026-12-04 20:29:00", units="M", rate=1):
    return {
        "code": code, "location": "x", "sensorid": sid, "sensortype": kind, "lastvalue": 1.0,
        "lastupdate": last, "lasttime": last, "rate": rate, "samples": 5, "units": units,
    }  # fmt: skip


SENSORLIST = [
    sensor("acaj", "rad", 1196),
    sensor("acaj", "prs", 202, last="2024-06-06 19:54:00"),
    sensor("acaj", "bat", 1504, units="V", rate=5),
    sensor("abas", "rad", 1406, units="F"),
    sensor("gone", "flt", 9, last="2010-01-01 00:00:00"),
]


def minutes(day: str, sensor_type: str, n: int, base: float, step: int = 1) -> list[dict]:
    start = pd.Timestamp(day)
    return [
        {
            "slevel": base + i / 1000,
            "stime": f"{start + pd.Timedelta(i * step, 'min'):%Y-%m-%d %H:%M:%S}",
            "sensor": sensor_type,
        }
        for i in range(n)
    ]


def roster() -> StationRoster:
    return StationRoster(
        parse_stationlist(json.dumps(STATIONLIST).encode()),
        parse_sensorlist(json.dumps(SENSORLIST).encode()),
    )


@pytest.fixture
def service(monkeypatch):
    """Answers data queries from a table keyed by (code, day); [] otherwise."""
    answers: dict[tuple[str, str], str] = {}
    calls: list[str] = []

    def fake_read(url, **kwargs):
        calls.append(url)
        assert kwargs["storage_options"]["headers"]["User-Agent"].startswith("planetary")
        day = url.split("timestart=")[1][:10]
        return answers.get((code_of(url), day), "[]").encode()

    monkeypatch.setattr(ioc_sealevel, "read_bytes", fake_read)
    return answers, calls


def test_a_real_answer_is_parsed():
    frame = parse_data(REAL_SAMPLE.encode(), pd.Timestamp("2015-01-01"))
    assert len(frame) == 14
    assert sorted(set(frame["sensor"])) == ["atm", "bat", "prs", "ra2", "rad", "sw1"]
    rad = frame[frame["sensor"] == "rad"]
    assert rad["value"].tolist()[0] == 2.444
    assert rad["time"].tolist()[0] == pd.Timestamp("2015-01-01T00:01")


def test_the_next_midnight_is_dropped():
    rows = minutes("2026-12-01", "rad", 3, 1.0) + [
        {"slevel": 9.0, "stime": "2026-12-02 00:00:00", "sensor": "rad"}
    ]
    frame = parse_data(json.dumps(rows).encode(), pd.Timestamp("2026-12-01"))
    assert frame["value"].tolist() == [1.0, 1.001, 1.002]


def test_errors_are_raised_except_an_invalid_date():
    invalid = b'[{"error":"Invalid date provided"}]'
    assert parse_data(invalid, pd.Timestamp("2000-01-01")).empty
    with pytest.raises(ServiceError, match="station unknown"):
        parse_data(b'[{"error":"station unknown"}]', pd.Timestamp("2026-12-01"))
    assert parse_data(b"[]", pd.Timestamp("2026-12-01")).empty


def test_the_station_list_is_one_row_per_station():
    stations = parse_stationlist(json.dumps(STATIONLIST).encode())
    assert stations["station_code"].tolist() == ["acaj", "abas", "gone"]
    acaj = stations.iloc[0]
    assert (acaj["latitude"], acaj["longitude"]) == (13.573792, -89.838128)
    assert acaj["country_name"] == "El Salvador"
    assert acaj["gloss_id"] == "182"


def test_a_gloss_id_with_html_keeps_the_number():
    row = station("acaj", "A", "SVD", 1.0, 2.0, '182 &nbsp;&nbsp;<a href="x">[goto handbook]</a>')
    assert parse_stationlist(json.dumps([row]).encode())["gloss_id"].tolist() == ["182"]


def test_stations_last_heard_before_the_day_are_skipped():
    codes = roster().codes_for(pd.Timestamp("2026-12-01"))
    assert codes == ["abas", "acaj"]
    assert roster().codes_for(pd.Timestamp("2009-06-01")) == ["abas", "acaj", "gone"]


def test_a_day_settles_two_days_on():
    assert settled(pd.Timestamp("2026-12-01"), now=pd.Timestamp("2026-12-03"))
    assert not settled(pd.Timestamp("2026-12-01"), now=pd.Timestamp("2026-12-02T23:59"))


def test_the_query_spans_both_midnights():
    url = data_url("acaj", pd.Timestamp("2026-12-01"))
    assert url.endswith(
        "query=data&code=acaj&timestart=2026-12-01T00:00&timestop=2026-12-02T00:00&format=json"
    )
    assert code_of(url) == "acaj"


def test_an_unsettled_day_is_not_fetched():
    provider = IOCSeaLevelProvider(roster=roster())
    assert provider.fetch(pd.Timestamp.now().normalize()) == []


def test_days_are_written_with_stations_sensors_and_index(local_config, service):
    answers, calls = service
    answers[("acaj", "2026-11-01")] = json.dumps(
        minutes("2026-11-01", "rad", 4, 2.0) + minutes("2026-11-01", "bat", 2, 12.5, step=5)
    )
    answers[("abas", "2026-11-01")] = json.dumps(minutes("2026-11-01", "rad", 3, 1.8))
    # The next day acaj reports a sensor type the sensor list does not have.
    answers[("acaj", "2026-11-02")] = json.dumps(
        minutes("2026-11-02", "rad", 2, 2.1) + minutes("2026-11-02", "enc", 2, 3.0)
    )
    provider = IOCSeaLevelProvider(roster=roster())
    assert provider.run_partition(pd.Timestamp("2026-11-01"))
    assert provider.run_partition(pd.Timestamp("2026-11-02"))
    n = len(calls)
    assert not provider.run_partition(pd.Timestamp("2026-11-02"))
    assert len(calls) == n
    # A day with no values anywhere is ledgered without rows.
    assert not provider.run_partition(pd.Timestamp("2026-11-03"))

    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2026-11-01", "2026-11-02", "2026-11-03"}
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store.sizes == {"observation": 13, "station": 2, "sensor": 4, "day": 2}
    assert store["station_code"].values.tolist() == ["abas", "acaj"]
    assert store["station_sensors"].values.tolist() == ["rad", "rad,prs,bat"]
    assert store["sensor_type"].values.tolist() == ["rad", "bat", "rad", "enc"]
    assert store["sensor_station_index"].values.tolist() == [0, 1, 1, 1]
    assert store["sensor_id"].values.tolist() == [1406, 1504, 1196, -1]
    assert store["sensor_units"].values.tolist() == ["F", "V", "M", ""]
    assert store["day_start"].values.tolist() == [0, 9]
    assert store["day_count"].values.tolist() == [9, 4]
    # Day one: abas rad, then acaj bat, then acaj rad.
    assert store["sensor_index"].values[:9].tolist() == [0, 0, 0, 1, 1, 2, 2, 2, 2]
    assert store["value"].values[:3].tolist() == [1.8, 1.801, 1.802]
    assert store.attrs["terms_flags"] == "non-commercial, registration-requested"


def test_a_failing_station_is_skipped_but_most_failing_fails_the_day(local_config, monkeypatch):
    def fake_read(url, **kwargs):
        if code_of(url) == "abas":
            return b'[{"error":"database busy"}]'
        return json.dumps(minutes("2026-11-01", "rad", 2, 1.0)).encode()

    monkeypatch.setattr(ioc_sealevel, "read_bytes", fake_read)
    provider = IOCSeaLevelProvider(roster=roster())
    table = provider.process(provider.fetch(pd.Timestamp("2026-11-01")), pd.Timestamp("2026-11-01"))
    assert table["st_station_code"].values.tolist() == ["acaj"]

    monkeypatch.setattr(ioc_sealevel, "read_bytes", lambda url, **kw: b'[{"error":"down"}]')
    with pytest.raises(RuntimeError, match="2 of 2"):
        provider.process(provider.fetch(pd.Timestamp("2026-11-01")), pd.Timestamp("2026-11-01"))


def test_no_station_to_ask_is_an_empty_day():
    empty = StationRoster(parse_stationlist(b"[]"), parse_sensorlist(b"[]"))
    assert IOCSeaLevelProvider(roster=empty).fetch(pd.Timestamp("2020-01-01")) == [EMPTY_SOURCE]


def test_open_reads_a_window_with_attributes(local_config, service):
    answers, _ = service
    answers[("acaj", "2026-11-01")] = json.dumps(minutes("2026-11-01", "rad", 3, 2.0))
    answers[("abas", "2026-11-01")] = json.dumps(minutes("2026-11-01", "rad", 3, 1.8))
    answers[("acaj", "2026-11-02")] = json.dumps(minutes("2026-11-02", "bat", 2, 12.0))
    provider = IOCSeaLevelProvider(roster=roster())
    provider.run_partition(pd.Timestamp("2026-11-01"))
    provider.run_partition(pd.Timestamp("2026-11-02"))
    repo = provider.get_icechunk_repo()

    out = open_ioc_sealevel("2026-11-01T00:01", "2026-11-02", repo=repo)
    assert out.sizes["observation"] == 4
    assert set(out["station_code"].values.tolist()) == {"abas", "acaj"}
    assert out["sensor_type"].values.tolist() == ["rad"] * 4

    japan = open_ioc_sealevel("2026-11-01", "2026-11-03", bbox=(140, 40, 150, 50), repo=repo)
    assert set(japan["station_code"].values.tolist()) == {"abas"}
    bat = open_ioc_sealevel("2026-11-01", "2026-11-03", sensor_types="bat", repo=repo)
    assert bat["value"].values.tolist() == [12.0, 12.001]
    assert bat["sensor_units"].values.tolist() == ["V", "V"]
    acaj = open_ioc_sealevel("2026-11-01", "2026-11-03", station_codes=["acaj"], repo=repo)
    assert acaj.sizes["observation"] == 5
    assert np.isclose(acaj["latitude"].values, 13.573792).all()


def test_the_asset_is_manual():
    from dags.assets import ioc_sealevel as asset_module
    from dags.factory import SCHEDULE_TAG

    asset = asset_module.ioc_sealevel
    assert asset.tags_by_key[asset.key][SCHEDULE_TAG] == "manual"
