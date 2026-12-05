"""Offline tests for the CO-OPS store: the data and metadata APIs are replaced by fakes."""

from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import coops
from planetary_datasets.providers.observations.coops import (
    COOPSProvider,
    data_url,
    merge_met,
    met_rows,
    open_coops,
    parse_response,
    read_datums,
    read_stations,
    settled,
    water_level_rows,
)

NO_DATA = b'{"error": {"message":"No data was found. This product may not be offered."}}'


def stations_json(*stations):
    return json.dumps(
        {
            "count": len(stations),
            "stations": [
                {
                    "id": sid,
                    "name": name,
                    "lat": lat,
                    "lng": lon,
                    "state": "CA",
                    "affiliations": "NWLON",
                    "greatlakes": False,
                    "tidal": True,
                    "timezonecorr": -8,
                    "details": {"established": established},
                }
                for sid, name, lat, lon, established in stations
            ],
        }
    ).encode()


WL_STATIONS = stations_json(
    ("9414290", "San Francisco", 37.8063, -122.4659, "1854-06-29 00:00:02"),
    ("8518750", "The Battery", 40.7006, -74.0142, "1920-05-24 00:00:00"),
)
MET_STATIONS = stations_json(("9414290", "San Francisco", 37.8063, -122.4659, ""))
DATUMS = json.dumps(
    {
        "epoch": "1983-2001",
        "datums": [
            {"name": "STND", "value": 0.0},
            {"name": "MSL", "value": 1.748},
            {"name": "NAVD88", "value": 1.827},
        ],
    }  # fmt: skip
).encode()


def data(records, **meta):
    return json.dumps({"metadata": meta, "data": records}).encode()


def wl(t, v, q="v", f="0,0,0,0"):
    return {"t": t, "v": v, "s": "0.015", "f": f, "q": q}


@pytest.fixture
def api(monkeypatch):
    """San Francisco has everything in January 2024; the Battery only water levels."""
    responses = {
        ("9414290", "water_level"): data(
            [
                wl("2024-01-01 00:00", "3.149"),
                wl("2024-01-01 00:06", "3.150", "p", "1,0,0,0"),
                wl("2024-01-01 00:12", ""),
            ]
        ),  # fmt: skip
        ("8518750", "water_level"): data([wl("2024-01-01 00:00", "1.591")]),
        ("9414290", "hourly_height"): data(
            [{"t": "2024-01-01 00:00", "v": "3.149", "s": "0.0", "f": "1,0"}]
        ),  # fmt: skip
        ("9414290", "air_temperature"): data(
            [{"t": "2024-01-01 00:00", "v": "12.5", "f": "0,0,1"}]
        ),  # fmt: skip
        ("9414290", "wind"): data(
            [
                {
                    "t": "2024-01-01 00:00",
                    "s": "7.5",
                    "d": "237.0",
                    "dr": "WSW",
                    "g": "10.3",
                    "f": "1,0",
                },  # fmt: skip
                {
                    "t": "2024-01-01 00:06",
                    "s": "6.8",
                    "d": "234.0",
                    "dr": "SW",
                    "g": "11.0",
                    "f": "0,0",
                },  # fmt: skip
            ]
        ),
    }
    seen = []

    def fake(url, **kwargs):
        seen.append(url)
        if "stations.json?type=waterlevels" in url:
            return WL_STATIONS
        if "stations.json?type=met" in url:
            return MET_STATIONS
        if "datums.json" in url:
            return DATUMS if "9414290" in url else None
        station = url.split("station=")[1].split("&")[0]
        product = url.split("product=")[1].split("&")[0]
        if "begin_date=202401" not in url:
            return NO_DATA
        return responses.get((station, product), NO_DATA)

    monkeypatch.setattr(coops, "read_bytes", fake)
    monkeypatch.setattr(COOPSProvider, "request_interval", 0.0)
    monkeypatch.setattr(COOPSProvider, "refused_backoff", 0.0)
    return seen


def test_a_month_is_one_request_in_gmt_metres_above_station_datum():
    url = data_url("9414290", "water_level", pd.Timestamp("2024-02-01"),
                   pd.Timestamp("2024-03-01"))  # fmt: skip
    assert "begin_date=20240201%2000:00&end_date=20240229%2023:59" in url
    assert "datum=STND" in url and "time_zone=gmt" in url and "units=metric" in url
    assert "datum" not in data_url("1", "wind", pd.Timestamp("2024-02-01"),
                                   pd.Timestamp("2024-03-01"))  # fmt: skip


def test_no_data_is_empty_and_other_errors_raise():
    assert parse_response(NO_DATA) == []
    with pytest.raises(coops.COOPSRefused):
        parse_response(None)
    with pytest.raises(RuntimeError, match="Range Limit"):
        parse_response(b'{"error": {"message": "Range Limit Exceeded"}}')


def test_water_levels_keep_flags_and_drop_missing_values():
    rows = water_level_rows(parse_response(data([wl("2024-01-01 00:00", "3.149"),
                                                 wl("2024-01-01 00:06", "3.15", "p", "1,0,1,0"),
                                                 wl("2024-01-01 00:12", "")])),  # fmt: skip
                            "9414290", hourly=False)  # fmt: skip
    assert rows["water_level"].tolist() == [3.149, 3.15]
    assert rows["verified"].tolist() == [1, 0]
    assert rows["flag_o_or_i"].tolist() == [0, 1]
    assert rows["flag_rate_of_change"].tolist() == [0, 1]


def test_met_products_merge_into_rows_with_packed_flags():
    temp = met_rows([{"t": "2024-01-01 00:00", "v": "12.5", "f": "0,1,1"}], "1",
                    "air_temperature")  # fmt: skip
    wind = met_rows([{"t": "2024-01-01 00:06", "s": "1", "d": "2", "g": "3", "f": "1,1"}], "1",
                    "wind")  # fmt: skip
    merged = merge_met([temp, wind])
    assert len(merged) == 2
    assert merged["air_temperature_flags"].tolist() == [6, 0]  # N | R
    assert merged["wind_flags"].tolist() == [0, 5]  # X | R
    assert np.isnan(merged["wind_speed"].iloc[0])


def test_stations_and_datums_are_read():
    stations = read_stations(WL_STATIONS)
    assert stations["station_id"].tolist() == ["9414290", "8518750"]
    assert stations["established"].tolist()[1] == pd.Timestamp("1920-05-24")
    datums = read_datums(DATUMS)
    assert datums["datum_msl"] == 1.748
    assert np.isnan(datums["datum_mllw"])
    assert datums["datum_epoch"] == "1983-2001"


def test_a_month_settles_two_whole_months_on():
    assert settled(pd.Timestamp("2024-01-01"), now=pd.Timestamp("2024-04-01"))
    assert not settled(pd.Timestamp("2024-01-01"), now=pd.Timestamp("2024-03-31T23:59"))


def test_stations_are_asked_for_from_their_established_month(local_config, api):
    requests = COOPSProvider().fetch(pd.Timestamp("1900-01-01"))
    # Only San Francisco existed, and only hourly heights reach back that far.
    assert {r.split("|")[:3] == ["hourly_height", "hourly_height", "9414290"] for r in
            requests} == {True}  # fmt: skip


def test_a_month_is_written_to_every_group(local_config, api):
    provider = COOPSProvider()
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    assert not provider.run_partition(pd.Timestamp("2024-01-01"))
    repo = provider.get_icechunk_repo()
    for group in coops.GROUPS:
        assert multidim.ledger(repo, group) == {"2024-01"}
    session = repo.readonly_session("main")
    wl_store = xr.open_zarr(session.store, group="water_level", consolidated=False)
    assert wl_store.sizes == {"observation": 3, "station": 2, "day": 1}
    # Ordered by time, then station id.
    assert wl_store["station_id"].values.tolist() == ["8518750", "9414290"]
    assert wl_store["water_level"].values.tolist() == [1.591, 3.149, 3.15]
    assert wl_store["verified"].values.tolist() == [1, 1, 0]
    assert wl_store["datum_msl"].values[1] == 1.748
    assert np.isnan(wl_store["datum_msl"].values[0])
    assert wl_store.attrs["license"].startswith("Public domain")
    met = xr.open_zarr(session.store, group="met", consolidated=False)
    assert met.sizes["observation"] == 2
    assert met["air_temperature"].values[0] == 12.5
    assert met["air_temperature_flags"].values.tolist() == [4, 0]
    assert met["wind_gust"].values.tolist() == [10.3, 11.0]
    hourly = xr.open_zarr(session.store, group="hourly_height", consolidated=False)
    assert hourly["flag_inferred"].values.tolist() == [1]


def test_an_empty_month_is_recorded_once_groups_exist(local_config, api):
    provider = COOPSProvider()
    provider.run_partition(pd.Timestamp("2024-01-01"))
    assert not provider.run_partition(pd.Timestamp("2024-02-01"))
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo, "met") == {"2024-01", "2024-02"}
    # Before 1995 only hourly heights are due.
    assert not provider.run_partition(pd.Timestamp("1990-01-01"))
    assert provider.missing_timesteps([pd.Timestamp("1990-01-01")]) == []


def test_open_coops_selects_time_and_box(local_config, api):
    provider = COOPSProvider()
    provider.run_partition(pd.Timestamp("2024-01-01"))
    repo = provider.get_icechunk_repo()
    got = open_coops("2024-01-01T00:03", "2024-01-02", repo=repo)
    assert got["water_level"].values.tolist() == [3.15]
    east = open_coops("2024-01-01", "2024-01-02", bbox=(-80, 30, -70, 45), repo=repo)
    assert east["station_name"].values.tolist() == ["The Battery"]
    met = open_coops("2024-01-01", "2024-01-02", group="met", repo=repo)
    assert met["wind_speed"].values.tolist()[1] == 6.8


def test_a_refused_month_fails_and_is_not_recorded(local_config, api, monkeypatch):
    """On pbox the API refused (403) every request for hours; each read as "no data"."""
    provider = COOPSProvider()
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    fake = coops.read_bytes

    def refusing(url, **kwargs):
        return None if "datagetter" in url else fake(url, **kwargs)

    monkeypatch.setattr(coops, "read_bytes", refusing)
    with pytest.raises(coops.COOPSRefused):
        provider.run_partition(pd.Timestamp("2024-02-01"))
    repo = provider.get_icechunk_repo()
    for group in coops.GROUPS:
        assert multidim.ledger(repo, group) == {"2024-01"}
    assert provider.missing_timesteps([pd.Timestamp("2024-02-01")])


def test_a_refused_request_is_retried(local_config, api, monkeypatch):
    fake = coops.read_bytes
    refused = set()

    def refusing_once(url, **kwargs):
        if "datagetter" in url and url not in refused:
            refused.add(url)
            return None
        return fake(url, **kwargs)

    monkeypatch.setattr(coops, "read_bytes", refusing_once)
    provider = COOPSProvider()
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo, "water_level") == {"2024-01"}
