"""Offline tests for the USGS NWIS stores: the Water Services are replaced by fakes."""

from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.common.store import StoreReadError
from planetary_datasets.providers.observations import usgs_nwis as nwis
from planetary_datasets.providers.observations.usgs_nwis import (
    USGSDailyProvider,
    USGSInstantaneousProvider,
    data_url,
    open_usgs_nwis,
    parse_sites,
    parse_values,
    qualifier_bits,
)

COMMENT = "# retrieved: now\n# comment\n"


def iv_block(site, ts_q, ts_h, rows):
    head = f"agency_cd\tsite_no\tdatetime\ttz_cd\t{ts_q}_00060\t{ts_q}_00060_cd"
    fmt = "5s\t15s\t20d\t6s\t14n\t10s"
    if ts_h:
        head += f"\t{ts_h}_00065\t{ts_h}_00065_cd"
        fmt += "\t14n\t10s"
    return f"# Data for {site}\n{head}\n{fmt}\n" + "\n".join(rows) + "\n"


IV = (
    COMMENT
    + iv_block(
        "01646500",
        "69928",
        "69929",
        [
            "USGS\t01646500\t2024-01-31 19:00\tEST\t9640\tA\t3.95\tA",
            "USGS\t01646500\t2024-01-31 19:15\tEST\t9730\tP:e\t\t",
            "USGS\t01646500\t2024-01-31 19:30\tEST\tIce\t\t\t",
        ],
    )
    + iv_block(
        "09380000",
        "70001",
        None,
        [
            "USGS\t09380000\t2024-01-31 17:00\tMST\t1200\tA",
            "USGS\t09380000\t2024-01-31 17:00\tMST\t9999\tA",
        ],
    )
)
DV = (
    COMMENT
    + "agency_cd\tsite_no\tdatetime\t100_00060_00003\t100_00060_00003_cd\n"
    + "5s\t15s\t20d\t14n\t10s\n"
    + "USGS\t01646500\t2024-01-01\t8930\tA\n"
    + "USGS\t01646500\t2024-01-02\t7500\tA:e\n"
)
SITES = (
    COMMENT
    + "agency_cd\tsite_no\tstation_nm\tsite_tp_cd\tdec_lat_va\tdec_long_va\talt_va\t"
    + "drain_area_va\thuc_cd\tstate_cd\n"
    + "5s\t15s\t50s\t7s\t16s\t16s\t8s\t8s\t16s\t2s\n"
    + "USGS\t01646500\tPOTOMAC RIVER\tST\t38.95\t-77.13\t37.5\t11560\t02070008\t24\n"
    + "USGS\t09380000\tCOLORADO RIVER\tST\t36.86\t-111.59\t\t\t14070006\t04\n"
)


def test_qualifier_bits_combine_codes():
    bits = qualifier_bits(pd.Series(["A", "P:e", "", "A:R", "Ssn"]))
    assert bits.tolist() == [1, 6, 0, 9, 64]


def test_iv_values_are_utc_numeric_and_deduplicated():
    rows = parse_values(IV.encode(), daily=False)
    potomac = rows[rows.station_id == "01646500"]
    assert potomac["time"].iloc[0] == pd.Timestamp("2024-02-01 00:00")
    assert len(potomac) == 2  # the "Ice" row has no number
    assert potomac["discharge_qualifier"].tolist() == [1, 6]
    assert np.isnan(potomac["gage_height"].iloc[1])
    colorado = rows[rows.station_id == "09380000"]
    assert colorado["discharge"].tolist() == [1200.0]
    assert colorado["time"].iloc[0] == pd.Timestamp("2024-02-01 00:00")
    assert np.isnan(colorado["gage_height"].iloc[0])


def test_guam_standard_time_is_utc_plus_10():
    raw = iv_block("16848100", "1", "", ["USGS\t16848100\t2024-02-01 10:00\tGST\t5\tA"]).encode()
    assert parse_values(raw, daily=False)["time"].iloc[0] == pd.Timestamp("2024-02-01 00:00")


def test_dv_values_are_dates():
    rows = parse_values(DV.encode(), daily=True)
    assert rows["time"].tolist() == [pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02")]
    assert rows["discharge"].tolist() == [8930.0, 7500.0]
    assert rows["discharge_qualifier"].tolist() == [1, 5]


def test_parse_nothing_gives_empty_frames():
    assert parse_values(None, daily=False).empty
    assert parse_sites(None).empty


def test_parse_sites():
    sites = parse_sites(SITES.encode())
    assert sites["station_id"].tolist() == ["01646500", "09380000"]
    assert sites["drainage_area_mi2"].iloc[0] == 11560.0
    assert np.isnan(sites["altitude_ft"].iloc[1])


def test_iv_window_is_padded():
    url = data_url("md", False, pd.Timestamp("2024-06-01"), pd.Timestamp("2024-07-01"))
    assert "startDT=2024-05-31T21:00Z" in url and "endDT=2024-07-01T02:59Z" in url


@pytest.fixture(autouse=True)
def not_found(monkeypatch):
    """What the fakes do not answer is a 404."""
    monkeypatch.setattr(nwis, "_status", lambda url: 404)


@pytest.fixture
def api(monkeypatch):
    def fake(url, **kwargs):
        if "/site/" in url:
            return SITES.encode() if "stateCd=md" in url else None
        if "stateCd=md" not in url:
            return None
        return (DV if "/dv/" in url else IV).encode()

    monkeypatch.setattr(nwis, "read_bytes", fake)
    monkeypatch.setattr(nwis._NWISProvider, "request_interval", 0.0)


def test_daily_year_round_trip(local_config, api):
    provider = USGSDailyProvider(config=local_config, states=["md", "ak"])
    assert provider.run_partition(pd.Timestamp("2024-01-01")) is True
    assert provider.run_partition(pd.Timestamp("2024-01-01")) is False
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2024"}
    out = open_usgs_nwis("2024-01-01", "2024-01-03", daily=True, repo=repo)
    assert out["discharge"].values.tolist() == [8930.0, 7500.0]
    assert out["station_id"].values.tolist() == ["01646500"] * 2


def test_instantaneous_month_clips_to_the_month_and_appends(local_config, api):
    provider = USGSInstantaneousProvider(config=local_config, states=["md"])
    assert provider.run_partition(pd.Timestamp("2024-02-01")) is True
    repo = provider.get_icechunk_repo()
    out = open_usgs_nwis("2024-02-01", "2024-03-01", repo=repo, bbox=(-80, 30, -70, 40))
    assert set(out["station_id"].values.tolist()) == {"01646500"}
    assert out.sizes["observation"] == 2
    # A month the answer holds nothing for is refused rather than ledgered as empty.
    assert provider.fetch(pd.Timestamp("2099-01-01")) == []


def test_no_state_answering_is_an_error(local_config, api):
    provider = USGSInstantaneousProvider(config=local_config, states=["ak"])
    with pytest.raises(RuntimeError, match="no state answered"):
        provider.run_partition(pd.Timestamp("2024-02-01"))


def test_an_unreadable_populated_store_is_not_reported_empty(local_config, api, monkeypatch):
    provider = USGSInstantaneousProvider(config=local_config, states=["md"])
    assert provider.run_partition(pd.Timestamp("2024-02-01")) is True
    repo = provider.get_icechunk_repo()

    def broken(*args, **kwargs):
        raise KeyError("unreadable")

    monkeypatch.setattr(nwis.zarr, "open_group", broken)
    with pytest.raises(StoreReadError):
        nwis._stored(repo)


def test_a_fresh_store_has_no_stations_yet(local_config):
    ids, start = nwis._stored(USGSInstantaneousProvider(config=local_config).get_icechunk_repo())
    assert len(ids) == 0 and start == 0


def test_an_empty_partition_is_ledgered_on_a_fresh_store(local_config, monkeypatch):
    monkeypatch.setattr(nwis, "read_bytes", lambda url, **kw: b"# nothing\n")
    monkeypatch.setattr(nwis._NWISProvider, "request_interval", 0.0)
    provider = USGSDailyProvider(config=local_config, states=["md"])
    assert provider.run_partition(pd.Timestamp("2024-01-01")) is False
    assert multidim.ledger(provider.get_icechunk_repo()) == {"2024"}
    assert provider.missing_timesteps([pd.Timestamp("2024-06-01")]) == []


def test_the_first_real_partition_keeps_the_ledger_of_empty_ones(local_config, monkeypatch):
    monkeypatch.setattr(nwis._NWISProvider, "request_interval", 0.0)
    monkeypatch.setattr(nwis, "read_bytes", lambda url, **kw: b"# nothing\n")
    provider = USGSDailyProvider(config=local_config, states=["md"])
    assert provider.run_partition(pd.Timestamp("2023-01-01")) is False
    monkeypatch.setattr(
        nwis, "read_bytes", lambda url, **kw: (SITES if "/site/" in url else DV).encode()
    )
    assert provider.run_partition(pd.Timestamp("2024-01-01")) is True
    assert multidim.ledger(provider.get_icechunk_repo()) == {"2023", "2024"}


def _rdb(rows):
    """RDB blocks, one per site, from ``(site, time, discharge, qualifier)`` tuples."""
    return "".join(
        iv_block(
            site, "1", "", [f"USGS\t{site}\t{t}\tUTC\t{v}\t{q}" for s, t, v, q in rows if s == site]
        )
        for site in dict.fromkeys(r[0] for r in rows)
    ).encode()


def test_a_month_is_stored_as_a_plain_pandas_sort_and_dedupe_would(local_config, monkeypatch):
    rng = np.random.default_rng(0)
    sites = [f"{i:08d}" for i in (7, 3, 11, 5, 2)]  # no site data for the last two
    states = ["md", "ak", "az"]
    answers = {}
    for month, pool in (("2024-02", sites[:3]), ("2024-01", sites)):  # new and known gauges
        for state in states:
            answers[state, month] = [
                (
                    str(site),
                    f"{month}-{rng.integers(1, 4):02d} {rng.integers(0, 3):02d}:00",
                    str(rng.choice(["1.5", "20", "Ice"])),
                    str(rng.choice(["A", "P:e", "<", ""])),
                )
                for site in rng.choice(pool, 3, replace=False)  # shared between states
                for _ in range(8)
            ]
    site_rows = SITES.split("USGS\t")[0] + "".join(
        f"USGS\t{s}\tNAME {s}\tST\t38\t-77\t\t5\t02\t24\n" for s in sites[:3]
    )

    def fake(url, **kwargs):
        if "/site/" in url:
            return site_rows.encode()
        state = url.split("stateCd=")[1].split("&")[0]
        month = "2024-02" if "endDT=2024-03" in url else "2024-01"
        return _rdb(answers[state, month])

    monkeypatch.setattr(nwis, "read_bytes", fake)
    monkeypatch.setattr(nwis._NWISProvider, "request_interval", 0.0)
    provider = USGSInstantaneousProvider(config=local_config, states=states)
    stations, expected = [], []
    for month in ("2024-02", "2024-01"):
        assert provider.run_partition(pd.Timestamp(month)) is True
        rows = pd.concat([parse_values(_rdb(answers[s, month]), False) for s in states])
        rows["station_id"] = rows["station_id"].astype(object)
        rows = rows.drop_duplicates(["station_id", "time"]).sort_values(["time", "station_id"])
        stations += sorted(set(rows["station_id"]) - set(stations))
        expected.append(rows)
    expected = pd.concat(expected, ignore_index=True)
    stored = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    ).load()
    assert stored["station_id"].values.tolist() == stations
    assert stored["station_name"].values.tolist() == [
        f"NAME {s}" if s in sites[:3] else "" for s in stations
    ]
    assert stored["station_index"].dtype == "int32"
    assert stored["station_index"].values.tolist() == [
        stations.index(s) for s in expected["station_id"]
    ]
    np.testing.assert_array_equal(stored["time"].values, expected["time"].values)
    for name in ("discharge", "discharge_qualifier", "gage_height", "gage_height_qualifier"):
        np.testing.assert_array_equal(stored[name].values, expected[name].values)
    days = expected["time"].dt.floor("D")
    starts = np.flatnonzero(days.ne(days.shift()).to_numpy())
    np.testing.assert_array_equal(stored["day_date"].values, days.to_numpy()[starts])
    assert stored["day_start"].values.tolist() == starts.tolist()
    assert stored["day_count"].values.tolist() == np.diff([*starts, len(days)]).tolist()
    assert stored.attrs["title"] == provider.title


class Refused(Exception):
    status = 503


JSON = {
    "value": {
        "timeSeries": [
            {
                "sourceInfo": {"siteCode": [{"value": "01646500"}]},
                "variable": {"variableCode": [{"value": code}], "noDataValue": -999999.0},
                "values": [{"value": []}, {"value": values}],
            }
            for code, values in (
                (
                    "00060",
                    [
                        {
                            "value": "5",
                            "qualifiers": ["P", "e"],
                            "dateTime": "2024-03-10T02:00:00.000-07:00",
                        },
                        {
                            "value": "-999999",
                            "qualifiers": ["P", "Ice"],
                            "dateTime": "2024-03-10T02:15:00.000-07:00",
                        },
                    ],
                ),
                (
                    "00065",
                    [
                        {
                            "value": "1.5",
                            "qualifiers": ["A"],
                            "dateTime": "2024-03-10T02:00:00.000-07:00",
                        },
                    ],
                ),
            )
        ]
    }
}


def test_parse_json_matches_the_rdb_columns():
    rows = nwis.parse_json(json.dumps(JSON).encode())
    assert rows["time"].tolist() == [pd.Timestamp("2024-03-10 09:00")]
    assert rows["discharge"].tolist() == [5.0] and rows["gage_height"].tolist() == [1.5]
    assert rows["discharge_qualifier"].tolist() == [6]
    assert rows["gage_height_qualifier"].tolist() == [1]
    assert nwis.parse_json(None).empty


def test_a_refused_window_is_halved_and_read_as_json(local_config, monkeypatch):
    bad = pd.Timestamp("2024-03-10 09:30")
    asked = []

    def fake(url, **kwargs):
        if "/site/" in url:
            return SITES.encode()
        asked.append(url)
        first, last = (
            pd.Timestamp(url.split(f"{k}=")[1].split("&")[0].rstrip("Z"))
            for k in ("startDT", "endDT")
        )
        if "format=json" in url:
            assert last - first < nwis.SMALLEST_WINDOW
            return json.dumps(JSON).encode()
        if first <= bad <= last:
            raise Refused
        return b"# nothing\n"

    monkeypatch.setattr(nwis, "read_bytes", fake)
    monkeypatch.setattr(nwis._NWISProvider, "request_interval", 0.0)
    provider = USGSInstantaneousProvider(config=local_config, states=["az"])
    assert provider.run_partition(pd.Timestamp("2024-03-01")) is True
    assert any("format=json" in url for url in asked)
    out = open_usgs_nwis("2024-03-01", "2024-04-01", repo=provider.get_icechunk_repo())
    assert out["discharge"].values.tolist() == [5.0]


def test_a_state_without_an_answer_stops_the_month_and_keeps_the_others(local_config, monkeypatch):
    asked, down = [], [True]

    def fake(url, **kwargs):
        asked.append(url)
        if "stateCd=az" in url and down[0]:
            raise Refused
        if "/site/" in url:
            return SITES.encode()
        return IV.encode() if "stateCd=md" in url else b"# nothing\n"

    monkeypatch.setattr(nwis, "read_bytes", fake)
    monkeypatch.setattr(nwis._NWISProvider, "request_interval", 0.0)
    provider = USGSInstantaneousProvider(config=local_config, states=["az", "md"])
    month = pd.Timestamp("2024-02-01")
    with pytest.raises(RuntimeError, match="no answer from az"):
        provider.run_partition(month)
    assert multidim.ledger(provider.get_icechunk_repo()) == set()
    kept = local_config.data_dir / "usgs_nwis_iv" / "2024-02"
    assert len(list(kept.glob("*.gz"))) == 2  # md's values and sites
    down[0] = False
    asked.clear()
    assert provider.run_partition(month) is True
    assert not any("stateCd=md" in url for url in asked)
    assert not kept.exists()


@pytest.mark.parametrize("refused", ["/iv/", "/site/"])
def test_a_forbidden_request_is_not_stored_as_no_data(local_config, monkeypatch, refused):
    def fake(url, **kwargs):
        if refused in url and "stateCd=az" in url:
            return None  # what read_bytes gives for a 403
        if "/site/" in url:
            return SITES.encode()
        return IV.encode()

    monkeypatch.setattr(nwis, "read_bytes", fake)
    monkeypatch.setattr(nwis, "_status", lambda url: 403)
    monkeypatch.setattr(nwis._NWISProvider, "request_interval", 0.0)
    provider = USGSInstantaneousProvider(config=local_config, states=["md", "az"])
    with pytest.raises(RuntimeError, match="no answer from az"):
        provider.run_partition(pd.Timestamp("2024-02-01"))
    assert multidim.ledger(provider.get_icechunk_repo()) == set()
    assert list((local_config.data_dir / "usgs_nwis_iv" / "2024-02").glob("*.gz"))
