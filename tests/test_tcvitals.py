"""Offline tests for the TCVitals provider. No network: the archive is served from memory."""

from __future__ import annotations

import numpy as np
import pandas as pd
from helpers import read_store

from planetary_datasets.providers.observations import tcvitals as tv

FIRST = (
    "NHC  11L IRMA      20170901 1800 188N 0385W 290 062 0967 1013 0334 51 028 0167 0111 "
    "0074 0130 D 0074 0056 0037 0056 72 162N  510W 0037 0028 0019 0028 "
)
SECOND = (
    "NHC  11L IRMA      20170830 1200 164N 0298W 280 082 1006 1012 0334 21 037 0037 -999 "
    "-999 0056 M -999 -999 -999 -999 -9 -99N -999W -999 -999 -999 -999 "
)
SOUTH = (
    "JTWC 03P TEST      20170105 0600 125S 1650E 180 030 0990 1005 0200 25 040 -999 -999 "
    "-999 -999 X -999 -999 -999 -999 -9 -99S -999E -999 -999 -999 -999 TS 05"
)


def test_parse_fixed_columns():
    """Positions, units, missing codes and the optional type and priority are read."""
    row = tv.parse_vitals_line(FIRST, "al112017")
    assert row["time"] == pd.Timestamp("2017-09-01 18:00")
    assert (row["latitude"], row["longitude"]) == (18.8, -38.5)
    assert row["motion_direction"] == 290 and abs(row["motion_speed"] - 6.2) < 1e-9
    assert row["central_pressure"] == 967 and row["max_wind"] == 51
    assert row["radius_34kt_ne"] == 167 and row["radius_50kt_nw"] == 56
    assert row["radius_64kt_sw"] == 19 and row["storm_depth"] == "D"
    assert row["forecast_hours"] == 72 and row["forecast_longitude"] == -51.0
    south = tv.parse_vitals_line(SOUTH)
    assert (south["latitude"], south["longitude"]) == (-12.5, 165.0)
    assert south["storm_type"] == "TS" and south["priority"] == 5 and south["storm_depth"] == ""
    assert np.isnan(south["forecast_hours"]) and np.isnan(south["forecast_latitude"])


def test_non_vitals_lines_rejected():
    """Blank and short lines are not messages."""
    assert tv.parse_vitals_line("") is None
    assert tv.parse_vitals_line("garbage") is None


def test_read_vitals_drops_duplicates(tmp_path):
    """An exactly repeated message is kept once."""
    path = tmp_path / "al112017-tcvitals-arch.dat"
    path.write_text("\n".join([FIRST, FIRST, SECOND]) + "\n")
    assert len(tv.read_vitals(path, "al112017")) == 2


def test_provider_round_trip(local_config, monkeypatch, tmp_path):
    """A year is fetched, written once, and read back; absent years are skipped."""
    listing = '<a href="al112017-tcvitals-arch.dat">x</a><a href="al112017-tcvitals.dat">y</a>'

    class Response:
        def __init__(self, status, text="", content=b""):
            self.status_code, self.text, self.content = status, text, content

    def fake_get(url, retries=3):
        if url.endswith("/2017/tcvitals/"):
            return Response(200, listing)
        if url.endswith("al112017-tcvitals-arch.dat"):
            return Response(200, content=(FIRST + "\n" + SECOND + "\n").encode())
        return Response(404)

    monkeypatch.setattr(tv, "_get", fake_get)
    provider = tv.TCVitalsProvider()
    assert provider.store_prefix == "bkr/obs/tc/tcvitals.icechunk"
    assert provider.run_partition(pd.Timestamp("2017-01-01"))
    assert not provider.run_partition(pd.Timestamp("2017-01-01"))
    assert not provider.run_partition(pd.Timestamp("2016-01-01"))
    store = read_store(provider).load()
    assert store.sizes["time"] == 2
    assert list(store["max_wind"].values) == [21.0, 51.0]
    assert store["max_wind"].attrs["units"] == "m s-1"
    assert "public domain" in store.attrs["license"]
    assert set(store["atcf_id"].values) == {"al112017"}


def test_storm_filed_under_the_previous_year_reaches_the_next_partition(local_config, monkeypatch):
    """January messages of a storm filed under December's year are not dropped."""
    january = SOUTH
    listing = '<a href="sh032016-tcvitals-arch.dat">x</a>'

    class Response:
        def __init__(self, status, text="", content=b""):
            self.status_code, self.text, self.content = status, text, content

    def fake_get(url, retries=3):
        if url.endswith("/2016/tcvitals/"):
            return Response(200, listing)
        if url.endswith("sh032016-tcvitals-arch.dat"):
            return Response(200, content=(january + "\n").encode())
        return Response(404)

    monkeypatch.setattr(tv, "_get", fake_get)
    provider = tv.TCVitalsProvider()
    assert provider.run_partition(pd.Timestamp("2017-01-01"))
    store = read_store(provider).load()
    assert store.sizes["time"] == 1
    assert set(store["atcf_id"].values) == {"sh032016"}
