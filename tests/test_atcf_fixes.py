"""Offline tests for the ATCF fix provider. No network: the archive is served from memory."""

from __future__ import annotations

import gzip

import numpy as np
import pandas as pd
from helpers import read_store

from planetary_datasets.providers.observations import atcf_fixes as fx

DVORAK = (
    "AL, 09, 202308210000,  10, DVTS,          C,  , 2450N,  8550W,      , 2,    ,  ,     ,  , "
    "DVRK,    ,     ,     ,     ,     ,     ,  ,  ,  ,  ,  ,    ,    , L,  TAFB,  SD,   VI, 3,"
    "           ,      ,   , GOES18,  CSC, "
)
MICROWAVE = (
    "AL, 09, 202308210110,  30, AMSU,         IP,  , 2458N,  8617W,      , 1,  44, 2, 1001, 2, "
    "MEAS,    ,     ,     ,     ,     ,     ,  ,  ,  ,  , 2,    ,    , L,  CIRA, JAK,  ,    ,"
    "       ,   ,     ,     , 1001,    , NOAA15, storm center extrapolated"
)
JANUARY = DVORAK.replace("20230821", "20240101").replace("2450N", "2450S").replace("8550W", "850E")


def test_parse_common_fields():
    """Position, intensity, confidences, site and detail are decoded."""
    row = fx.parse_fix_line(MICROWAVE, "al092023")
    assert row["time"] == pd.Timestamp("2023-08-21 01:10")
    assert (row["latitude"], row["longitude"]) == (24.58, -86.17)
    assert row["fix_type"] == "AMSU" and row["center_intensity"] == "IP"
    assert row["wind"] == 44 and row["pressure"] == 1001 and row["pressure_derivation"] == "MEAS"
    assert row["wind_confidence"] == 2 and row["fix_site"] == "CIRA"
    assert row["detail"].endswith("storm center extrapolated")
    south = fx.parse_fix_line(JANUARY)
    assert (south["latitude"], south["longitude"]) == (-24.5, 8.5)
    assert np.isnan(south["wind"])


def test_bad_lines_rejected():
    """Short or untimed lines are not fixes."""
    assert fx.parse_fix_line("AL, 09") is None
    assert fx.parse_fix_line(MICROWAVE.replace("202308210110", "notatime")) is None


def test_dataset_widths_and_units():
    """Text columns are fixed width and units are recorded."""
    rows = [fx.parse_fix_line(MICROWAVE, "al092023"), fx.parse_fix_line(DVORAK, "al092023")]
    ds = fx.fixes_to_dataset(rows)
    assert list(ds["fix_type"].values) == ["DVTS", "AMSU"]
    assert ds["wind"].attrs["units"] == "kt"
    assert "public domain" in ds.attrs["license"]


def test_provider_round_trip(local_config, monkeypatch):
    """Years read their own and the previous year's files; empty years write nothing."""
    listing = {
        2023: '<a href="fal092023.dat.gz">x</a><a href="fal852023.dat.gz">y</a>',
        2024: "",
    }
    blob = gzip.compress(("\n".join([DVORAK, MICROWAVE, DVORAK, JANUARY]) + "\n").encode())

    class Response:
        def __init__(self, status, text="", content=b""):
            self.status_code, self.text, self.content = status, text, content

    def fake_get(url, retries=3):
        parts = url.rstrip("/").split("/")
        if parts[-1].isdigit():
            year = int(parts[-1])
            return Response(200, listing[year]) if year in listing else Response(404)
        if parts[-1] == "fal092023.dat.gz":
            return Response(200, content=blob)
        return Response(404)

    monkeypatch.setattr(fx, "_get", fake_get)
    assert fx.list_year(2023) == ["fal092023.dat.gz"]
    provider = fx.ATCFFixProvider()
    assert provider.store_prefix == "bkr/obs/tc/atcf_fixes.icechunk"
    assert provider.run_partition(pd.Timestamp("2023-01-01"))
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    assert not provider.run_partition(pd.Timestamp("2023-01-01"))
    store = read_store(provider).load()
    assert store.sizes["time"] == 3
    assert store["time"].values[-1] == np.datetime64("2024-01-01T00:00")
    assert set(store["atcf_id"].values) == {"al092023"}
