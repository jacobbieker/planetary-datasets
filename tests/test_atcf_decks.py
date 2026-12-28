"""Offline tests for the ATCF a-deck and b-deck providers. No network."""

from __future__ import annotations

import gzip

import numpy as np
import pandas as pd
from helpers import read_store

from planetary_datasets.providers.observations import atcf_decks as dk

CARQ = (
    "AL, 09, 2023082012, 01, CARQ, -24, 235N,  781W,  15,    0, DB,  34, AAA,    0,    0,"
    "    0,    0,    0,    0,   0,   0,   0,   L,   0,   X,   0,   0,     INVEST,  , "
)
OFCL = (
    "AL, 09, 2023082012, 03, OFCL,  12, 247N,  949W,  23, 1011, XX,  34, NEQ,    0,    0,"
    "    0,    0, "
)
BEST = (
    "AL, 09, 2023083006,   , BEST,   0, 283N,  845W, 105,  945, HU,  64, NEQ,   20,   20,"
    "   15,   10, 1006,  220,  10, 130,   0,   L,   0,    ,   0,   0,     IDALIA, D, 12,"
    " NEQ,  120,  150,   90,   90, genesis-num, 023, "
)
JANUARY = OFCL.replace("20230820", "20240102").replace("247N", "247S").replace("949W", "949E")


def test_parse_lines():
    """Position, wind radii, name and verbatim extras are decoded."""
    row = dk.parse_lines([BEST], "al102023").iloc[0]
    assert row["time"] == pd.Timestamp("2023-08-30 06:00")
    assert (row["latitude"], row["longitude"]) == (28.3, -84.5)
    assert row["tech"] == "BEST" and row["storm_type"] == "HU" and row["rad"] == 64
    assert [row[f"rad{i}"] for i in range(1, 5)] == [20, 20, 15, 10]
    assert row["pouter"] == 1006 and row["rmw"] == 10 and row["storm_name"] == "IDALIA"
    assert row["seas_code"] == "NEQ" and row["seas1"] == 120
    assert row["extra"] == "genesis-num,023"
    mixed = dk.parse_lines([OFCL, BEST, CARQ, JANUARY], "al092023")
    short = mixed.iloc[0]
    assert short["tau"] == 12 and np.isnan(short["rmw"]) and short["extra"] == ""
    assert mixed.iloc[2]["tau"] == -24
    assert mixed.iloc[3]["latitude"] == -24.7 and mixed.iloc[3]["longitude"] == 94.9


def test_bad_lines_rejected():
    """Untimed lines are dropped."""
    frame = dk.parse_lines([OFCL.replace("2023082012", "notatime"), BEST], "x")
    assert len(frame) == 1


def test_dataset_sorted_with_units():
    """Rows sort by time and units/licence are recorded."""
    frame = pd.concat([dk.parse_lines([BEST], "al102023"), dk.parse_lines([CARQ], "al092023")])
    ds = dk.decks_to_dataset(frame, "b")
    assert list(ds["tech"].values) == ["CARQ", "BEST"]
    assert ds["wind"].attrs["units"] == "kt"
    assert "CC BY 4.0" in ds.attrs["license"]


def test_provider_round_trip(local_config, monkeypatch):
    """Archive then live directory; months write once; January reads last year's files."""
    a_blob = gzip.compress(("\n".join([CARQ, OFCL, CARQ, JANUARY]) + "\n").encode())
    listings = {
        "https://x/archive/2023/": (
            '<a href="aal092023.dat.gz">x</a><a href="aal852023.dat.gz">y</a>'
        ),
        "https://x/archive/2024/": "",
        "https://x/live/": '<a href="aal012024.dat.gz">x</a>',
    }

    class Response:
        def __init__(self, status, text="", content=b""):
            self.status_code, self.text, self.content = status, text, content

    def fake_get(url, retries=3):
        if url in listings:
            return Response(200, listings[url])
        if url.endswith((".dat.gz")):
            return Response(200, content=a_blob)
        return Response(404)

    monkeypatch.setattr(dk, "_get", fake_get)
    assert dk.list_files("https://x/archive/2023", "a", 2023) == ["aal092023.dat.gz"]
    assert dk.list_files("https://x/live", "a", 2023) == []
    provider = dk.ATCFADeckProvider(
        base="https://x/archive", current={"a": "https://x/live", "b": ""}
    )
    assert provider.store_prefix == "bkr/obs/tc/atcf_adecks_v2.icechunk"
    assert dk.ATCFBDeckProvider.store_prefix == "bkr/obs/tc/atcf_bdecks_v2.icechunk"
    assert provider.run_partition(pd.Timestamp("2023-08-01"))
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    assert not provider.run_partition(pd.Timestamp("2023-08-01"))
    store = read_store(provider).load()
    assert store["wind"].encoding["chunks"] == (dk.ATCFADeckProvider.chunk_rows,)
    assert store.sizes["time"] == 4  # the fake serves one blob for both years
    assert store["time"].values[-1] == np.datetime64("2024-01-02T12:00")


def test_legacy_short_line_name():
    """A short old line with the name in field 25 yields ``storm_name``."""
    line = (
        "EP, 06, 1966090600,   , BEST,   0, 157N, 1077W,  25,     , TD, , , , , , , , , , , , , ,"
        "  FRANCESCA"
    )
    row = dk.parse_lines([line], "ep061966").iloc[0]
    assert row["storm_name"] == "FRANCESCA" and row["initials"] == ""
