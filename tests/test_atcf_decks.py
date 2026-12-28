"""Offline tests for the ATCF a-deck and b-deck providers. No network."""

from __future__ import annotations

import gzip

import numpy as np
import pandas as pd
import pytest
import xarray as xr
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


class FakeNHC:
    """An in-memory NHC site: directory listings and file bodies that tests can change."""

    def __init__(self, monkeypatch):
        """Serve this site in place of the network."""
        self.files: dict[str, bytes] = {}
        monkeypatch.setattr(dk, "_get", self.get)

    def put(self, url, lines, gz=True):
        """Set the file at ``url`` to ``lines``."""
        body = ("\n".join(lines) + "\n").encode()
        self.files[url] = gzip.compress(body) if gz else body

    def get(self, url, retries=3):
        """Stand-in for the module's ``_get``."""

        class Response:
            def __init__(self, status, text="", content=b""):
                self.status_code, self.text, self.content = status, text, content

        if url in self.files:
            return Response(200, content=self.files[url])
        if url.endswith("/"):
            names = [
                u[len(url) :] for u in self.files if u.startswith(url) and "/" not in u[len(url) :]
            ]
            if not names:
                return Response(404)
            return Response(200, "".join(f'<a href="{n}">x</a>' for n in names))
        return Response(404)


def _line(stamp, tau=12, wind=30):
    return (
        f"AL, 09, {stamp}, 03, OFCL, {tau:3d}, 247N,  949W, {wind:3d}, 1011, XX,  34, NEQ,"
        "    0,    0,    0,    0, "
    )


def _provider():
    return dk.ATCFADeckProvider(
        base="https://x/archive", current={"a": "https://x/live", "b": "https://x/livebtk"}
    )


def test_live_files_redownloaded_and_ledger(local_config, monkeypatch):
    """A growing live file is fetched again for the next month; the ledger records sources."""
    nhc = FakeNHC(monkeypatch)
    nhc.put("https://x/live/aal092026.dat.gz", [_line("2026080100"), _line("2026080106")])
    provider = _provider()
    assert provider.run_partition(pd.Timestamp("2026-08-01"))
    nhc.put(
        "https://x/live/aal092026.dat.gz",
        [_line("2026080100"), _line("2026080106"), _line("2026090100"), "AL, 09, bad"],
    )
    assert provider.run_partition(pd.Timestamp("2026-09-01"))
    store = read_store(provider).load()
    assert store.sizes["time"] == 3
    ledger = provider.read_ledger()
    assert ledger["2026-08-01/MS"]["source"] == "live"
    assert ledger["2026-08-01/MS"]["rows"] == 2 and ledger["2026-09-01/MS"]["rows"] == 1
    assert ledger["2026-09-01/MS"]["dropped_bad_time_lines"] == 1


def test_order_gap_and_skip(local_config, monkeypatch):
    """Gaps are fine, present months are skipped, an older month after a newer is refused."""
    nhc = FakeNHC(monkeypatch)
    nhc.put(
        "https://x/archive/2022/aal092022.dat.gz",
        [_line("2022010100"), _line("2022030100"), _line("2022050100")],
    )
    provider = _provider()
    assert provider.run_partition(pd.Timestamp("2022-01-01"))
    assert not provider.run_partition(pd.Timestamp("2022-02-01"))
    assert provider.run_partition(pd.Timestamp("2022-05-01"))
    assert not provider.run_partition(pd.Timestamp("2022-01-01"))
    with pytest.raises(dk.OutOfOrderError):
        provider.run_partition(pd.Timestamp("2022-03-01"))
    assert read_store(provider).sizes["time"] == 2


def test_revision_recorded_in_group(local_config, monkeypatch):
    """When the archive differs from what was written, the difference goes to a group."""
    nhc = FakeNHC(monkeypatch)
    nhc.put("https://x/live/aal092026.dat.gz", [_line("2026080100", wind=30), _line("2026080106")])
    provider = _provider()
    provider.run_partition(pd.Timestamp("2026-08-01"))
    assert provider.revise_partition(pd.Timestamp("2026-08-01")) is None
    nhc.put(
        "https://x/archive/2026/aal092026.dat.gz",
        [_line("2026080100", wind=35), _line("2026080106"), _line("2026080112")],
    )
    record = provider.revise_partition(pd.Timestamp("2026-08-01"))
    assert (record["added"], record["removed"]) == (2, 1)
    store = read_store(provider).load()
    assert store.sizes["time"] == 2 and list(store["wind"].values) == [30, 30]
    group = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        group=record["group"],
        consolidated=False,
    ).load()
    assert sorted(group["change"].values.tolist()) == ["added", "added", "removed"]
    assert provider.read_ledger()["2026-08-01/MS"]["revisions"][0]["added"] == 2
    assert record["dropped_bad_time_lines_delta"] == 0
    again = provider.revise_partition(pd.Timestamp("2026-08-01"))
    assert (again["added"], again["removed"]) == (2, 1)
    assert len(provider.read_ledger()["2026-08-01/MS"]["revisions"]) == 1


def test_unchanged_archive_is_a_noop(local_config, monkeypatch):
    """An archive equal to the stored rows commits nothing."""
    nhc = FakeNHC(monkeypatch)
    lines = [_line("2026080100"), _line("2026080106")]
    nhc.put("https://x/live/aal092026.dat.gz", lines)
    provider = _provider()
    provider.run_partition(pd.Timestamp("2026-08-01"))
    nhc.put("https://x/archive/2026/aal092026.dat.gz", lines)
    repo = provider.get_icechunk_repo()
    tip = repo.lookup_branch("main")
    result = provider.revise_partition(pd.Timestamp("2026-08-01"))
    assert result["changed"] is False
    assert repo.lookup_branch("main") == tip
    assert "revisions" not in provider.read_ledger()["2026-08-01/MS"]


def test_live_and_archive_copies_are_cached_apart(local_config, monkeypatch):
    """Once the year is archived, the archive's file is read, not the live copy of the same name."""
    nhc = FakeNHC(monkeypatch)
    nhc.put("https://x/live/aal092026.dat.gz", [_line("2026080100", wind=30)])
    provider = _provider()
    assert provider.run_partition(pd.Timestamp("2026-08-01"))
    nhc.put("https://x/archive/2026/aal092026.dat.gz", [_line("2026090100", wind=99)])
    provider._listings.clear()
    assert provider.run_partition(pd.Timestamp("2026-09-01"))
    store = read_store(provider).load()
    assert store["wind"].values[-1] == 99


def test_missing_ledger_entry_is_rebuilt(local_config, monkeypatch):
    """A partition whose ledger commit was lost gets an entry from the store on the next run."""
    nhc = FakeNHC(monkeypatch)
    nhc.put("https://x/archive/2022/aal092022.dat.gz", [_line("2022010100"), _line("2022020100")])
    provider = _provider()
    provider.run_partition(pd.Timestamp("2022-01-01"))
    provider._set_ledger(provider.get_icechunk_repo(), {}, "lost")
    provider.run_partition(pd.Timestamp("2022-02-01"))
    ledger = provider.read_ledger()
    assert ledger["2022-01-01/MS"]["healed"] and ledger["2022-01-01/MS"]["rows"] == 1
    assert ledger["2022-02-01/MS"]["source"] == "archive"
