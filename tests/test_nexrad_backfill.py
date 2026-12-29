"""Tests of the NEXRAD writer claim, forward's start, and the backfill script."""

import datetime as dt
import importlib.util
import pathlib

import pandas as pd
import pytest
import zarr
from test_nexrad_level2 import (  # noqa: F401
    ONE_CUT,
    Fetcher,
    _five_minutes,
    _rows,
    _write_objects,
    build_volume,
    site_repo,
)

from planetary_datasets.providers.nexrad import sweeps
from planetary_datasets.providers.odim import pvol


def _backfill_script():
    path = pathlib.Path(__file__).resolve().parents[1] / "scripts" / "nexrad_backfill.py"
    spec = importlib.util.spec_from_file_location("nexrad_backfill", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _objects(days=(15, 16, 17), per_day=2):
    out = {}
    for d, day in enumerate(days):
        for i in range(per_day):
            key = f"2025/06/{day}/KTLX/KTLX202506{day}_{i:02d}0000_V06"
            out[key] = build_volume(ONE_CUT, start_ms=_five_minutes(12 * (24 * d + i)))[0]
    return out


def _lister(rows):
    def lister(site, days, store):
        return rows[rows["time"].dt.date.isin(days)]

    return lister


def _open(repo):
    return zarr.open_group(repo.readonly_session("main").store, mode="r")


def test_forward_continues_a_backfilled_store_from_its_recorded_start(site_repo):
    repo, root = site_repo
    objects = _objects()
    _write_objects(root, objects)
    rows = pd.DataFrame([vars(r) for r in _rows(objects)])
    sweeps.ingest_rows(
        "KTLX", rows[rows["time"] < "2025-06-16"], repo, fetcher=Fetcher(objects),
        start="2025-06-15",
    )
    now = dt.datetime(2025, 6, 19, 12, tzinfo=dt.timezone.utc)
    out = sweeps.forward("KTLX", repo=repo, now=now, lister=_lister(rows), fetcher=Fetcher(objects))
    assert out["referenced"] == 4 and out["late"] == 0
    assert _open(repo).attrs["start"] == "2025-06-15T00:00:00Z"
    assert _open(repo).attrs["writer"] == ""


def test_forward_waits_for_a_backfill_claim_and_catches_up_after(site_repo):
    repo, root = site_repo
    objects = _objects()
    _write_objects(root, objects)
    rows = pd.DataFrame([vars(r) for r in _rows(objects)])
    pvol.claim_writer(repo, "nexrad_backfill@host:1:abcd")

    def lister(site, days, store):
        raise AssertionError("listed while the backfill holds the store")

    now = dt.datetime(2025, 6, 17, 12, tzinfo=dt.timezone.utc)
    with pytest.raises(pvol.WriterError):
        sweeps.forward("KTLX", repo=repo, now=now, lister=lister, start="2025-06-15")
    pvol.release_writer(repo, "nexrad_backfill@host:1:abcd")
    out = sweeps.forward(
        "KTLX", repo=repo, now=now, lister=_lister(rows), fetcher=Fetcher(objects),
        start="2025-06-15",
    )
    assert out["referenced"] == 4 and out["before_start"] == 0


def test_do_site_runs_oldest_to_newest_reads_back_and_releases_its_claim(site_repo):
    pytest.importorskip("xradar")
    script = _backfill_script()
    repo, root = site_repo
    objects = _objects()
    _write_objects(root, objects)
    rows = pd.DataFrame([vars(r) for r in _rows(objects)])
    import unittest.mock as mock

    with mock.patch.object(sweeps, "open_site_repo", lambda site, config=None, create=True: repo):
        receipt = script.do_site(
            "KTLX", pd.Timestamp("2025-06-15"), pd.Timestamp("2025-06-18"), None,
            lister=_lister(rows), fetcher=Fetcher(objects),
        )
    assert (receipt["volumes"], receipt["referenced"], receipt["problems"]) == (6, 6, 0)
    assert receipt["first_readback"]["moments"] > 0 and receipt["first_readback"]["mismatches"] == []
    times = list(_open(repo)["volumes/time"][:])
    assert times == sorted(times)
    assert _open(repo).attrs["writer"] == ""
    assert _open(repo).attrs["start"] == "2025-06-15T00:00:00Z"


def test_do_site_waits_while_forward_holds_the_store(site_repo, monkeypatch):
    script = _backfill_script()
    repo, root = site_repo
    pvol.claim_writer(repo, sweeps.WRITER)
    waits = []

    def release(seconds):
        waits.append(seconds)
        pvol.release_writer(repo, sweeps.WRITER)

    monkeypatch.setattr(script.time, "sleep", release)
    monkeypatch.setattr(sweeps, "open_site_repo", lambda site, config=None, create=True: repo)
    receipt = script.do_site(
        "KTLX", pd.Timestamp("2025-06-15"), pd.Timestamp("2025-06-16"), None,
        lister=lambda *a: pd.DataFrame(columns=["key", "time", "suffix", "size", "last_modified"]),
    )
    assert waits == [script.WAIT] and receipt["volumes"] == 0


def test_sites_are_the_union_over_days_and_receipts_do_not_depend_on_shards(
    tmp_path, monkeypatch
):
    script = _backfill_script()
    days = {dt.date(2025, 6, 15): ["KTLX", "KICT"], dt.date(2025, 6, 16): ["KTLX", "KAMX"]}
    monkeypatch.setattr(sweeps, "listed_sites", lambda day, store: days.get(day, []))
    start, end = pd.Timestamp("2025-06-15"), pd.Timestamp("2025-06-17")
    assert script.sites_in(start, end, None) == ["KAMX", "KICT", "KTLX"]

    seen = []
    monkeypatch.setattr(script.ledger, "source_store", object)
    monkeypatch.setattr(
        script, "do_site", lambda site, *a: seen.append(site) or {"site": site}
    )
    for shard in (0, 1):
        monkeypatch.setattr(
            "sys.argv", ["x", str(shard), "2", str(tmp_path), "2025-06-15", "2025-06-17"]
        )
        script.main()
    names = sorted(p.name for p in (tmp_path / "receipts").iterdir())
    assert names == ["KAMX.json", "KICT.json", "KTLX.json"] and sorted(seen) == [
        "KAMX", "KICT", "KTLX",
    ]


def test_do_site_refuses_a_store_that_starts_after_the_backfill_start(site_repo, monkeypatch):
    script = _backfill_script()
    repo, root = site_repo
    objects = _objects(days=(15,))
    _write_objects(root, objects)
    rows = pd.DataFrame([vars(r) for r in _rows(objects)])
    sweeps.ingest_rows("KTLX", rows, repo, fetcher=Fetcher(objects), start="2025-06-15")
    monkeypatch.setattr(sweeps, "open_site_repo", lambda site, config=None, create=True: repo)
    with pytest.raises(ValueError, match="starts at"):
        script.do_site(
            "KTLX", pd.Timestamp("2025-06-01"), pd.Timestamp("2025-06-16"), None,
            lister=_lister(rows), fetcher=Fetcher(objects),
        )
    assert _open(repo).attrs["writer"] == ""


def test_do_site_stops_and_fails_on_a_bad_first_readback(site_repo, monkeypatch):
    script = _backfill_script()
    repo, root = site_repo
    objects = _objects()
    _write_objects(root, objects)
    rows = pd.DataFrame([vars(r) for r in _rows(objects)])
    monkeypatch.setattr(sweeps, "open_site_repo", lambda site, config=None, create=True: repo)
    monkeypatch.setattr(
        script, "first_readback", lambda *a: {"volumes": 1, "sweeps": 1, "moments": 0, "mismatches": []}
    )
    receipt = script.do_site(
        "KTLX", pd.Timestamp("2025-06-15"), pd.Timestamp("2025-06-18"), None,
        lister=_lister(rows), fetcher=Fetcher(objects),
    )
    assert "failed" in receipt and receipt["volumes"] == 2
    low, high = receipt["first_day"]
    assert low < high and low.startswith("2025-06-15")
    assert _open(repo).attrs["writer"] == ""


def test_do_site_reports_a_failed_claim_release_in_the_receipt(site_repo, monkeypatch):
    script = _backfill_script()
    repo, root = site_repo
    objects = _objects(days=(15,))
    _write_objects(root, objects)
    rows = pd.DataFrame([vars(r) for r in _rows(objects)])
    monkeypatch.setattr(sweeps, "open_site_repo", lambda site, config=None, create=True: repo)

    def broken(repo, name):
        raise OSError("store unreachable")

    monkeypatch.setattr(pvol, "release_writer", broken)
    monkeypatch.setattr(
        script, "first_readback",
        lambda *a: {"volumes": 1, "sweeps": 1, "moments": 3, "mismatches": []},
    )
    receipt = script.do_site(
        "KTLX", pd.Timestamp("2025-06-15"), pd.Timestamp("2025-06-16"), None,
        lister=_lister(rows), fetcher=Fetcher(objects),
    )
    assert "store unreachable" in receipt["release_failed"] and receipt["referenced"] == 2
