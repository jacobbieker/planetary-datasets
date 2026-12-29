"""Tests of the EUMETSAT ORD stores: month completeness, the manifest, backfill and forward."""

import datetime as dt

import numpy as np
import pandas as pd
import pytest
import zarr
from test_odim_pvol import BASE, Fetcher, site_repo  # noqa: F401
from test_ord_pvol import _file, _rows

from planetary_datasets.providers.odim import ord_eumetsat, ord_pvol, pvol

TARGET = ord_eumetsat.Target("pvol", "BE", "behel")
TARGET_MONTH = ("BE/behel:pvol", "202506")
DAYS = [BASE.date(), BASE.date() + dt.timedelta(days=1)]


def _day_rows(cadence_minutes=5, days=DAYS, skip=()):
    times = []
    for day in days:
        n = 1440 // cadence_minutes
        times += [
            pd.Timestamp(day) + pd.Timedelta(minutes=cadence_minutes * i)
            for i in range(n)
            if (day, i) not in skip
        ]
    return pd.DataFrame({"time": times, "key": [f"k{i}" for i in range(len(times))]})


@pytest.fixture
def two_days(monkeypatch):
    monkeypatch.setattr(ord_eumetsat, "month_days", lambda month: DAYS)


def test_a_month_with_every_day_at_the_usual_count_is_complete(monkeypatch):
    monkeypatch.setattr(ord_eumetsat, "month_days", lambda month: DAYS)
    check = ord_eumetsat.month_complete(_day_rows(5), "202506")
    assert check["complete"] and check["usual_day"] == 288 and check["short_days"] == {}


def test_a_day_below_95_percent_of_the_usual_is_short_and_listed(monkeypatch):
    monkeypatch.setattr(ord_eumetsat, "month_days", lambda month: DAYS)
    three = [*DAYS, DAYS[1] + dt.timedelta(days=1)]
    monkeypatch.setattr(ord_eumetsat, "month_days", lambda month: three)
    cut = _day_rows(5, days=three, skip={(three[1], i) for i in range(0, 20)})
    check = ord_eumetsat.month_complete(cut, "202506")
    assert not check["complete"] and check["short_days"] == {str(three[1]): 268}


def test_a_day_with_no_files_is_short(monkeypatch):
    monkeypatch.setattr(ord_eumetsat, "month_days", lambda month: DAYS)
    check = ord_eumetsat.month_complete(_day_rows(5, days=DAYS[:1]), "202506")
    assert check["short_days"] == {str(DAYS[1]): 0}


def test_each_product_of_the_composite_has_its_own_usual_day(monkeypatch):
    monkeypatch.setattr(ord_eumetsat, "month_days", lambda month: DAYS)
    five, quarter = _day_rows(5), _day_rows(15)
    rows = pd.concat([five.assign(key="a@DBZH.h5"), quarter.assign(key="a@RATE.h5")])
    group = rows["key"].str.rsplit("@", n=1).str[-1]
    check = ord_eumetsat.month_complete(rows, "202506", group)
    assert check["complete"] and check["usual_day"] == {"DBZH.h5": 288, "RATE.h5": 96}


def test_the_manifest_records_resolves_and_accepts(tmp_path):
    manifest = ord_eumetsat.Manifest(tmp_path / "m.json")
    manifest.record(TARGET, "202506", {"complete": False, "files": 3})
    assert manifest.pending() == [("BE/behel:pvol", "202506")]
    manifest.accept(TARGET, "202506")
    assert manifest.accepted(TARGET, "202506") and manifest.pending() == [TARGET_MONTH]
    manifest.resolve(TARGET, "202506")
    assert manifest.load() == {}


def test_writer_names_are_unique_per_call_and_a_second_claim_is_refused(site_repo):  # noqa: F811
    repo, _ = site_repo
    first, second = pvol.unique_writer("w"), pvol.unique_writer("w")
    assert first != second and first.startswith("w@")
    pvol.claim_writer(repo, first)
    with pytest.raises(pvol.WriterError):
        pvol.claim_writer(repo, second)
    pvol.release_writer(repo, second)
    assert zarr.open_group(repo.readonly_session("main").store, mode="r").attrs["writer"] == first
    pvol.release_writer(repo, first)
    pvol.claim_writer(repo, second)


@pytest.fixture
def lake(site_repo, monkeypatch, two_days):  # noqa: F811
    repo, root = site_repo
    monkeypatch.setattr(ord_eumetsat, "source_url", lambda month: f"file://{root}/")
    monkeypatch.setattr(ord_eumetsat, "PVOL_START", pd.Timestamp(BASE))
    files = [_file(root, m, ("DBZH",), seed=m) for m in (0, 720, 1440, 2160)]
    return repo, root, files


def _lister(files):
    rows = _rows(*files)
    return lambda target, days, store: rows[rows["time"].dt.date.isin(days)].reset_index(drop=True)


def test_a_complete_month_is_written_read_back_and_unclaimed(lake, tmp_path):
    repo, root, files = lake
    manifest = ord_eumetsat.Manifest(tmp_path / "m.json")
    out = ord_eumetsat.backfill_month(
        TARGET, "202506", repo, manifest, store=object(), lister=_lister(files),
        fetcher=Fetcher(root), probe=lambda key: b"ok",
    )
    assert out["state"] == "written" and out["referenced"] == 4
    assert out["readback"]["quantities"] > 0 and out["readback"]["mismatches"] == []
    assert out["readback"]["vacuous"] is False
    assert manifest.load() == {}


def test_an_incomplete_month_is_recorded_and_writes_nothing(lake, tmp_path):
    repo, root, files = lake
    manifest = ord_eumetsat.Manifest(tmp_path / "m.json")
    out = ord_eumetsat.backfill_month(
        TARGET, "202506", repo, manifest, store=object(), lister=_lister(files[:3]),
        fetcher=Fetcher(root), probe=lambda key: b"ok",
    )
    assert out["state"] == "incomplete" and list(out["short_days"]) == [str(DAYS[1])]
    assert manifest.pending() == [("BE/behel:pvol", "202506")]
    with pytest.raises(Exception):
        zarr.open_group(repo.readonly_session("main").store, mode="r")["volumes"]


def test_a_month_restored_after_the_store_moved_on_is_late(lake, tmp_path, monkeypatch):
    repo, root, files = lake
    manifest = ord_eumetsat.Manifest(tmp_path / "m.json")
    manifest.accept(TARGET, "202506")
    ord_eumetsat.backfill_month(
        TARGET, "202506", repo, manifest, store=object(),
        lister=_lister([files[0], files[1], files[3]]), fetcher=Fetcher(root),
        probe=lambda key: b"ok",
    )
    manifest.record(TARGET, "202506", {"complete": False, "files": 3})
    monkeypatch.setattr(ord_eumetsat, "open_repo", lambda target, **kw: repo)
    out = ord_eumetsat.recheck(
        manifest, {TARGET.label: TARGET}, lister=_lister(files), fetcher=Fetcher(root),
        store=object(), probe=lambda key: b"ok",
    )
    assert out[0]["state"] == "written" and manifest.pending() == []
    assert list(pvol.late_volumes(repo)["key"]) == [files[2]["row"]["key"]]
    assert zarr.open_group(repo.readonly_session("main").store, mode="r").attrs["writer"] == ""


def test_forward_does_not_create_a_store(monkeypatch):
    def refuse(target, **kw):
        raise FileNotFoundError("no store")

    monkeypatch.setattr(ord_eumetsat, "open_repo", refuse)
    assert ord_eumetsat.forward(TARGET) == {"state": "no store"}


def test_forward_waits_while_another_writer_holds_the_store(lake):
    repo, root, files = lake
    pvol.claim_writer(repo, pvol.unique_writer("other"))
    with pytest.raises(pvol.WriterError):
        ord_eumetsat.forward(TARGET, repo=repo, lister=_lister(files), store_for=lambda m: object())


def test_forward_indexes_settled_days_then_adds_nothing(lake, tmp_path):
    repo, root, files = lake
    manifest = ord_eumetsat.Manifest(tmp_path / "m.json")
    manifest.accept(TARGET, "202505")
    ord_eumetsat.backfill_month(
        TARGET, "202505", repo, manifest, store=object(), lister=_lister(files[:2]),
        fetcher=Fetcher(root), readback=False, probe=lambda key: b"ok",
    )
    now = dt.datetime(2025, 6, 17, 12, tzinfo=dt.timezone.utc)
    kwargs = {
        "repo": repo, "now": now, "lister": _lister(files), "fetcher": Fetcher(root),
        "store_for": lambda m: object(),
    }
    out = ord_eumetsat.forward(TARGET, **kwargs)
    assert out["referenced"] == 2
    assert zarr.open_group(repo.readonly_session("main").store, mode="r").attrs["writer"] == ""
    assert ord_eumetsat.forward(TARGET, **kwargs)["volumes"] == 0


def test_months_and_urls():
    assert ord_eumetsat.months_between("2026-10-01", "2026-12-15") == ["202610", "202611", "202612"]
    assert ord_eumetsat.source_url("202611") == (
        "https://s3.r1.cloud.eumetsat.int/openradar-archive-202611/"
    )
    assert len(ord_eumetsat.container_urls()) > 200
    with pytest.raises(ValueError):
        ord_eumetsat.Target("pvol", "HU", "hubud")
    assert ord_eumetsat.Target("files", "HU", "hubud").prefix.endswith("HU/hubud_files.icechunk")


def test_a_month_whose_sampled_files_cannot_be_read_is_not_written(lake, tmp_path):
    repo, root, files = lake
    manifest = ord_eumetsat.Manifest(tmp_path / "m.json")

    def probe(key):
        raise PermissionError("denied")

    out = ord_eumetsat.backfill_month(
        TARGET, "202506", repo, manifest, store=object(), lister=_lister(files),
        fetcher=Fetcher(root), probe=probe,
    )
    assert out["state"] == "unreadable" and out["unreadable_count"] >= 2
    assert manifest.pending() == [("BE/behel:pvol", "202506")]
    with pytest.raises(Exception):
        zarr.open_group(repo.readonly_session("main").store, mode="r")["volumes"]


def test_forward_leaves_a_store_the_backfill_has_not_reached(lake):
    repo, root, files = lake
    pvol.claim_writer(repo, "x")
    pvol.release_writer(repo, "x")
    out = ord_eumetsat.forward(
        TARGET, repo=repo, lister=_lister(files), store_for=lambda m: object()
    )
    assert out == {"state": "not backfilled"}


def test_forward_never_writes_a_month_the_backfill_held_back(lake, tmp_path):
    repo, root, files = lake
    manifest = ord_eumetsat.Manifest(tmp_path / "m.json")
    out = ord_eumetsat.backfill_month(
        TARGET, "202506", repo, manifest, store=object(), lister=_lister(files[:3]),
        fetcher=Fetcher(root), probe=lambda key: b"ok",
    )
    assert out["state"] == "incomplete"
    now = dt.datetime(2025, 6, 20, tzinfo=dt.timezone.utc)
    assert ord_eumetsat.forward(
        TARGET, repo=repo, now=now, lister=_lister(files), store_for=lambda m: object(),
        fetcher=Fetcher(root),
    )["volumes"] == 0


def test_an_accepted_month_is_written_by_the_next_recheck(lake, tmp_path, monkeypatch):
    repo, root, files = lake
    manifest = ord_eumetsat.Manifest(tmp_path / "m.json")
    ord_eumetsat.backfill_month(
        TARGET, "202506", repo, manifest, store=object(), lister=_lister(files[:3]),
        probe=lambda key: b"ok",
    )
    manifest.accept(TARGET, "202506")
    manifest.record(TARGET, "202506", {"complete": False})
    assert manifest.accepted(TARGET, "202506")
    monkeypatch.setattr(ord_eumetsat, "open_repo", lambda target, **kw: repo)
    out = ord_eumetsat.recheck(
        manifest, {TARGET.label: TARGET}, lister=_lister(files[:3]), fetcher=Fetcher(root),
        store=object(), probe=lambda key: b"ok",
    )
    assert out[0]["state"] == "written" and out[0]["referenced"] == 3
    assert manifest.load() == {}


def test_a_forward_listing_that_fails_for_one_month_stops_the_pass(lake, tmp_path):
    repo, root, files = lake
    manifest = ord_eumetsat.Manifest(tmp_path / "m.json")
    ord_eumetsat.backfill_month(
        TARGET, "202505", repo, manifest, store=object(), lister=_lister(files[:2]),
        fetcher=Fetcher(root), readback=False, probe=lambda key: b"ok",
    )

    def lister(target, days, store):
        raise FileNotFoundError("no such bucket yet")

    now = dt.datetime(2025, 6, 20, tzinfo=dt.timezone.utc)
    out = ord_eumetsat.forward(
        TARGET, repo=repo, now=now, lister=lister, store_for=lambda m: object()
    )
    assert out["volumes"] == 0


def test_release_clears_only_the_exact_claim(lake):
    repo, root, files = lake
    name = pvol.unique_writer("dead")
    pvol.claim_writer(repo, name)
    ord_eumetsat.release(TARGET, "someone-else", repo=repo)
    root_group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root_group.attrs["writer"] == name
    ord_eumetsat.release(TARGET, name, repo=repo)
    assert zarr.open_group(repo.readonly_session("main").store, mode="r").attrs["writer"] == ""


def test_an_empty_month_does_not_move_the_backfill_marker_and_clears_an_accept(lake, tmp_path):
    repo, root, files = lake
    manifest = ord_eumetsat.Manifest(tmp_path / "m.json")
    manifest.accept(TARGET, "202507")
    nothing = _rows(files[0]).iloc[:0]
    out = ord_eumetsat.backfill_month(
        TARGET, "202507", repo, manifest, store=object(), lister=lambda t, d, s: nothing,
    )
    assert out["state"] == "empty" and manifest.load() == {}
    with pytest.raises(Exception):
        zarr.open_group(repo.readonly_session("main").store, mode="r")
