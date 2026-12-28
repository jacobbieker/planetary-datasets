"""The NEXRAD Level II listing ledger, against a local store and synthetic listings."""

import datetime as dt

import pytest

from planetary_datasets.config import get_config
from planetary_datasets.providers.nexrad import ledger

UTC = dt.timezone.utc


def _obj(path, size=100, modified=dt.datetime(2025, 7, 16, tzinfo=UTC)):
    return {"path": path, "size": size, "last_modified": modified}


LISTINGS = {
    dt.date(2015, 6, 15): [
        _obj("2015/06/15/KTLX/KTLX20150615_000209_V06.gz", 8_744_692),
        _obj("2015/06/15/KFWS/KFWS20150615_000100_V06.gz"),
        _obj("2015/06/15/KTLX/KTLX20150615_000100.gz"),
        _obj("2015/06/15/KTLX/notes.txt"),
        _obj("2015/06/15/KTLX/KTLX20150616_000100_V06.gz"),
    ],
    dt.date(2015, 6, 16): [],
    dt.date(2015, 6, 17): [
        _obj("2015/06/17/TJUA/TJUA20150617_120000_V08"),
        _obj("2015/06/17/TJUA/TJUA20150617_120000_V08_MDM"),
        _obj("2015/06/17/KTLX/KTLX20150617_000000_V08.001"),
    ],
}


def _lister(day, store=None):
    return ledger.parse_objects(day, LISTINGS.get(day, []))


@pytest.fixture
def repos(tmp_path, monkeypatch):
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "store"))
    cfg = get_config()
    return cfg.icechunk_repo(ledger.PREFIX), cfg.icechunk_repo(ledger.LATE_PREFIX)


def test_parse_keeps_regular_keys_in_order():
    listing = _lister(dt.date(2015, 6, 15))
    assert listing.listed == 5
    # a volume stamped on the next day stays under the prefix it was listed in
    assert listing.sites == ["KFWS", "KTLX", "KTLX", "KTLX"]
    assert listing.suffixes == ["_V06.gz", ".gz", "_V06.gz", "_V06.gz"]
    assert listing.irregular == ["2015/06/15/KTLX/notes.txt"]


def test_run_select_and_keys_round_trip(repos):
    repo, _ = repos
    rows = ledger.run(
        repo,
        dt.date(2015, 6, 15),
        dt.date(2015, 6, 17),
        batch_days=2,
        store=object(),
        lister=_lister,
    )
    assert rows == 7
    assert ledger.last_day(repo) == dt.date(2015, 6, 17)
    frame = ledger.select(repo, "2015-06-15", "2015-06-18")
    expected = sorted(
        o["path"] for objs in LISTINGS.values() for o in objs if not o["path"].endswith("notes.txt")
    )
    assert sorted(frame["key"]) == expected
    one = ledger.select(repo, "2015-06-17", "2015-06-18", sites=["TJUA"], suffixes=["_V08"])
    assert list(one["key"]) == ["2015/06/17/TJUA/TJUA20150617_120000_V08"]
    tlx = ledger.select(repo, "2015-06-15", "2015-06-16", sites=["KTLX"])
    assert tlx["size"].max() == 8_744_692


def test_days_must_follow_in_order(repos):
    repo, _ = repos
    ledger.run(repo, dt.date(2015, 6, 15), dt.date(2015, 6, 15), store=object(), lister=_lister)
    with pytest.raises(ValueError, match="gap"):
        ledger.run(repo, dt.date(2015, 6, 17), dt.date(2015, 6, 17), store=object(), lister=_lister)
    with pytest.raises(ValueError, match="out of order"):
        ledger.append_days(repo, [_lister(dt.date(2015, 6, 17))])
    # a rerun of a written day appends nothing
    assert (
        ledger.run(repo, dt.date(2015, 6, 15), dt.date(2015, 6, 15), store=object(), lister=_lister)
        == 0
    )


def test_reconcile_adds_late_objects_once(repos, monkeypatch):
    repo, late = repos
    ledger.run(repo, dt.date(2015, 6, 15), dt.date(2015, 6, 15), store=object(), lister=_lister)
    day = dt.date(2015, 6, 15)
    extra = _obj("2015/06/15/KTLX/KTLX20150615_235959_V06.gz")
    monkeypatch.setattr(
        ledger, "list_day", lambda d, store=None: ledger.parse_objects(d, LISTINGS[d] + [extra])
    )
    now = dt.datetime(2026, 12, 28, tzinfo=UTC)
    assert ledger.reconcile(repo, late, day, now=now) == 1
    assert ledger.reconcile(repo, late, day, now=now) == 0
    assert ledger._late_keys(late, day) == [extra["path"]]
    import zarr

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root.attrs["revisions_total"] == 1
    assert root.attrs["revisions"][-1]["day"] == "2015-06-15"


def test_unsettled_days_are_not_listed(repos):
    repo, _ = repos
    today = dt.datetime.now(UTC).date()
    assert ledger.run(repo, today, today, store=object(), lister=_lister) == 0
    assert ledger.last_day(repo) is None
