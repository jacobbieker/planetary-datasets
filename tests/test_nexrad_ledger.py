"""The NEXRAD Level II listing ledger, against local stores and synthetic listings."""

import datetime as dt
import random

import numpy as np
import pandas as pd
import pytest
import zarr

from planetary_datasets.config import get_config
from planetary_datasets.providers.nexrad import ledger

UTC = dt.timezone.utc
TODAY = dt.date(2026, 12, 28)
MOD = dt.datetime(2025, 7, 16, tzinfo=UTC)


def _obj(path, size=100, modified=MOD):
    return {"path": path, "size": size, "last_modified": modified}


def _listings():
    return {
        dt.date(2015, 5, 31): [
            # stamped in June under May's last prefix: a June volume
            _obj("2015/05/31/KTLX/KTLX20150601_000500_V06.gz", 7),
            _obj("2015/05/31/KTLX/KTLX20150531_235900_V06.gz"),
        ],
        dt.date(2015, 6, 1): [
            _obj("2015/06/01/KTLX/KTLX20150601_000209_V06.gz", 8_744_692),
            _obj("2015/06/01/KFWS/KFWS20150601_000209_V06.gz"),
            _obj("2015/06/01/KTLX/KTLX20150601_000100.gz"),
            _obj("2015/06/01/KTLX/notes.txt", 5),
        ],
        dt.date(2015, 6, 17): [
            _obj("2015/06/17/TJUA/TJUA20150617_120000_V08"),
            _obj("2015/06/17/TJUA/TJUA20150617_120000_V08_MDM"),
            _obj("2015/06/17/KTLX/KTLX20150617_000000_V08.001"),
            _obj("2015/06/17/KTLX/KTLX20150617_000000_V08_ABCDEFGHIJKLMNOPQ"),
            _obj("2015/06/17/KTLX/KTLX20150620_000000_V06"),
            _obj("2015/06/17/KTL/KTL20150617_000000_V06"),
        ],
        # stamped at the end of June under July's first prefix: a June volume
        dt.date(2015, 7, 1): [
            _obj("2015/07/01/KTLX/KTLX20150630_235959_V06"),
            _obj("2015/07/01/KTLX/KTLX20150701_000300_V06"),
        ],
        dt.date(2015, 7, 2): [_obj("2015/07/02/KTLX/KTLX20150702_000300_V06")],
    }


class Lister:
    """A fake bucket: a dict of day -> objects, editable between calls."""

    def __init__(self, listings=None):
        self.listings = listings if listings is not None else _listings()

    def __call__(self, day, store=None):
        return ledger.parse_objects(day, self.listings.get(day, []), listed_at=1_800_000_000)


@pytest.fixture
def repos(tmp_path, monkeypatch):
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "store"))
    cfg = get_config()
    return cfg.icechunk_repo(ledger.PREFIX), cfg.icechunk_repo(ledger.LATE_PREFIX)


@pytest.fixture
def lenient(monkeypatch):
    """The synthetic months are mostly irregular on purpose."""
    monkeypatch.setattr(ledger, "MAX_IRREGULAR_SHARE", 0.9)


def _run(repo, start, end, lister):
    return ledger.run(repo, start, end, store=object(), lister=lister, today=TODAY)


def _root(repo):
    return zarr.open_group(repo.readonly_session("main").store, mode="r")


def test_every_listed_object_gets_a_row(repos, lenient):
    repo, late = repos
    lister = Lister()
    _run(repo, "2015-05", "2015-06", lister)
    odd = ledger.irregular(repo).set_index("key")["reason"].to_dict()
    assert odd == {
        "2015/06/01/KTLX/notes.txt": "not_volume_name",
        "2015/06/17/KTLX/KTLX20150617_000000_V08_ABCDEFGHIJKLMNOPQ": "suffix_too_long",
        "2015/06/17/KTLX/KTLX20150620_000000_V06": "day_mismatch",
        "2015/06/17/KTL/KTL20150617_000000_V06": "not_volume_name",
    }
    volumes = set(ledger.select(repo, "2015-05-01", "2015-08-01")["key"])
    listed = {o["path"] for day, objs in lister.listings.items() if day.month < 7 for o in objs}
    listed |= {"2015/07/01/KTLX/KTLX20150630_235959_V06"}
    assert volumes | set(odd) == listed
    assert not volumes & set(odd)
    assert ledger.verify(repo, late, ["2015-05", "2015-06"], store=object(), lister=lister) == {}


def test_a_month_with_too_many_irregular_objects_is_refused(repos):
    repo, _ = repos
    with pytest.raises(ledger.IrregularMonth):
        _run(repo, "2015-06", "2015-06", Lister())
    assert ledger.written_months(repo) == []


def test_time_order_across_prefix_boundaries_and_months(repos, lenient):
    repo, _ = repos
    _run(repo, "2015-05", "2015-07", Lister())
    times = _root(repo)["time"][:]
    assert (np.diff(times) >= 0).all()
    june = ledger.select(repo, "2015-06-01", "2015-07-01")
    assert june["key"].iloc[0] == "2015/06/01/KTLX/KTLX20150601_000100.gz"
    assert "2015/05/31/KTLX/KTLX20150601_000500_V06.gz" in set(june["key"])
    assert june["key"].iloc[-1] == "2015/07/01/KTLX/KTLX20150630_235959_V06"
    tie = june[june["time"] == pd.Timestamp("2015-06-01 00:02:09")]
    assert list(tie["site"]) == ["KFWS", "KTLX"]
    assert [str(m) for m in ledger.written_months(repo)] == ["2015-05", "2015-06", "2015-07"]


def test_a_month_starting_before_the_last_row_is_refused(repos, lenient):
    repo, _ = repos
    _run(repo, "2015-05", "2015-05", Lister())
    month = pd.Period("2015-06", freq="M")
    listings = {d: Lister()(d) for d in ledger._listing_days(month)}
    rows = ledger.collect_month(month, listings)
    rows.volumes["time"][0] = ledger._seconds(dt.datetime(2015, 5, 1))
    with pytest.raises(ValueError, match="sorted|decrease"):
        ledger.write_month(repo, rows)


def test_duplicate_keys_are_refused():
    month = pd.Period("2015-06", freq="M")
    listings = {d: Lister()(d) for d in ledger._listing_days(month)}
    day = dt.date(2015, 6, 1)
    first = listings[day]
    listings[day] = ledger.DayListing(
        **{
            **first.__dict__,
            **{k: np.repeat(getattr(first, k), 2) for k in ("time", "site", "suffix")},
            **{k: np.repeat(getattr(first, k), 2) for k in ("size", "last_modified")},
        }
    )
    with pytest.raises(ValueError, match="repeats"):
        ledger.collect_month(month, listings)


def test_months_are_written_whole_and_only_once_settled(repos, lenient):
    repo, _ = repos
    assert ledger.settled_month(dt.date(2015, 7, 4)) == pd.Period("2015-05", freq="M")
    assert ledger.settled_month(dt.date(2015, 7, 5)) == pd.Period("2015-06", freq="M")
    ledger.run(
        repo, "2015-05", "2015-12", store=object(), lister=Lister(), today=dt.date(2015, 7, 5)
    )
    assert [str(m) for m in ledger.written_months(repo)] == ["2015-05", "2015-06"]
    commits = [s.message for s in repo.ancestry(branch="main")]
    assert sum(m.startswith("nexrad level2 ledger 2015-") for m in commits) == 2
    with pytest.raises(ValueError, match="gap"):
        _run(repo, "2015-08", "2015-08", Lister())
    assert _run(repo, "2015-05", "2015-06", Lister()) == 0


def test_a_lost_commit_race_leaves_the_month_pending(repos, lenient, monkeypatch):
    repo, _ = repos
    real = ledger._commit
    calls = {"n": 0}

    def racing(session, message):
        calls["n"] += 1
        if calls["n"] == 2:
            other = repo.writable_session("main")
            zarr.open_group(other.store, mode="r+").attrs["racer"] = True
            other.commit("a concurrent writer")
        return real(session, message)

    monkeypatch.setattr(ledger, "_commit", racing)
    _run(repo, "2015-05", "2015-07", Lister())
    assert [str(m) for m in ledger.written_months(repo)] == ["2015-05"]
    monkeypatch.setattr(ledger, "_commit", real)
    _run(repo, "2015-05", "2015-07", Lister())
    assert [str(m) for m in ledger.written_months(repo)] == ["2015-05", "2015-06", "2015-07"]
    assert (np.diff(_root(repo)["time"][:]) >= 0).all()


def test_reconcile_adds_late_objects_in_one_commit(repos, lenient):
    repo, late = repos
    lister = Lister()
    _run(repo, "2015-05", "2015-06", lister)
    lister.listings[dt.date(2015, 6, 10)] = [
        _obj("2015/06/10/KTLX/KTLX20150610_120000_V06"),
        _obj("2015/06/10/KFWS/KFWS20150610_060000_V06"),
        _obj("2015/06/10/KTLX/readme"),
    ]
    now = dt.datetime(2026, 12, 28, tzinfo=UTC)
    before = len(list(late.ancestry(branch="main")))
    assert ledger.reconcile(repo, late, "2015-06", store=object(), lister=lister, now=now) == 3
    assert len(list(late.ancestry(branch="main"))) == before + 1
    assert ledger.reconcile(repo, late, "2015-06", store=object(), lister=lister, now=now) == 0
    rows = ledger.select(repo, "2015-06-10", "2015-06-11", late_repo=late)
    assert list(rows["key"]) == [
        "2015/06/10/KFWS/KFWS20150610_060000_V06",
        "2015/06/10/KTLX/KTLX20150610_120000_V06",
    ]
    assert rows["late"].all()
    root = _root(late)
    assert root.attrs["revisions_total"] == 3
    assert root.attrs["revisions"][-1] == {
        "at": "2026-12-28T00:00:00Z",
        "month": "2015-06",
        "volumes": 2,
        "irregular": 1,
    }
    assert "2015/06/10/KTLX/readme" in set(ledger.irregular(repo, late)["key"])
    assert ledger.verify(repo, late, ["2015-06"], store=object(), lister=lister) == {}


def test_catch_up_writes_and_reconciles(repos, lenient):
    repo, late = repos
    lister = Lister()
    out = ledger.catch_up(
        repo, late, reconcile_months=1, store=object(), lister=lister, today=dt.date(2015, 7, 5)
    )
    assert out["late"] == {"2015-06": 0}
    assert [str(m) for m in ledger.written_months(repo)][-1] == "2015-06"


def test_catch_up_starts_an_empty_ledger_at_first_month(repos, lenient):
    """An empty forward ledger writes from ``first_month`` on, nothing before it."""
    repo, late = repos
    today = dt.date(2015, 7, 5)
    ledger.catch_up(
        repo, late, 1, store=object(), lister=Lister(), today=today, first_month="2015-06"
    )
    assert [str(m) for m in ledger.written_months(repo)] == ["2015-06"]
    assert ledger.FORWARD_FIRST_MONTH == "2027-01"


def test_catch_up_never_fills_the_months_before_first_month(repos, lenient):
    """A ledger holding earlier months never fills the months before ``first_month``."""
    repo, late = repos
    lister = Lister()
    _run(repo, "2015-04", "2015-04", lister)
    today = dt.date(2015, 7, 5)
    with pytest.raises(ValueError, match="gap"):
        ledger.catch_up(
            repo, late, 1, store=object(), lister=lister, today=today, first_month="2015-06"
        )
    assert [str(m) for m in ledger.written_months(repo)] == ["2015-04"]
    ledger.catch_up(
        repo, late, 1, store=object(), lister=lister, today=today, first_month="2015-02"
    )
    assert [str(m) for m in ledger.written_months(repo)] == ["2015-04", "2015-05", "2015-06"]


def test_verify_finds_changed_missing_and_extra(repos, lenient):
    repo, late = repos
    lister = Lister()
    _run(repo, "2015-05", "2015-06", lister)
    day = lister.listings[dt.date(2015, 6, 1)]
    day[0] = _obj(day[0]["path"], size=1)
    day.pop(1)
    day.append(_obj("2015/06/01/KDDC/KDDC20150601_010000_V06"))
    report = ledger.verify(repo, late, ["2015-06"], store=object(), lister=lister)["2015-06"]
    assert (report["changed"], report["missing"], report["extra"]) == (1, 1, 1)


def test_sampler_is_seeded(repos, lenient):
    repo, _ = repos
    _run(repo, "2015-05", "2015-07", Lister())
    assert ledger.sample_months(repo, 2, seed=3) == ledger.sample_months(repo, 2, seed=3)


def test_attrs_fill_values_and_dates(repos, lenient):
    repo, _ = repos
    _run(repo, "2015-05", "2015-05", Lister())
    root = _root(repo)
    assert "doi:10.7289/V5W9574V" in root.attrs["citation"]
    assert root.attrs["last_fetched"].endswith("Z")
    assert set(root["days"]["listed_at"][:]) == {1_800_000_000}
    assert root["months"]["fetched_at"][0] > 0
    for name in ("time", "last_modified"):
        assert root[name].fill_value == np.iinfo(np.int64).min
    assert root["irregular"].attrs["reasons"] == ledger.REASONS


@pytest.mark.parametrize(
    ("message", "retried"),
    [
        ("Generic S3 error: response error, status 503 Service Unavailable", True),
        ("HTTP status client error (429 Too Many Requests)", True),
        ("Generic error: connection reset by peer", True),
        ("Generic S3 error: response error, status 404 Not Found", False),
    ],
)
def test_retries_on_throttling_server_and_statusless_errors(message, retried):
    attempts, sleeps = [], []

    def call():
        attempts.append(1)
        if len(attempts) < 3:
            raise RuntimeError(message)
        return "ok"

    if retried:
        out = ledger.with_retries(call, sleep=sleeps.append, rng=random.Random(0), cap=3.0)
        assert out == "ok" and len(attempts) == 3
        assert all(0 <= s <= 3.0 for s in sleeps)
    else:
        with pytest.raises(RuntimeError):
            ledger.with_retries(call, sleep=sleeps.append)
        assert len(attempts) == 1


def test_retries_give_up_after_the_cap():
    def call():
        raise RuntimeError("status 500")

    with pytest.raises(RuntimeError):
        ledger.with_retries(call, tries=3, sleep=lambda s: None)


def test_source_store_sends_a_generic_user_agent():
    store = ledger.source_store()
    assert store.client_options["user_agent"] == ledger.USER_AGENT
    assert store.retry_config["max_retries"] >= 1


def test_listings_are_numpy_arrays():
    listing = Lister()(dt.date(2015, 6, 1))
    assert isinstance(listing.time, np.ndarray) and listing.time.dtype == np.int64
    assert listing.listed == 4


def test_the_cli_writes_only_when_asked(repos, lenient, monkeypatch):
    repo, _ = repos
    calls = []
    monkeypatch.setattr(ledger, "source_store", object)
    monkeypatch.setattr(ledger, "run", lambda *a, **k: calls.append("run") or 0)
    monkeypatch.setattr(ledger, "verify", lambda *a, **k: calls.append("verify") or {})
    monkeypatch.setattr(ledger, "sample_months", lambda *a, **k: [])
    ledger.main(["--verify", "1"])
    assert calls == ["verify"]
    ledger.main(["--start", "2015-05", "--end", "2015-06"])
    assert calls == ["verify", "run"]


def test_a_reconcile_that_loses_a_race_writes_nothing_and_reruns(repos, lenient, monkeypatch):
    repo, late = repos
    lister = Lister()
    _run(repo, "2015-05", "2015-06", lister)
    lister.listings[dt.date(2015, 6, 10)] = [_obj("2015/06/10/KTLX/KTLX20150610_120000_V06")]
    zarr.open_group(late.writable_session("main").store, mode="w")
    real = ledger._commit

    def racing(session, message):
        other = late.writable_session("main")
        zarr.open_group(other.store, mode="a").attrs["racer"] = True
        other.commit("a concurrent writer")
        return real(session, message)

    monkeypatch.setattr(ledger, "_commit", racing)
    today = dt.date(2015, 7, 5)
    out = ledger.catch_up(repo, late, 1, store=object(), lister=lister, today=today)
    assert out["late"] == {"2015-06": None}
    assert ledger.select(late, "2015-06-01", "2015-07-01").empty
    monkeypatch.setattr(ledger, "_commit", real)
    out = ledger.catch_up(repo, late, 1, store=object(), lister=lister, today=today)
    assert out["late"] == {"2015-06": 1}


def test_irregular_reads_only_the_asked_days(repos, lenient):
    repo, _ = repos
    _run(repo, "2015-05", "2015-06", Lister())
    every = ledger.irregular(repo)
    june = ledger.irregular(repo, days=(dt.date(2015, 6, 1), dt.date(2015, 6, 30)))
    may = ledger.irregular(repo, days=(dt.date(2015, 5, 1), dt.date(2015, 5, 31)))
    one = ledger.irregular(repo, days=(dt.date(2015, 6, 1), dt.date(2015, 6, 1)))
    assert len(june) == len(every) > len(one) > 0 and may.empty
    assert all(d == dt.date(2015, 6, 1) for d in one["prefix_day"])


def test_the_dagster_definitions_load_the_nexrad_assets():
    from dags.loader import build_definitions

    keys = {k.to_user_string() for a in build_definitions().assets for k in a.keys}
    assert {"precipradar/nexrad_level2_ledger", "precipradar/nexrad_level2_sweeps"} <= keys
