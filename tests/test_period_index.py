"""Period appends that finish a partial period in order."""

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.common import period_index as pi
from planetary_datasets.config import get_config


def _rows(ids, seconds):
    import xarray as xr

    base = np.datetime64("2026-12-01T00:00:00", "ns")
    return xr.Dataset(
        {"scene": ("time", np.array(ids, dtype="<U8"))},
        coords={"time": base + np.array(seconds, dtype="timedelta64[s]")},
    )


@pytest.fixture
def repo(tmp_path, monkeypatch):
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "store"))
    return get_config().icechunk_repo("bkr/obs/test_period.icechunk")


def test_partial_period_is_completed_in_order(repo):
    end = pd.Timestamp("2027-01-01")
    early = pd.Timestamp("2026-12-10")
    assert (
        pi.append_period(repo, _rows(["a", "b"], [10, 20]), "2026-12", end, "scene", "m", now=early)
        == 2
    )
    assert pi.read_ledger(repo)["2026-12"]["complete"] is False
    # same period again: a, b are known, c is new and newer, z is new but older than b
    again = _rows(["a", "b", "c", "z"], [10, 20, 30, 15])
    again = again.sortby("time")
    assert pi.append_period(repo, again, "2026-12", end, "scene", "m", now=early) == 1
    done = pi.append_period(
        repo,
        _rows(["a", "b", "c", "d"], [10, 20, 30, 40]),
        "2026-12",
        end,
        "scene",
        "m",
        now=pd.Timestamp("2027-01-10"),
    )
    assert done == 1
    entry = pi.read_ledger(repo)["2026-12"]
    assert entry == {"rows": 4, "complete": True, "late": 1, "late_ids": ["z"]}
    assert pi.append_period(repo, _rows(["e"], [50]), "2026-12", end, "scene", "m") == 0
    import zarr

    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert group["scene"][:].tolist() == ["a", "b", "c", "d"]
    assert (np.diff(group["time"][:]) >= 0).all()


def test_naive_and_aware_timestamps():
    aware = pd.to_datetime(["2026-12-01T00:00:00+00:00"])
    naive = pd.to_datetime(["2026-12-01T00:00:00"])
    assert pi.to_naive_utc(aware)[0] == pi.to_naive_utc(naive)[0] == pd.Timestamp("2026-12-01")


def test_a_period_written_before_the_ledger_is_adopted_not_duplicated(repo):
    from planetary_datasets.providers.observations._points import append_point_observations

    start, end = pd.Timestamp("2026-12-01"), pd.Timestamp("2027-01-01")
    append_point_observations(repo, _rows(["a", "b"], [10, 20]), message="legacy")
    assert pi.read_ledger(repo) == {}
    added = pi.append_period(
        repo,
        _rows(["a", "b", "c"], [10, 20, 30]),
        "2026-12",
        end,
        "scene",
        "m",
        period_start=start,
        now=pd.Timestamp("2026-12-15"),
    )
    assert added == 1 and pi.read_ledger(repo)["2026-12"]["rows"] == 3


def test_late_items_are_not_counted_again_on_a_rerun(repo):
    end, live = pd.Timestamp("2027-01-01"), pd.Timestamp("2026-12-15")
    pi.append_period(repo, _rows(["a", "b"], [10, 20]), "2026-12", end, "scene", "m", now=live)
    again = _rows(["z", "a", "b"], [5, 10, 20])
    for _ in range(3):
        pi.append_period(repo, again, "2026-12", end, "scene", "m", now=live)
    assert pi.read_ledger(repo)["2026-12"]["late"] == 1


def test_a_crash_between_data_and_ledger_is_caught_up_without_duplicates(repo):
    from planetary_datasets.providers.observations._points import append_point_observations

    end = pd.Timestamp("2027-01-01")
    append_point_observations(repo, _rows(["a", "b"], [10, 20]), message="data only")
    assert pi.read_ledger(repo) == {}
    added = pi.append_period(
        repo,
        _rows(["a", "b", "c"], [10, 20, 30]),
        "2026-12",
        end,
        "scene",
        "m",
        now=pd.Timestamp("2026-12-15"),
    )
    assert added == 1 and pi.read_ledger(repo)["2026-12"]["rows"] == 3


def test_empty_periods_are_recorded(repo):
    end = pd.Timestamp("2026-12-02")
    pi.record_empty(repo, "2026-12-01", end, now=pd.Timestamp("2026-12-01 12:00"))
    assert pi.read_ledger(repo)["2026-12-01"]["complete"] is False
    pi.record_empty(repo, "2026-12-01", end, now=pd.Timestamp("2026-12-20"))
    assert pi.read_ledger(repo)["2026-12-01"]["complete"] is True
    assert pi.append_period(repo, _rows(["a"], [10]), "2026-12-01", end, "scene", "m") == 0


def test_first_rows_after_empty_periods_keep_root_attrs(repo):
    import zarr

    from planetary_datasets.providers.observations._points import append_point_observations

    end = pd.Timestamp("2026-12-01")
    pi.record_empty(repo, "2026-11-30", end, now=pd.Timestamp("2026-12-20"))
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+").attrs["revisions"] = [{"note": "kept"}]
    session.commit("revision")
    assert append_point_observations(repo, _rows(["a", "b"], [10, 20]))
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert set(root.attrs["periods"]) >= {"2026-11-30"}
    assert root.attrs["revisions"] == [{"note": "kept"}]
    assert root["time"].shape == (2,)


def test_store_with_arrays_but_no_time_still_refuses(repo):
    import zarr

    from planetary_datasets.providers.observations._points import append_point_observations

    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="a").create_array("other", shape=(3,), dtype="f8")
    session.commit("array")
    with pytest.raises(Exception):  # noqa: B017,PT011
        append_point_observations(repo, _rows(["a"], [10]))
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert "time" not in root and root["other"].shape == (3,)


def test_late_rows_raise_when_asked_and_are_counted_otherwise(local_config):
    import numpy as np
    import xarray as xr

    from planetary_datasets.common.period_index import append_period

    def rows(*names_and_days):
        names, days = zip(*names_and_days, strict=True)
        times = np.array([f"2026-12-{d:02d}T00:00:00" for d in days], "datetime64[ns]")
        return xr.Dataset({"scene_id": ("time", np.array(names))}, coords={"time": times})

    repo = local_config.icechunk_repo("test/late.icechunk")
    end, first = pd.Timestamp("2027-01-01"), pd.Timestamp("2026-12-01")
    now = pd.Timestamp("2026-12-15")
    args = ("2026-12", end, "scene_id", "m")
    assert append_period(repo, rows(("b", 10)), *args, period_start=first, now=now) == 1
    older = rows(("a", 2), ("b", 10))
    with pytest.raises(ValueError, match="older than the store's newest row"):
        append_period(repo, older, *args, period_start=first, now=now, late="raise")
    assert append_period(repo, older, *args, period_start=first, now=now) == 0


def test_append_late_adds_only_unknown_rows_and_notes_the_revision(repo, tmp_path, monkeypatch):
    late = get_config().icechunk_repo("bkr/obs/test_period_late.icechunk")
    start, end = pd.Timestamp("2026-12-01"), pd.Timestamp("2027-01-01")
    now = pd.Timestamp("2027-01-10")
    pi.append_period(repo, _rows(["a", "b"], [10, 20]), "2026-12", end, "scene", "m", now=now)
    seen = _rows(["a", "b", "z"], [10, 20, 5])
    assert pi.append_late(repo, late, seen, "2026-12", start, end, "scene", "m", now=now) == 1
    assert pi.append_late(repo, late, seen, "2026-12", start, end, "scene", "m", now=now) == 0
    entry = pi.read_ledger(repo)["2026-12"]
    assert entry["rows"] == 2 and entry["revisions_total"] == 1
    assert entry["revisions"] == [{"at": str(now), "added": 1}]
    assert pi.stored_id_set(late, "scene") == {"z"}
