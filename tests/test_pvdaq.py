"""Offline tests for the PVDAQ loader: a tiny Hive-partitioned Parquet tree laid out like OEDI's."""

from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from helpers import read_store

from planetary_datasets.providers.observations import pvdaq


def write_rows(root, sid, times, metrics, name="a", bump=0.0, duplicate=False):
    """One parquet file per month of ``times`` x ``metrics`` for system ``sid``."""
    times = pd.DatetimeIndex(times)
    for (year, month), part in pd.Series(times, index=times).groupby([times.year, times.month]):
        d = root / "pvdata" / f"system_id={sid}" / f"year={year}" / f"month={month}"
        d.mkdir(parents=True, exist_ok=True)
        rows = [(ti, m, float(10 * m) + bump + k) for k, ti in enumerate(part) for m in metrics]
        if duplicate:
            rows.append((part.iloc[0], metrics[0], 99.0))  # repeated timestamp: last row wins
        pd.DataFrame(rows, columns=["measured_on", "metric_id", "value"]).to_parquet(
            d / f"{name}.parquet"
        )


def make_tables(root, sites=((10, "39.7", "-105.2"), (11, "46.6", "-68.0"))):
    (root / "metrics").mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "system_id": [10, 10, 11],
            "metric_id": [1, 2, 3],
            "sensor_name": ["ac_power", "dc_power", "ac_power"],
            "common_name": ["AC power", "DC power", "AC power"],
            "raw_units": ["W"] * 3,
            "units": ["W"] * 3,
            "aggregation_type": ["avg"] * 3,
            "standard_name": ["ac_power__1", "dc_power__2", "ac_power__3"],
        }
    ).to_parquet(root / "metrics" / "m.parquet")
    for name in pvdaq.TABLES:
        (root / name).mkdir(exist_ok=True)
        pd.DataFrame(
            {
                "system_id": [s[0] for s in sites],
                "site_id": [1, 2],
                "public_name": ["A", "B"],
                "latitude": [s[1] for s in sites],
                "longitude": [s[2] for s in sites],
            }
        ).to_parquet(root / name / "p.parquet")


def make_tree(root):
    t = pd.date_range("2020-06-01 10:00", periods=4, freq="5min")
    for sid, metrics in ((10, (1, 2)), (11, (3,))):
        write_rows(root, sid, t, metrics, duplicate=True)
    make_tables(root)


def open_group(repo, sid=10):
    store = repo.readonly_session("main").store
    return xr.open_zarr(store, group=f"system_{sid}", consolidated=False)


def messages(repo):
    return [a.message for a in repo.ancestry(branch="main")]


@pytest.fixture
def repo(local_config):
    from planetary_datasets.config import get_config

    return get_config().icechunk_repo(pvdaq.STORE_PREFIX)


def test_run_pivots_per_system_and_is_resumable(tmp_path, repo):
    import zarr

    root = tmp_path / "pvdaq"
    make_tree(root)
    assert pvdaq.system_ids(str(root)) == [10, 11]
    assert pvdaq.run(repo, root=str(root)) == 2
    assert pvdaq.run(repo, root=str(root)) == 0
    store = repo.readonly_session("main").store
    g = open_group(repo)
    assert g.sizes["time"] == 4 and set(g.data_vars) == {"ac_power__1", "dc_power__2"}
    assert float(g.ac_power__1[0]) == 99.0 and float(g.dc_power__2[1]) == 21.0
    assert g.ac_power__1.attrs["units"] == "W" and g.attrs["license"] == "CC BY 4.0"
    assert "public_name" in g.attrs["system"]
    assert zarr.open_group(store, mode="r").attrs["license"] == "CC BY 4.0"
    assert read_store(repo).attrs["license"] == "CC BY 4.0"


def test_pivot_names_unknown_metric():
    long = pd.DataFrame(
        {"measured_on": pd.to_datetime(["2020-01-01"]), "metric_id": [7], "value": [1.0]}
    )
    ds = pvdaq.pivot(long, pd.DataFrame({"metric_id": [], "standard_name": []}))
    assert list(ds.data_vars) == ["metric__7"]


def test_variable_names_must_be_unique():
    metrics = pd.DataFrame({"metric_id": [1, 2], "standard_name": ["same", "same"]})
    with pytest.raises(ValueError, match="not unique"):
        pvdaq.variable_names([1, 2], metrics)


def test_rerun_with_new_data_appends_in_a_new_commit(tmp_path, repo):
    root = tmp_path / "pvdaq"
    make_tree(root)
    pvdaq.run(repo, [10], root=str(root))
    before = len(messages(repo))
    more = pd.date_range("2020-06-01 10:20", periods=3, freq="5min")
    write_rows(root, 10, more, (1, 2), name="b")
    assert pvdaq.run(repo, [10], root=str(root)) == 1
    g = open_group(repo)
    assert g.sizes["time"] == 7
    assert g.time.to_index().is_monotonic_increasing and g.time.to_index().is_unique
    assert len(messages(repo)) > before
    assert pvdaq.run(repo, [10], root=str(root)) == 0
    assert "revisions" not in g.attrs


def test_revision_is_a_new_commit_with_attrs_and_history(tmp_path, repo):
    root = tmp_path / "pvdaq"
    make_tree(root)
    pvdaq.run(repo, [10], root=str(root))
    old = repo.lookup_branch("main")
    t = pd.date_range("2020-06-01 10:00", periods=4, freq="5min")
    write_rows(root, 10, t, (1, 2), name="a", bump=5.0)  # same times, changed values
    assert pvdaq.run(repo, [10], root=str(root)) == 1
    g = open_group(repo)
    assert g.sizes["time"] == 4
    assert float(g.dc_power__2[1]) == 26.0 and float(g.ac_power__1[1]) == 16.0
    log = json.loads(g.attrs["revisions"])
    assert {r["variable"] for r in log} == {"ac_power__1", "dc_power__2"}
    row = next(r for r in log if r["variable"] == "dc_power__2")
    assert row["count"] == 4 and row["first"].startswith("2020-06-01 10:00") and "at" in row
    assert g.attrs["revisions_total"] == 8
    assert any("revised" in m for m in messages(repo)[:2])
    previous = xr.open_zarr(
        repo.readonly_session(snapshot_id=old).store, group="system_10", consolidated=False
    )
    assert float(previous.dc_power__2[1]) == 21.0
    # Re-running the same data revises nothing further.
    assert pvdaq.run(repo, [10], root=str(root)) == 0


def test_revisions_attr_is_capped_and_total_kept(tmp_path, repo, monkeypatch):
    monkeypatch.setattr(pvdaq, "REVISIONS_KEPT", 3)
    root = tmp_path / "pvdaq"
    make_tree(root)
    pvdaq.run(repo, [10], root=str(root))
    t = pd.date_range("2020-06-01 10:00", periods=4, freq="5min")
    for bump in (1.0, 2.0):
        write_rows(root, 10, t, (1, 2), bump=bump)
        pvdaq.run(repo, [10], root=str(root))
    attrs = open_group(repo).attrs
    assert len(json.loads(attrs["revisions"])) == 3
    assert attrs["revisions_total"] == 16


def test_nan_upstream_never_overwrites(tmp_path, repo):
    root = tmp_path / "pvdaq"
    make_tree(root)
    pvdaq.run(repo, [10], root=str(root))
    long = pd.DataFrame(
        {
            "measured_on": pd.to_datetime(["2020-06-01 10:00"]),
            "metric_id": [2],
            "value": [np.nan],
        }
    )
    ds = pvdaq.pivot(long, pd.DataFrame({"metric_id": [2], "standard_name": ["dc_power__2"]}))
    assert pvdaq._revise(repo, "system_10", ds, "x") == 0


def test_time_utc_is_nat_on_dst_edges():
    # US Pacific: 2021-03-14 02:00 does not exist, 2021-11-07 01:00-02:00 happens twice.
    local = np.array(
        [
            "2021-03-14 01:30",
            "2021-03-14 02:30",  # non-existent
            "2021-03-14 03:00",
            "2021-11-07 00:30",
            "2021-11-07 01:30",  # ambiguous
            "2021-11-07 02:00",
        ],
        dtype="datetime64[ns]",
    )
    utc, ambiguous, nonexistent = pvdaq.utc_times(local, "America/Los_Angeles")
    assert (ambiguous, nonexistent) == (1, 1) and len(utc) == len(local)  # nothing dropped
    assert np.isnat(utc[1]) and np.isnat(utc[4]) and np.isnat(utc).sum() == 2
    assert str(utc[0]) == "2021-03-14T09:30:00.000000000"  # PST, UTC-8
    assert str(utc[2]) == "2021-03-14T10:00:00.000000000"  # PDT, UTC-7
    assert str(utc[3]) == "2021-11-07T07:30:00.000000000"  # PDT
    assert str(utc[5]) == "2021-11-07T10:00:00.000000000"  # PST


def test_arizona_has_no_dst():
    assert pvdaq.lookup_timezone(33.45, -112.07) == "America/Phoenix"
    local = np.array(["2021-03-14 02:30", "2021-07-01 12:00", "2021-11-07 01:30"], "M8[ns]")
    utc, ambiguous, nonexistent = pvdaq.utc_times(local, "America/Phoenix")
    assert (ambiguous, nonexistent) == (0, 0)
    assert (utc - local == np.timedelta64(7, "h")).all()


def test_time_utc_round_trips_nat_through_the_store(tmp_path, repo):
    root = tmp_path / "pvdaq"
    make_tables(root, sites=((10, "36.1", "-115.1"), (11, "46.6", "-68.0")))
    write_rows(root, 10, pd.date_range("2021-03-14 01:00", periods=6, freq="30min"), (1,))
    write_rows(root, 10, pd.date_range("2021-11-07 00:30", periods=6, freq="30min"), (1,))
    pvdaq.run(repo, [10], root=str(root))
    g = open_group(repo).load()
    assert g.attrs["source_timezone"] == "America/Los_Angeles"
    assert g.attrs["timezone_method"] == "timezonefinder(lat,lon)"
    assert "DST" in g.attrs["time_convention"]
    assert g.attrs["ambiguous_local_times"] == 2 and g.attrs["nonexistent_local_times"] == 2
    assert g.sizes["time"] == 12 and "time_utc" in g.coords and g.time_utc.dims == ("time",)
    assert int(np.isnat(g.time_utc.values).sum()) == 4
    assert str(g.time.values[0]) == "2021-03-14T01:00:00.000000000"  # as published
    assert str(g.time_utc.values[0]) == "2021-03-14T09:00:00.000000000"
    assert g.time.to_index().is_unique and g.time.to_index().is_monotonic_increasing


def test_timezone_override_and_lookup():
    assert pvdaq.lookup_timezone(36.2, -115.2) == "America/Los_Angeles"
    assert pvdaq.lookup_timezone(39.7, -105.2) == "America/Denver"
    assert pvdaq.lookup_timezone(30.0, -90.1) == "America/Chicago"
    tables = {
        "site": pd.DataFrame({"system_id": [10], "latitude": ["39.7"], "longitude": ["-105.2"]})
    }
    assert pvdaq.system_timezone(10, tables)[:2] == ("America/Denver", pvdaq.TIMEZONE_METHOD)
    assert pvdaq.system_timezone(10, tables, {10: "America/Phoenix"})[:2] == (
        "America/Phoenix",
        "caller override",
    )


def test_add_time_utc_to_a_stored_group(tmp_path, repo):
    root = tmp_path / "pvdaq"
    make_tree(root)
    # No usable coordinates: the group is written without time_utc.
    make_tables(root, sites=((10, "x", "y"), (11, "x", "y")))
    pvdaq.run(repo, [10], root=str(root))
    before = open_group(repo)
    assert "time_utc" not in before.coords and "source_timezone" not in before.attrs
    snapshot = repo.lookup_branch("main")
    assert pvdaq.add_time_utc(repo, "system_10", "America/Denver")
    assert not pvdaq.add_time_utc(repo, "system_10", "America/Denver")
    g = open_group(repo)
    assert "time_utc" in g.coords and set(g.data_vars) == set(before.data_vars)
    assert (g.time_utc.values - g.time.values == np.timedelta64(6, "h")).all()  # MDT
    assert g.attrs["source_timezone"] == "America/Denver"
    np.testing.assert_array_equal(g.time.values, before.time.values)
    np.testing.assert_array_equal(g.dc_power__2.values, before.dc_power__2.values)
    assert repo.lookup_branch("main") != snapshot
    # The next run appends to the group with the new coordinate without a variable mismatch.
    write_rows(root, 10, pd.date_range("2020-06-01 10:20", periods=2, freq="5min"), (1, 2), "b")
    make_tables(root)
    assert pvdaq.run(repo, [10], root=str(root)) == 1
    g = open_group(repo)
    assert g.sizes["time"] == 6 and not np.isnat(g.time_utc.values).any()


def test_large_system_is_written_in_chunks(tmp_path, repo, monkeypatch):
    root = tmp_path / "pvdaq"
    make_tables(root)
    t = pd.date_range("2020-01-01", "2020-04-30 23:55", freq="5min")
    write_rows(root, 10, t, (1, 2))
    monkeypatch.setattr(pvdaq, "CHUNK_STEPS", 5000)
    sizes = [len(c) for c in pvdaq.read_system(10, str(root))]
    assert len(sizes) == 4 and max(sizes) < 2 * len(t) // 3  # one month partition at a time
    assert pvdaq.run(repo, [10], root=str(root)) == 1
    g = open_group(repo)
    assert g.sizes["time"] == len(t)
    assert g.time.to_index().is_monotonic_increasing and g.time.to_index().is_unique
    assert g.ac_power__1.dtype == np.float32


def test_missing_fragment_is_counted_and_not_silent(tmp_path, repo, monkeypatch):
    root = tmp_path / "pvdaq"
    make_tables(root)
    write_rows(root, 10, pd.date_range("2020-06-01", periods=3, freq="5min"), (1, 2))
    write_rows(root, 10, pd.date_range("2020-07-01", periods=3, freq="5min"), (1, 2))
    real = pvdaq.retried

    def gone(fn, uri):
        return None if "month=7" in uri else real(fn, uri)

    monkeypatch.setattr(pvdaq, "retried", gone)
    assert pvdaq.run(repo, [10], root=str(root)) == 1
    g = open_group(repo)
    assert g.sizes["time"] == 3 and g.attrs["missing_fragments"] == 1
    monkeypatch.setattr(pvdaq, "retried", real)
    assert pvdaq.run(repo, [10], root=str(root)) == 1
    g = open_group(repo)
    assert g.sizes["time"] == 6 and g.attrs["missing_fragments"] == 0


def test_system_ids_raises_when_listing_is_missing(monkeypatch):
    monkeypatch.setattr(pvdaq, "retried", lambda fn, uri: None)
    with pytest.raises(FileNotFoundError):
        pvdaq.system_ids("nowhere")
