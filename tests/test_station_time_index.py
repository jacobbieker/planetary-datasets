"""Offline tests for the station-time window index: sources are small synthetic tables."""

from __future__ import annotations

import icechunk
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import zarr

from planetary_datasets.providers.observations.station_time_index import (
    StationTimeIndexProvider,
    day_table,
    merge_runs,
    open_window,
    runs_of,
)

DAY = 86_400


def asos_year(root, year, stations=("AAA", "BBB", "CCC"), hours=range(0, 48, 6), unsorted=False):
    """A year file ordered by station then time, as dynamical.org writes it."""
    rows = []
    for station in stations:
        times = [pd.Timestamp(f"{year}-03-01") + pd.Timedelta(hours=h) for h in hours]
        if unsorted and station == "BBB":
            times = times[::-1]
        rows += [(station, t) for t in times]
    table = pa.table(
        {
            "station": pa.array([r[0] for r in rows], pa.large_string()),
            "valid": pa.array([r[1] for r in rows], pa.timestamp("us", tz="UTC")),
        }
    )
    path = root / f"year={year}"
    path.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path / "data.parquet", row_group_size=7)
    (root / "_stations").mkdir(exist_ok=True)
    meta = {
        "X": {
            "rows": [
                {"station": s, "latitude": 10.0 + i, "longitude": 20.0 + i}
                for i, s in enumerate(stations)
            ]
        }
    }
    (root / "_stations" / "v1.json").write_text(__import__("json").dumps(meta))
    return table


def test_runs_and_days():
    day = np.array([5, 5, 5, 6, 6, 5], "int32")
    station = np.array([0, 0, 1, 1, 1, 1], "int32")
    first, count, d, st = runs_of(day, station, 100)
    assert list(first) == [100, 102, 103, 105] and list(count) == [2, 1, 2, 1]
    first, count, d, st = merge_runs(*runs_of(np.array([1, 1, 1], "int32"), None, 0))
    assert list(count) == [3]
    order, days = day_table(*runs_of(day, station, 0), part=0, run_offset=0, stations=True)
    assert list(days["day"]) == [5, 6]
    assert list(days["day_rows"]) == [4, 2]
    assert list(days["day_stations"]) == [2, 1]
    assert list(days["day_run_start"]) == [0, 3]


def test_asos_index_and_window(local_config, tmp_path):
    root = tmp_path / "asos"
    table = asos_year(root, 2024)
    provider = StationTimeIndexProvider(sources=("asos",), asos_years=[2024], asos_root=str(root))
    assert provider.run_partition(pd.Timestamp("2024-06-01"))
    repo = provider.get_icechunk_repo()
    ranges = open_window("2024-03-01", "2024-03-02", "dynamical_asos", repo=repo)
    assert set(ranges["station_id"]) == {"AAA", "BBB", "CCC"}
    times = table.column("valid").to_pandas()
    stations = table.column("station").to_pylist()
    for r in ranges.itertuples():
        window = times.iloc[r.first_row : r.stop_row]
        assert (window >= pd.Timestamp("2024-03-01", tz="UTC")).all()
        assert (window < pd.Timestamp("2024-03-02", tz="UTC")).all()
        assert set(stations[r.first_row : r.stop_row]) == {r.station_id}
    assert ranges["row_count"].sum() == 12  # four of eight six-hourly readings, 3 stations
    both = open_window("2024-03-01", "2024-03-03", "dynamical_asos", repo=repo)
    assert both["row_count"].sum() == 24
    assert open_window("2024-03-05", "2024-03-06", "dynamical_asos", repo=repo).empty
    node = zarr.open_group(repo.readonly_session("main").store, path="dynamical_asos", mode="r")
    assert int(node["part_sorted"][0]) == 1
    assert list(node["station_id"][:]) == ["AAA", "BBB", "CCC"]
    # Nothing new: no work.
    assert not provider.run_partition(pd.Timestamp("2024-06-02"))


def test_asos_unsorted_time_is_recorded(local_config, tmp_path):
    root = tmp_path / "asos"
    asos_year(root, 2023, unsorted=True)
    provider = StationTimeIndexProvider(sources=("asos",), asos_years=[2023], asos_root=str(root))
    provider.run_partition(pd.Timestamp("2024-06-01"))
    node = zarr.open_group(
        provider.get_icechunk_repo().readonly_session("main").store,
        path="dynamical_asos",
        mode="r",
    )
    assert int(node["part_sorted"][0]) == 0 and int(node["part_violations"][0]) > 0


def test_changed_year_file_is_a_new_version(local_config, tmp_path):
    root = tmp_path / "asos"
    asos_year(root, 2024, hours=range(0, 24, 6))
    provider = StationTimeIndexProvider(sources=("asos",), asos_years=[2024], asos_root=str(root))
    provider.run_partition(pd.Timestamp("2024-06-01"))
    asos_year(root, 2024, hours=range(0, 48, 6), stations=("AAA", "BBB", "CCC", "DDD"))
    provider = StationTimeIndexProvider(sources=("asos",), asos_years=[2024], asos_root=str(root))
    assert provider.run_partition(pd.Timestamp("2024-06-02"))
    repo = provider.get_icechunk_repo()
    ranges = open_window("2024-03-01", "2024-03-03", "dynamical_asos", repo=repo)
    assert ranges["part"].nunique() == 1 and ranges["part"].iloc[0].startswith("2024@")
    assert ranges["row_count"].sum() == 4 * 8
    assert ranges["station_id"].nunique() == 4


def test_wis2_index_is_incremental(local_config, tmp_path):
    storage = icechunk.local_filesystem_storage(str(tmp_path / "wis2"))
    source = icechunk.Repository.create(storage)

    def append(times, ids):
        session = source.writable_session("main")
        group = zarr.open_group(session.store, mode="a").require_group("land/reports")
        if "time" not in group:
            group.create_array("time", shape=(0,), dtype="int64", chunks=(5,))
            group["time"].attrs["units"] = "nanoseconds since 1970-01-01"
            group.create_array("station_id", shape=(0,), dtype="U8", chunks=(5,))
            group.create_array("latitude", shape=(0,), dtype="float32", chunks=(5,))
            group.create_array("longitude", shape=(0,), dtype="float32", chunks=(5,))
        n = group["time"].shape[0]
        for name, values in (
            ("time", np.asarray(times, "datetime64[ns]").astype("int64")),
            ("station_id", np.asarray(ids, "U8")),
            ("latitude", np.arange(len(ids), dtype="float32")),
            ("longitude", -np.arange(len(ids), dtype="float32")),
        ):
            group[name].resize((n + len(ids),))
            group[name][n:] = values
        session.commit("rows")

    day1 = pd.Timestamp("2026-12-01")
    t1 = [day1 + pd.Timedelta(hours=h) for h in (0, 1, 2, 3, 25, 26, 27, 24)]
    append(t1, ["a", "b", "a", "c", "a", "b", "a", "b"])
    provider = StationTimeIndexProvider(
        sources=("wis2",), wis2_groups_=["land/reports"], wis2_repo_=source
    )
    assert provider.run_partition(pd.Timestamp("2026-12-02"))
    repo = provider.get_icechunk_repo()
    ranges = open_window("2026-12-01", "2026-12-02", "wis2", "land/reports", repo=repo)
    assert list(ranges["first_row"]) == [0] and list(ranges["row_count"]) == [4]
    node = zarr.open_group(repo.readonly_session("main").store, path="wis2/land/reports", mode="r")
    assert int(node["part_violations"][0]) == 1  # the 24h reading arrived last: 27 -> 24
    assert not StationTimeIndexProvider(
        sources=("wis2",), wis2_groups_=["land/reports"], wis2_repo_=source
    ).run_partition(pd.Timestamp("2026-12-03"))

    append([day1 + pd.Timedelta(hours=h) for h in (48, 49, 28)], ["d", "a", "a"])
    provider = StationTimeIndexProvider(
        sources=("wis2",), wis2_groups_=["land/reports"], wis2_repo_=source
    )
    assert provider.run_partition(pd.Timestamp("2026-12-04"))
    day2 = open_window("2026-12-02", "2026-12-03", "wis2", "land/reports", repo=repo)
    times = np.asarray(
        source.readonly_session("main").store
        and zarr.open_group(source.readonly_session("main").store, mode="r")["land/reports/time"][:]
    ).astype("datetime64[ns]")
    covered = np.concatenate([np.arange(a, b) for a, b in zip(day2["first_row"], day2["stop_row"])])
    assert set(covered) >= {
        i
        for i, t in enumerate(times)
        if np.datetime64("2026-12-02") <= t < np.datetime64("2026-12-03")
    }
    assert set(day2["part"]) == {"rows:0-8", "rows:8-11"}
    stations = zarr.open_group(
        repo.readonly_session("main").store, path="wis2/land/reports", mode="r"
    )
    assert list(stations["station_id"][:]) == ["a", "b", "c", "d"]


def test_unknown_group_raises(local_config):
    repo = StationTimeIndexProvider().get_icechunk_repo()
    with pytest.raises(KeyError):
        open_window("2024-01-01", "2024-01-02", "wis2", "nothing", repo=repo)
