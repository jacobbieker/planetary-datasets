"""The unindexed row dimension of point stores: new stores, migration and appends after it.

Each test builds a small store under ``ICECHUNK_LOCAL_PATH`` (``local_config``) the way the
old writers did -- rows along an indexed ``time`` dimension -- or the way the current ones
do, and opens it with plain xarray as a reader would.
"""

from __future__ import annotations

import importlib.util
import pathlib
import sys

import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr
from icechunk.xarray import to_icechunk

from planetary_datasets.common import row_dim
from planetary_datasets.common.row_dim import (
    ROW_DIM,
    MigrationError,
    migrate,
    plan_unindex,
    stored_row_dim,
    to_row_dim,
)
from planetary_datasets.common.store import build_encoding
from planetary_datasets.providers.observations import _points
from planetary_datasets.providers.observations._points import (
    append_point_observations,
    stored_windows,
)

PREFIX = "bkr/obs/test_rows.icechunk"


def rows(start: str, n: int, offset: int = 0) -> xr.Dataset:
    """Point rows along ``time``, with repeated times, a string, a 2-D variable and a coord."""
    times = pd.Timestamp(start) + pd.to_timedelta(np.arange(n) // 2 * 60, unit="s")
    values = np.arange(offset, offset + n, dtype="float32")
    return xr.Dataset(
        {
            "temperature": ("time", values),
            "station": ("time", np.array([f"S{i % 3}" for i in range(n)], dtype=object)),
            "spectrum": (("time", "channel"), np.outer(values, np.ones(4, "float32"))),
        },
        coords={"time": times.values, "latitude": ("time", np.linspace(-10, 10, n))},
    )


def legacy_store(config, ds: xr.Dataset, prefix: str = PREFIX, group: str | None = None):
    """A store written the old way: rows along ``time``, ``time`` a dimension coordinate."""
    repo = config.icechunk_repo(prefix)
    session = repo.writable_session("main")
    to_icechunk(ds, session, group=group, encoding=build_encoding(ds), mode="a")
    session.commit("legacy write")
    return repo


def open_main(repo, **kwargs) -> xr.Dataset:
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False, **kwargs)


def test_to_row_dim_keeps_time_as_an_unindexed_coordinate():
    out = to_row_dim(rows("2020-01-01", 6))
    assert out.sizes[ROW_DIM] == 6 and "time" not in out.dims
    assert "time" in out.coords and not out.indexes
    assert out["spectrum"].dims == (ROW_DIM, "channel")
    assert to_row_dim(out) is out


def test_a_new_point_store_keeps_an_indexed_time_unless_asked(local_config):
    repo = local_config.icechunk_repo(PREFIX)
    assert append_point_observations(repo, rows("2020-01-01", 6))
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert stored_row_dim(group) == "time"


def test_a_new_point_store_gets_the_unindexed_dimension(local_config):
    repo = local_config.icechunk_repo(PREFIX)
    assert append_point_observations(repo, rows("2020-01-01", 6), row_dim=ROW_DIM)
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert stored_row_dim(group) == ROW_DIM
    ds = open_main(repo)
    assert dict(ds.sizes) == {ROW_DIM: 6, "channel": 4}
    assert "time" in ds.coords and not ds.indexes
    assert append_point_observations(repo, rows("2020-01-02", 4, offset=6))
    ds = open_main(repo)
    np.testing.assert_array_equal(ds["temperature"].values, np.arange(10, dtype="float32"))
    assert ds["time"].values[-1] == np.datetime64("2020-01-02T00:01")


def test_a_legacy_store_keeps_appending_along_time(local_config):
    repo = legacy_store(local_config, rows("2020-01-01", 6))
    assert append_point_observations(repo, rows("2020-01-02", 4, offset=6))
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert stored_row_dim(group) == "time"
    assert group["temperature"].shape == (10,)


def test_migration_is_metadata_only_and_the_store_opens_without_an_index(local_config):
    before = rows("2020-01-01", 6)
    repo = legacy_store(local_config, before)
    assert "time" in open_main(repo).indexes

    result = migrate(repo)
    assert result.snapshot is not None
    assert set(result.plan.dims) == {"time", "temperature", "station", "spectrum", "latitude"}
    # latitude is a coordinate already; time is the coordinate itself.
    assert set(result.plan.coordinates) == {"temperature", "station", "spectrum"}
    diff = repo.diff(from_snapshot_id=result.base, to_snapshot_id=result.snapshot)
    assert not diff.updated_chunks and not diff.new_arrays and not diff.deleted_arrays

    ds = open_main(repo)
    assert dict(ds.sizes) == {ROW_DIM: 6, "channel": 4}
    assert not ds.indexes
    assert {"time", "latitude"} <= set(ds.coords)
    assert set(ds.data_vars) == {"temperature", "station", "spectrum"}
    np.testing.assert_array_equal(ds["time"].values, before["time"].values)
    np.testing.assert_array_equal(ds["spectrum"].values, before["spectrum"].values)
    assert ds["station"].values.tolist() == before["station"].values.tolist()


def test_appends_after_migration_use_the_new_dimension(local_config):
    repo = legacy_store(local_config, rows("2020-01-01", 6))
    migrate(repo)
    assert append_point_observations(repo, rows("2020-01-02", 4, offset=6))
    ds = open_main(repo)
    assert dict(ds.sizes) == {ROW_DIM: 10, "channel": 4}
    np.testing.assert_array_equal(ds["temperature"].values, np.arange(10, dtype="float32"))
    expected = np.concatenate(
        [rows("2020-01-01", 6)["time"].values, rows("2020-01-02", 4)["time"].values]
    )
    np.testing.assert_array_equal(ds["time"].values, expected)
    assert ds["latitude"].values.shape == (10,)


def test_window_checks_read_the_time_array_whatever_its_dimension(local_config):
    repo = legacy_store(local_config, rows("2020-01-01", 6))
    windows = [
        (pd.Timestamp("2020-01-01T00:00"), pd.Timestamp("2020-01-01T01:00")),
        (pd.Timestamp("2020-01-02T00:00"), pd.Timestamp("2020-01-02T01:00")),
    ]
    assert stored_windows(repo, windows) == [True, False]
    migrate(repo)
    assert stored_windows(repo, windows) == [True, False]
    append_point_observations(repo, rows("2020-01-02", 4))
    assert stored_windows(repo, windows, block=3) == [True, True]


def test_a_dry_run_writes_nothing_and_a_second_migration_is_a_no_op(local_config):
    repo = legacy_store(local_config, rows("2020-01-01", 6))
    base = repo.lookup_branch("main")
    dry = migrate(repo, dry_run=True)
    assert dry.plan.dims and dry.snapshot is None
    assert repo.lookup_branch("main") == base
    migrate(repo)
    again = migrate(repo)
    assert again.snapshot is None and again.plan.already == ["/"]


def test_groups_are_migrated_and_open_as_a_datatree(local_config):
    repo = legacy_store(local_config, rows("2020-01-01", 6), group="a")
    session = repo.writable_session("main")
    to_icechunk(
        rows("2020-01-01", 3), session, group="b", encoding=build_encoding(rows("2020-01-01", 1))
    )
    session.commit("second group")
    result = migrate(repo)
    assert {p.split("/")[0] for p in result.plan.dims} == {"a", "b"}
    tree = xr.open_datatree(repo.readonly_session("main").store, engine="zarr", consolidated=False)
    for name, n in (("a", 6), ("b", 3)):
        node = tree[name].to_dataset(inherit=False)
        assert node.sizes[ROW_DIM] == n and not node.indexes


def test_a_group_already_using_the_new_dimension_is_refused():
    root = zarr.open_group(zarr.storage.MemoryStore(), mode="w", zarr_format=3)
    root.create_array("time", shape=(3,), dtype="int64", dimension_names=["time"])
    root.create_array("x", shape=(2,), dtype="float32", dimension_names=[ROW_DIM])
    with pytest.raises(ValueError, match="already has arrays"):
        plan_unindex(root)


def test_a_changed_value_stops_the_commit(local_config, monkeypatch):
    repo = legacy_store(local_config, rows("2020-01-01", 6))
    base = repo.lookup_branch("main")
    monkeypatch.setattr(row_dim, "_equal", lambda a, b: False)
    with pytest.raises(MigrationError, match="not committed"):
        migrate(repo)
    assert repo.lookup_branch("main") == base


def test_the_script_migrates_and_opens_the_store(local_config, monkeypatch):
    repo = legacy_store(local_config, rows("2020-01-01", 6))
    path = pathlib.Path(__file__).resolve().parents[1] / "scripts" / "unindex_store_rows.py"
    spec = importlib.util.spec_from_file_location("unindex_store_rows", path)
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    monkeypatch.setattr(sys, "argv", ["unindex_store_rows.py", PREFIX])
    assert script.main() == 0
    assert "time" in open_main(repo).indexes
    monkeypatch.setattr(sys, "argv", ["unindex_store_rows.py", PREFIX, "--apply"])
    assert script.main() == 0
    assert not open_main(repo).indexes


def test_window_markers_still_track_appends(local_config):
    repo = legacy_store(local_config, rows("2020-01-01", 6))
    migrate(repo)
    append_point_observations(repo, rows("2020-01-02", 4))
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    marker = _points._read_marker(group["time"])
    # The legacy write carried no marker, so none is invented for a store of unknown range.
    assert marker is None
