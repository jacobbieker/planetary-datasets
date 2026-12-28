"""Padding the arrays a partial append left short, and flagging the steps they miss."""

from __future__ import annotations

import json

import icechunk
import numpy as np
import pytest
import zarr

from planetary_datasets.common.densify import axis_problems
from planetary_datasets.common.pad_incomplete import PadError, pad_incomplete_axis
from planetary_datasets.common.store import record_revision

X = 2


def _array(root, name, rows, value, fill=np.nan, **attrs):
    array = root.create_array(
        name,
        shape=(rows, X),
        chunks=(1, X),
        dtype="float32",
        fill_value=fill,
        dimension_names=("time", "x"),
    )
    array[:] = value + np.arange(rows * X, dtype="float32").reshape(rows, X)
    array.attrs.update(attrs)
    return array


def _grow(root, name, add, value):
    array = root[name]
    start = array.shape[0]
    array.resize((start + add, X))
    array[start:] = value + np.arange(add * X, dtype="float32").reshape(add, X)


def _time(root, steps):
    t = root["time"]
    start = t.shape[0]
    t.resize((start + steps,))
    t[start:] = np.arange(start, start + steps)


def build(path) -> icechunk.Repository:
    """Four commits of two steps.

    ``stops`` misses the last append, ``late`` starts at step 4, and ``new_name`` was moved
    from ``old_name`` after the fact.
    """
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    root.create_array("time", shape=(2,), chunks=(1,), dtype="int64", dimension_names=("time",))
    root["time"][:] = [0, 1]
    _array(root, "full", 2, 0)
    _array(root, "stops", 2, 100)
    _array(root, "old_name", 2, 300)
    session.commit("first")
    for commit in range(1, 4):
        session = repo.writable_session("main")
        root = zarr.open_group(session.store, mode="r+", zarr_format=3)
        _time(root, 2)
        _grow(root, "full", 2, 10 * commit)
        _grow(root, "old_name", 2, 300 + 10 * commit)
        if commit < 3:
            _grow(root, "stops", 2, 100 + 10 * commit)
        if commit == 2:
            _array(root, "late", 2, 500).resize((2, X))  # first written by the 3rd commit
        session.commit(f"append {commit}")
    rearrange = repo.rearrange_session("main")
    rearrange.move("/old_name", "/new_name")
    rearrange.commit("naming")
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+", zarr_format=3)["new_name"].attrs["source_name"] = (
        "old_name"
    )
    session.commit("source name")
    return repo


def test_pads_and_flags(tmp_path):
    """Short arrays are padded at their true steps and the missing steps flagged."""
    repo = build(tmp_path / "s")
    assert any("differ" in p for p in axis_problems(repo))
    session, summary = pad_incomplete_axis(repo)
    assert summary["short"] == {"stops": 6, "late": 2}
    assert summary["late"] == {"late": 4}
    root = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    assert axis_problems(repo) == []
    assert root["stops"].shape[0] == root["late"].shape[0] == 8
    assert np.isnan(root["stops"][6:]).all() and not np.isnan(root["stops"][:6]).any()
    assert root["stops"][5, 0] == 120 + 2  # the real rows stay at their steps
    assert np.isnan(root["late"][:4]).all()
    assert root["late"][4, 0] == 500
    assert root["complete"][:].tolist() == [True] * 6 + [False] * 2
    revisions = json.loads(root.attrs["revisions"])
    assert "padded 2 array(s)" in revisions[-1]["change"]
    assert summary["snapshot"] in revisions[-1]["change"]


def test_dry_run_commits_nothing(tmp_path):
    """A dry run writes no commit."""
    repo = build(tmp_path / "s")
    tip = repo.lookup_branch("main")
    pad_incomplete_axis(repo, commit=False)
    assert repo.lookup_branch("main") == tip


def test_dense_store_is_left_alone(tmp_path):
    """A store already dense is not committed again."""
    repo = build(tmp_path / "s")
    pad_incomplete_axis(repo)
    tip = repo.lookup_branch("main")
    session, summary = pad_incomplete_axis(repo)
    assert not summary["padded"] and repo.lookup_branch("main") == tip


def test_fill_that_hides_absence_is_refused(tmp_path):
    """A fill value real data can take is refused."""
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "s")))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    root.create_array("time", shape=(3,), chunks=(1,), dtype="int64", dimension_names=("time",))
    _array(root, "short", 2, 0, fill=0.0)
    session.commit("x")
    with pytest.raises(PadError, match="fill value"):
        pad_incomplete_axis(repo)


def test_record_revision_extends_text_revisions(tmp_path):
    """A revisions attribute kept as JSON text is extended, not mangled."""
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "s")))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    root.attrs["revisions"] = json.dumps([{"action": "first"}])
    session.commit("x")
    record_revision(repo, "second")
    stored = zarr.open_group(repo.readonly_session("main").store, mode="r").attrs["revisions"]
    assert [r.get("action") or r["change"] for r in json.loads(stored)] == ["first", "second"]
