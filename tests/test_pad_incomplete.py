"""Padding the arrays a partial append left short, and flagging the steps they miss."""

from __future__ import annotations

import importlib.util
import json
import shutil
import sys
from pathlib import Path

import icechunk
import numpy as np
import pytest
import zarr

from planetary_datasets.common.densify import axis_problems
from planetary_datasets.common.pad_incomplete import PadError, pad_incomplete_axis
from planetary_datasets.common.store import record_revision

X = 2


def _array(root, name, rows, value, fill=np.nan, dtype="float32", chunks=1, **attrs):
    array = root.create_array(
        name,
        shape=(rows, X),
        chunks=(chunks, X),
        dtype=dtype,
        fill_value=fill,
        dimension_names=("time", "x"),
    )
    if rows:
        array[:] = (value + np.arange(rows * X)).reshape(rows, X).astype(dtype)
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

    ``stops_old`` (renamed ``stops`` after the fact) misses the last append, ``late`` starts at
    step 4, ``mid`` holds rows for steps 2-5 only (its offset is below its row count),
    ``gappy`` holds steps 0-3, skips step 4-5 and holds 6-7 (rows move while others stay), and
    ``old_name`` is a full-length array renamed ``new_name``.
    """
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    root.create_array("time", shape=(2,), chunks=(1,), dtype="int64", dimension_names=("time",))
    root["time"][:] = [0, 1]
    _array(root, "full", 2, 0)
    _array(root, "stops_old", 2, 100)
    _array(root, "old_name", 2, 300)
    _array(root, "gappy", 2, 700)
    session.commit("first")
    for commit in range(1, 4):
        session = repo.writable_session("main")
        root = zarr.open_group(session.store, mode="r+", zarr_format=3)
        _time(root, 2)
        _grow(root, "full", 2, 10 * commit)
        _grow(root, "old_name", 2, 300 + 10 * commit)
        if commit < 3:
            _grow(root, "stops_old", 2, 100 + 10 * commit)
        if commit != 2:
            _grow(root, "gappy", 2, 700 + 10 * commit)
        if commit == 1:
            _array(root, "mid", 2, 900)
        if commit == 2:
            _grow(root, "mid", 2, 910)
            _array(root, "late", 2, 500)
        session.commit(f"append {commit}")
    rearrange = repo.rearrange_session("main")
    rearrange.move("/old_name", "/new_name")
    rearrange.move("/stops_old", "/stops")
    rearrange.commit("naming")
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="r+", zarr_format=3)
    root["new_name"].attrs["source_name"] = "old_name"
    root["stops"].attrs["source_name"] = "stops_old"
    session.commit("source names")
    return repo


def test_pads_and_flags(tmp_path):
    """Short arrays sit at their true steps, every other row survives, missing steps flagged."""
    repo = build(tmp_path / "s")
    assert any("differ" in p for p in axis_problems(repo))
    before = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    old = {k: before[k][:] for k in ("stops", "gappy", "mid", "late")}
    session, summary = pad_incomplete_axis(repo)
    assert summary["short"] == {"stops": 6, "late": 2, "mid": 4, "gappy": 6}
    assert summary["late"] == {"late": 4, "mid": 2}
    assert summary["rows"]["gappy"] == [0, 1, 2, 3, 6, 7]
    assert summary["rows"]["mid"] == [2, 3, 4, 5]
    root = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    assert axis_problems(repo) == []
    assert all(root[k].shape[0] == 8 for k in ("stops", "gappy", "mid", "late"))
    np.testing.assert_array_equal(root["stops"][:6], old["stops"])
    assert np.isnan(root["stops"][6:]).all()
    np.testing.assert_array_equal(root["gappy"][:4], old["gappy"][:4])
    np.testing.assert_array_equal(root["gappy"][6:], old["gappy"][4:])
    assert np.isnan(root["gappy"][4:6]).all()
    np.testing.assert_array_equal(root["mid"][2:6], old["mid"])
    assert np.isnan(root["mid"][:2]).all() and np.isnan(root["mid"][6:]).all()
    assert np.isnan(root["late"][:4]).all()
    np.testing.assert_array_equal(root["late"][4:6], old["late"])
    assert root["complete"][:].tolist() == [True] * 4 + [False] * 4
    revisions = json.loads(root.attrs["revisions"])
    assert "padded 4 array(s)" in revisions[-1]["change"]
    assert summary["snapshot"] in revisions[-1]["change"]
    assert repo.lookup_branch("main") == summary["snapshot_after"]


def test_pad_and_revision_are_one_commit(tmp_path):
    """One commit carries the padding, the flag and the revisions entry."""
    repo = build(tmp_path / "s")
    tip = repo.lookup_branch("main")
    pad_incomplete_axis(repo)
    history = list(repo.ancestry(branch="main"))
    assert history[1].id == tip
    assert "revisions" in dict(
        zarr.open_group(repo.readonly_session(snapshot_id=history[0].id).store, mode="r").attrs
    )


def test_dry_run_writes_nothing(tmp_path):
    """A dry run neither commits nor stages anything, and leaves the files as they were."""
    repo = build(tmp_path / "s")
    tip = repo.lookup_branch("main")
    files = sorted(p.name for p in (tmp_path / "s").rglob("*"))
    _, summary = pad_incomplete_axis(repo, commit=False)
    assert summary["incomplete"] == 4 and not summary["padded"]
    assert repo.lookup_branch("main") == tip
    assert sorted(p.name for p in (tmp_path / "s").rglob("*")) == files


def test_dense_store_is_left_alone(tmp_path):
    """A store already dense is not committed again."""
    repo = build(tmp_path / "s")
    pad_incomplete_axis(repo)
    tip = repo.lookup_branch("main")
    _, summary = pad_incomplete_axis(repo)
    assert not summary["padded"] and repo.lookup_branch("main") == tip


def _single(path, rows, dtype, fill, chunks=1, steps=3, **attrs):
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    root.create_array("time", shape=(steps,), chunks=(1,), dtype="int64", dimension_names=("time",))
    _array(root, "short", rows, 1, fill=fill, dtype=dtype, chunks=chunks, **attrs)
    session.commit("x")
    return repo


@pytest.mark.parametrize(
    ("dtype", "fill", "attrs", "ok"),
    [
        ("float32", float("nan"), {}, True),
        ("float16", float("nan"), {}, True),
        ("float16", 0.0, {}, False),
        ("int16", -1, {"_FillValue": -1}, True),
        ("int16", 0, {"_FillValue": -1}, False),
        ("int16", 0, {}, False),
        ("bool", False, {}, False),
    ],
)
def test_fill_must_mark_absence(tmp_path, dtype, fill, attrs, ok):
    """Only a fill value real data cannot take is padded with."""
    repo = _single(tmp_path / "s", 2, dtype, fill, **attrs)
    if ok:
        pad_incomplete_axis(repo)
        shape = zarr.open_group(repo.readonly_session("main").store, mode="r")["short"].shape
        assert shape[0] == 3
    else:
        with pytest.raises(PadError, match="fill value"):
            pad_incomplete_axis(repo)


def test_several_steps_per_chunk_refused(tmp_path):
    """An array chunked over several steps cannot be placed row by row."""
    repo = _single(tmp_path / "s", 2, "float32", float("nan"), chunks=2)
    with pytest.raises(PadError, match="steps per chunk"):
        pad_incomplete_axis(repo)


def test_empty_array_refused(tmp_path):
    """An array with no rows has nothing to place."""
    repo = _single(tmp_path / "s", 0, "float32", float("nan"))
    with pytest.raises(PadError, match="no rows"):
        pad_incomplete_axis(repo)


def _script():
    path = Path(__file__).resolve().parents[1] / "scripts" / "pad_incomplete_stores.py"
    spec = importlib.util.spec_from_file_location("pad_incomplete_stores", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_script_on_a_copy(tmp_path, monkeypatch):
    """The script pads a copy and its independent readback passes; the original is untouched."""
    build(tmp_path / "src" / "store")
    shutil.copytree(tmp_path / "src", tmp_path / "copy")
    script = _script()
    monkeypatch.setattr(sys, "argv", ["x", "--apply", "--dir", str(tmp_path / "copy"), "store"])
    assert script.main() == 0
    copied = icechunk.Repository.open(
        icechunk.local_filesystem_storage(str(tmp_path / "copy/store"))
    )
    assert axis_problems(copied) == []
    original = icechunk.Repository.open(
        icechunk.local_filesystem_storage(str(tmp_path / "src/store"))
    )
    assert axis_problems(original) != []


def test_readback_catches_a_wrong_position(tmp_path):
    """check_padding fails when a row sits at a step the corrected snapshot does not give it."""
    from planetary_datasets.common.pad_incomplete import check_padding

    repo = build(tmp_path / "s")
    _, summary = pad_incomplete_axis(repo)
    summary["rows"]["late"] = [3, 4]
    store = repo.readonly_session("main").store
    before = zarr.open_group(
        repo.readonly_session(snapshot_id=summary["snapshot"]).store, mode="r", zarr_format=3
    )
    assert check_padding(store, before, summary, "time")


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
