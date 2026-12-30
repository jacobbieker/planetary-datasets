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


def test_shrinking_array_refused(tmp_path):
    """An array that was cut back, or gained on the axis, is not a plain partial append."""
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "s")))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    root.create_array("time", shape=(2,), chunks=(1,), dtype="int64", dimension_names=("time",))
    _array(root, "a", 2, 0)
    _array(root, "b", 2, 0)
    session.commit("first")
    for step in range(3):
        session = repo.writable_session("main")
        root = zarr.open_group(session.store, mode="r+", zarr_format=3)
        _time(root, 2)
        _grow(root, "a", 2, 10)
        if step < 2:
            _grow(root, "b", 2, 10)
        if step == 2:
            root["b"].resize((2, X))  # cut back
        session.commit(f"append {step}")
    with pytest.raises(PadError, match="plain partial append"):
        pad_incomplete_axis(repo)


def test_catching_up_array_refused(tmp_path):
    """An array lagging the axis that later gains on it is refused."""
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "s")))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    root.create_array("time", shape=(2,), chunks=(1,), dtype="int64", dimension_names=("time",))
    _array(root, "a", 2, 0)
    _array(root, "b", 2, 0)
    session.commit("first")
    for step in range(4):
        session = repo.writable_session("main")
        root = zarr.open_group(session.store, mode="r+", zarr_format=3)
        _time(root, 2)
        _grow(root, "a", 2, 10)
        if step != 0:
            _grow(root, "b", 3 if step == 2 else 2, 10)
        session.commit(f"append {step}")
    with pytest.raises(PadError):
        pad_incomplete_axis(repo)


def test_failed_check_commits_nothing(tmp_path, monkeypatch):
    """A failed check before the commit raises and leaves the branch where it was."""
    from planetary_datasets.common import pad_incomplete

    repo = build(tmp_path / "s")
    tip = repo.lookup_branch("main")
    monkeypatch.setattr(pad_incomplete, "check_padding", lambda *a, **k: ["boom"])
    with pytest.raises(PadError, match="boom"):
        pad_incomplete_axis(repo)
    assert repo.lookup_branch("main") == tip


def test_value_mismatch_in_a_moved_row_is_caught(tmp_path):
    """check_padding compares values of moved rows with the corrected snapshot."""
    from planetary_datasets.common.pad_incomplete import check_padding

    repo = build(tmp_path / "s")
    _, summary = pad_incomplete_axis(repo)
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+", zarr_format=3)["late"][4] = 999.0
    session.commit("tamper")
    before = zarr.open_group(
        repo.readonly_session(snapshot_id=summary["snapshot"]).store, mode="r", zarr_format=3
    )
    problems = check_padding(repo.readonly_session("main").store, before, summary, "time")
    assert any("late" in p and "differs" in p for p in problems)


def test_branch_argument(tmp_path):
    """Padding a named branch leaves main alone."""
    repo = build(tmp_path / "s")
    repo.create_branch("dev", repo.lookup_branch("main"))
    tip = repo.lookup_branch("main")
    _, summary = pad_incomplete_axis(repo, branch="dev")
    assert repo.lookup_branch("main") == tip
    assert repo.lookup_branch("dev") == summary["snapshot_after"]
    assert any("differ" in p for p in axis_problems(repo, branch="main"))
    assert axis_problems(repo, branch="dev") == []


def test_row_without_a_chunk_is_not_a_failure(tmp_path):
    """A step the source never wrote (no chunk) stays without one after the pad."""
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "s")))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    root.create_array("time", shape=(4,), chunks=(1,), dtype="int64", dimension_names=("time",))
    array = root.create_array(
        "holey",
        shape=(3, X),
        chunks=(1, X),
        dtype="float32",
        fill_value=np.nan,
        dimension_names=("time", "x"),
    )
    array[0] = [1, 2]
    array[2] = [5, 6]
    session.commit("x")
    _, summary = pad_incomplete_axis(repo)
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root["holey"].shape[0] == 4 and np.isnan(root["holey"][1]).all()
    assert summary["padded"]


def _strings_store(path, fill=""):
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    root.create_array("time", shape=(3,), chunks=(1,), dtype="int64", dimension_names=("time",))
    root["time"][:] = [0, 1, 2]
    for name, dtype in (("fixed", "<U8"), ("vlen", "str")):
        array = root.create_array(
            name, shape=(2,), chunks=(1,), dtype=dtype, fill_value=fill, dimension_names=("time",)
        )
        array[:] = ["ab", "cd"]
    session.commit("x")
    return repo


def test_string_arrays_padded_with_empty_string(tmp_path):
    """Fixed and variable-length string arrays are padded with '' and the step flagged."""
    repo = _strings_store(tmp_path / "s")
    _, summary = pad_incomplete_axis(repo)
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    for name in ("fixed", "vlen"):
        assert root[name][:].tolist() == ["ab", "cd", ""]
    assert root["complete"][:].tolist() == [True, True, False]
    assert axis_problems(repo) == []
    assert summary["padded"]


def test_late_string_array_moves_to_its_step(tmp_path):
    """A string array first written by the last append is moved there and compared."""
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "s")))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    root.create_array("time", shape=(2,), chunks=(1,), dtype="int64", dimension_names=("time",))
    root["time"][:] = [0, 1]
    session.commit("first")
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="r+", zarr_format=3)
    _time(root, 1)
    late = root.create_array(
        "instrument", shape=(1,), chunks=(1,), dtype="<U8", dimension_names=("time",)
    )
    late[:] = ["abi"]
    session.commit("second")
    _, summary = pad_incomplete_axis(repo)
    assert summary["late"] == {"instrument": 2}
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root["instrument"][:].tolist() == ["", "", "abi"]


def test_string_array_with_other_fill_refused(tmp_path):
    """A string array whose fill is not empty is refused with a message."""
    repo = _strings_store(tmp_path / "s", fill="x")
    with pytest.raises(PadError, match="string"):
        pad_incomplete_axis(repo)


def test_datetime_nat_fill_padded(tmp_path):
    """A datetime64 array with a NaT fill marks absence and is padded with NaT."""
    repo = _single(tmp_path / "s", 2, "datetime64[ns]", np.datetime64("NaT", "ns"))
    pad_incomplete_axis(repo)
    short = zarr.open_group(repo.readonly_session("main").store, mode="r")["short"][:]
    assert np.isnat(short[2]).all() and not np.isnat(short[:2]).any()


def _int_time_store(path, values, steps=3):
    """``t`` holds integer times (fill 0, which a value can take) one step short."""
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    root.create_array("time", shape=(steps,), chunks=(1,), dtype="int64", dimension_names=("time",))
    root["time"][:] = np.arange(steps)
    array = root.create_array(
        "t",
        shape=(len(values), X),
        chunks=(1, 1),
        dtype="int64",
        fill_value=0,
        dimension_names=("time", "x"),
    )
    array[:] = np.asarray(values, dtype="int64")
    array.attrs.update({"units": "days since 2026-10-06", "calendar": "proleptic_gregorian"})
    session.commit("x")
    return repo


def test_sentinel_fill_refused_by_default(tmp_path):
    """Without sentinel=True an integer array with fill 0 is still refused."""
    repo = _int_time_store(tmp_path / "s", [[0, 1], [2, 3]])
    with pytest.raises(PadError, match="fill value"):
        pad_incomplete_axis(repo)


def test_sentinel_fill_keeps_values_and_masks_padding(tmp_path):
    """Real zeros (which zarr stores as no chunk) still read 0; padded steps decode as NaT."""
    import xarray as xr

    repo = _int_time_store(tmp_path / "s", [[0, 1], [2, 0]])
    tip = repo.lookup_branch("main")
    _, summary = pad_incomplete_axis(repo, sentinel=True)
    sentinel = np.iinfo("int64").min
    assert summary["sentinel"] == {"t": sentinel}
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    t = root["t"]
    assert t.fill_value == sentinel and t.attrs["_FillValue"] == sentinel
    assert t[:2].tolist() == [[0, 1], [2, 0]]
    assert (t[2] == sentinel).all()
    before = zarr.open_group(repo.readonly_session(snapshot_id=tip).store, mode="r")
    assert before["t"].fill_value == 0 and before["t"][:].tolist() == [[0, 1], [2, 0]]
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    decoded = ds["t"].values
    assert decoded[0, 0] == np.datetime64("2026-10-06")
    assert np.isnat(decoded[2]).all() and not np.isnat(decoded[:2]).any()


def test_sentinel_fill_refused_when_data_holds_it(tmp_path):
    """Data already holding the dtype minimum cannot take it as a fill."""
    low = int(np.iinfo("int64").min)
    repo = _int_time_store(tmp_path / "s", [[low, 1], [2, 3]])
    with pytest.raises(PadError, match="holds the sentinel"):
        pad_incomplete_axis(repo, sentinel=True)


def test_script_sentinel_flag_and_refusal(tmp_path, monkeypatch, capsys):
    """The script reports a refusal per store and pads with --sentinel-fill."""
    _int_time_store(tmp_path / "copy" / "store", [[0, 1], [2, 3]])
    argv = ["x", "--apply", "--dir", str(tmp_path / "copy"), "store"]
    monkeypatch.setattr(sys, "argv", argv)
    assert _script().main() == 1
    assert "REFUSED" in capsys.readouterr().out
    monkeypatch.setattr(sys, "argv", [*argv, "--sentinel-fill"])
    assert _script().main() == 0
    assert "readback OK" in capsys.readouterr().out


def test_metadata_only_copy_passes_positions(tmp_path, monkeypatch):
    """A copy without chunks still answers the position and fill checks (--dir)."""
    build(tmp_path / "src" / "store")
    shutil.copytree(tmp_path / "src", tmp_path / "copy", ignore=shutil.ignore_patterns("chunks"))
    assert not (tmp_path / "copy" / "store" / "chunks").exists()
    monkeypatch.setattr(sys, "argv", ["x", "--apply", "--dir", str(tmp_path / "copy"), "store"])
    assert _script().main() == 0


def _plain_bisection(predicate, start, length):
    """Reference: smallest index in [start, length) where the monotone predicate holds."""
    low, high = start, length
    while low < high:
        mid = (low + high) // 2
        if predicate(mid):
            high = mid
        else:
            low = mid + 1
    return low


class _Fake:
    """A history of ``n`` snapshots with no store behind it."""

    def __init__(self, n):
        from planetary_datasets.common.pad_incomplete import _History

        self.ids = list(range(n))
        self.first = _History.first.__get__(self)

    def __len__(self):
        return len(self.ids)


def test_first_equals_plain_bisection_exhaustively():
    """The outward search returns what a plain bisection does, for every small case."""
    for n in range(41):
        for start in range(n + 2):
            for change in range(start, n + 2):

                def predicate(i, change=change):
                    return i >= change

                assert _Fake(n).first(predicate, start) == _plain_bisection(predicate, start, n)


def test_first_probes_few_indexes_near_the_start():
    """A change just after ``start`` takes a couple of probes, never one beyond the end."""
    probes = []

    def predicate(i):
        probes.append(i)
        return i >= 501

    assert _Fake(1000).first(predicate, start=500) == 501
    assert len(probes) <= 3 and max(probes) < 1000
    probes.clear()
    assert _Fake(10).first(lambda i: probes.append(i) or False, start=4) == 10
    assert max(probes) < 10


def test_present_rows_is_bounded_and_correct(tmp_path):
    """Probing many rows with several chunks each finds exactly the rows holding a chunk."""
    from planetary_datasets.common.pad_incomplete import present_rows

    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "s")))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    array = root.create_array(
        "a",
        shape=(300, 40),
        chunks=(1, 4),
        dtype="float32",
        fill_value=np.nan,
        dimension_names=("time", "x"),
    )
    held = [0, 7, 8, 150, 299]
    for row in held:
        array[row, 36:] = 1.0  # only the last chunk of the row
    assert present_rows(session.store, "a", array.shape, array.chunks, 0) == held


class _CountingStore:
    """A store whose ``exists`` counts calls and the most that were in flight together."""

    def __init__(self, present=lambda name: True):
        self.calls = 0
        self.now = 0
        self.peak = 0
        self.present = present

    async def exists(self, name):
        import asyncio

        self.calls += 1
        self.now += 1
        self.peak = max(self.peak, self.now)
        await asyncio.sleep(0.001)
        self.now -= 1
        return self.present(name)


def test_probes_in_flight_are_bounded():
    """No more than PROBE_CONCURRENCY exists calls run at once, however many rows."""
    from planetary_datasets.common import pad_incomplete as module

    store = _CountingStore(present=lambda name: False)
    rows = module.present_rows(store, "a", (2000, 64), (1, 4), 0)
    assert rows == [] and store.calls == 2000 * 16
    assert 0 < store.peak <= module.PROBE_CONCURRENCY


def test_a_row_stops_at_its_first_chunk():
    """Rows that hold a chunk cost one batch, not one probe per chunk key."""
    from planetary_datasets.common import pad_incomplete as module

    store = _CountingStore()
    rows = module.present_rows(store, "a", (50, 400), (1, 4), 0)
    assert rows == list(range(50))
    assert store.calls == 50 * module.PROBE_BATCH < 50 * 100


def test_misplaced_chunks_fail_the_check_before_the_commit(tmp_path, monkeypatch):
    """If the chunks do not sit where the plan says, nothing is committed."""
    from planetary_datasets.common import pad_incomplete as module

    repo = build(tmp_path / "s")
    tip = repo.lookup_branch("main")
    real = module.present_rows

    def shifted(store, path, shape, chunks, axis):
        rows = real(store, path, shape, chunks, axis)
        return [r + 1 for r in rows if r + 1 < shape[axis]] if shape[axis] == 8 else rows

    monkeypatch.setattr(module, "present_rows", shifted)
    with pytest.raises(PadError, match="chunks sit at"):
        pad_incomplete_axis(repo)
    assert repo.lookup_branch("main") == tip


def test_moved_rows_group_into_slabs_of_one_offset():
    """Consecutive moved rows with one offset share a slab, split at the size cap."""
    from planetary_datasets.common.pad_incomplete import _slabs

    rows = list(range(10))
    for src in range(3, 8):
        rows[src] = src + 2
    assert list(_slabs([3, 4, 5, 6, 7], rows, 100)) == [(3, 8, 2)]
    assert list(_slabs([3, 4, 5, 6, 7], rows, 2)) == [(3, 5, 2), (5, 7, 2), (7, 8, 2)]
    rows[5] = 20
    assert list(_slabs([3, 4, 5, 6, 7], rows, 100)) == [(3, 5, 2), (5, 6, 15), (6, 8, 2)]


def _arrays(n=40, shift=2):
    """An old array and a new one with rows 5..n-shift moved down by ``shift``."""
    import zarr

    old = zarr.create_array(
        zarr.storage.MemoryStore(), shape=(n, 3, 4), chunks=(1, 3, 4), dtype="float32"
    )
    data = np.arange(n * 12, dtype="float32").reshape(n, 3, 4)
    old[:] = data
    new = zarr.create_array(
        zarr.storage.MemoryStore(), shape=(n + shift, 3, 4), chunks=(1, 3, 4), dtype="float32"
    )
    shifted = np.full((n + shift, 3, 4), np.nan, "float32")
    shifted[:5] = data[:5]
    shifted[5 + shift : n + shift] = data[5:]
    new[:] = shifted
    rows = list(range(5)) + [src + shift for src in range(5, n)]
    return old, new, rows


def test_compare_moved_reads_slabs_not_rows_and_finds_the_lowest_bad_row(monkeypatch):
    """The comparison reads slabs, stays exhaustive, and reports the lowest differing row."""
    from planetary_datasets.common import pad_incomplete as pad

    old, new, rows = _arrays()
    moved = list(range(5, 40))
    monkeypatch.setattr(pad, "PAD_SLAB_BYTES", 12 * 4 * 8)  # 8 rows per slab
    reads = []
    real = type(old).__getitem__
    monkeypatch.setattr(
        type(old), "__getitem__", lambda self, k: (reads.append(k), real(self, k))[1]
    )
    assert pad.compare_moved(old, new, 0, moved, rows, "x") is None
    assert len(reads) == 2 * -(-len(moved) // 8)
    bad = new[:]
    bad[20 + 2, 1, 1] += 1
    bad[30 + 2, 0, 0] += 1
    new[:] = bad
    assert "row 20 differs at step 22" in pad.compare_moved(old, new, 0, moved, rows, "x")


def test_every_moved_row_is_checked_by_corrupting_each_in_turn(monkeypatch):
    """Corrupting any one moved row, anywhere in a slab or at its edge, is reported."""
    from planetary_datasets.common import pad_incomplete as pad

    monkeypatch.setattr(pad, "PAD_SLAB_BYTES", 12 * 4 * 8)  # 8 rows per slab
    for row in range(5, 40):
        old, new, rows = _arrays()
        bad = new[:]
        bad[row + 2, 2, 3] += 1
        new[:] = bad
        message = pad.compare_moved(old, new, 0, list(range(5, 40)), rows, "x")
        assert message == f"x: row {row} differs at step {row + 2}", row


def test_nan_in_both_arrays_is_equal_and_the_last_row_of_a_slab_counts(monkeypatch):
    """Fill (NaN) matches itself; a slab that ends exactly on the last moved row is complete."""
    from planetary_datasets.common import pad_incomplete as pad

    monkeypatch.setattr(pad, "PAD_SLAB_BYTES", 12 * 4 * 5)  # 5 rows per slab; 35 moved rows
    old, new, rows = _arrays()
    data = old[:]
    data[10, 0, 0] = np.nan
    old[:] = data
    shifted = new[:]
    shifted[12, 0, 0] = np.nan
    new[:] = shifted
    assert pad.compare_moved(old, new, 0, list(range(5, 40)), rows, "x") is None
    shifted[39 + 2, 0, 0] += 1
    new[:] = shifted
    assert "row 39 differs" in pad.compare_moved(old, new, 0, list(range(5, 40)), rows, "x")


def test_mixed_and_negative_offsets_are_compared_at_their_own_positions():
    """Rows moving up as well as down, and in separate runs, land at the right rows."""
    import zarr

    from planetary_datasets.common import pad_incomplete as pad

    data = np.arange(10 * 6, dtype="float32").reshape(10, 6)
    old = zarr.create_array(
        zarr.storage.MemoryStore(), shape=(10, 6), chunks=(1, 6), dtype="float32"
    )
    old[:] = data
    new = zarr.create_array(
        zarr.storage.MemoryStore(), shape=(10, 6), chunks=(1, 6), dtype="float32"
    )
    rows = [2, 3, 4, 0, 1, 5, 8, 9, 6, 7]  # offsets +2 +2 +2 -3 -3 0 +2 +2 -2 -2
    target = np.full((10, 6), np.nan, "float32")
    for src, dst in enumerate(rows):
        target[dst] = data[src]
    new[:] = target
    moved = [src for src, dst in enumerate(rows) if src != dst]
    assert pad.compare_moved(old, new, 0, moved, rows, "x") is None
    target[7, 0] += 1  # step 7 holds source row 9
    new[:] = target
    assert pad.compare_moved(old, new, 0, moved, rows, "x") == "x: row 9 differs at step 7"


def test_a_failing_read_propagates_and_an_oversized_row_is_read_whole(monkeypatch):
    """A worker's exception reaches the caller; a row over the cap warns and still compares."""
    from loguru import logger

    from planetary_datasets.common import pad_incomplete as pad

    old, new, rows = _arrays()
    moved = list(range(5, 40))
    real = type(new).__getitem__

    def boom(self, key):
        if self is new:
            raise RuntimeError("read failed")
        return real(self, key)

    monkeypatch.setattr(type(new), "__getitem__", boom)
    with pytest.raises(RuntimeError, match="read failed"):
        pad.compare_moved(old, new, 0, moved, rows, "x")
    monkeypatch.undo()
    messages = []
    handle = logger.add(messages.append, level="WARNING")
    try:
        monkeypatch.setattr(pad, "PAD_SLAB_BYTES", 10)
        assert pad.compare_moved(old, new, 0, moved, rows, "x") is None
    finally:
        logger.remove(handle)
    assert any("slab cap" in str(m) for m in messages)
    # The oversized rows are really compared: corrupt one and it is reported.
    bad = new[:]
    bad[17 + 2, 0, 0] += 1
    new[:] = bad
    monkeypatch.setattr(pad, "PAD_SLAB_BYTES", 10)
    assert pad.compare_moved(old, new, 0, moved, rows, "x") == "x: row 17 differs at step 19"


def test_check_padding_with_small_slabs_still_catches_a_tampered_row(tmp_path, monkeypatch):
    """The integration path: check_padding with a tiny slab cap catches a changed moved row."""
    from planetary_datasets.common import pad_incomplete as pad

    monkeypatch.setattr(pad, "PAD_SLAB_BYTES", 8)
    repo = build(tmp_path / "s")
    _, summary = pad_incomplete_axis(repo)
    # Position 4 of "late" is where its source row 0 landed: a moved row (offset +4).
    assert summary["rows"]["late"][0] == 4
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+", zarr_format=3)["late"][4] = 999.0
    session.commit("tamper")
    before = zarr.open_group(
        repo.readonly_session(snapshot_id=summary["snapshot"]).store, mode="r", zarr_format=3
    )
    problems = pad.check_padding(repo.readonly_session("main").store, before, summary, "time")
    assert any("late" in p and "differs" in p for p in problems)
