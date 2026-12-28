"""Rechunking a granule store into time order, against a small out-of-order store."""

from __future__ import annotations

import json

import icechunk
import numpy as np
import pytest
import zarr

from planetary_datasets.common import granule_index as gi
from planetary_datasets.common import rechunk_granules as rg

UNITS = {"units": "seconds since 1970-01-01", "calendar": "standard"}
NAMES = ("time", "end_time", "platform_name", "data", "flags")


def _repo(path):
    return icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))


def _history(repo) -> int:
    return len(list(repo.ancestry(branch="main")))


def _make_source(tmp_path, *, times=None, subgroup=False):
    repo = _repo(tmp_path / "src")
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w")
    rng = np.random.default_rng(1)
    if times is None:
        blocks = [
            np.sort(rng.integers(0, 10_000, n)) + 10_000 * k for k, n in enumerate((70, 50, 30))
        ]
        times = np.concatenate(blocks[::-1]).astype("int64")
    n = len(times)
    t = root.create_array(
        "time", shape=(n,), dtype="int64", chunks=(10,), dimension_names=("time",)
    )
    t[:] = times
    t.attrs.update(UNITS)
    e = root.create_array(
        "end_time", shape=(n,), dtype="int64", chunks=(10,), dimension_names=("time",)
    )
    e[:] = times + 100
    e.attrs.update(UNITS)
    p = root.create_array(
        "platform_name", shape=(n,), dtype="<U7", chunks=(10,), dimension_names=("time",)
    )
    p[:] = np.resize(np.array(["MetOp-C", "MetOp-B", "MetOp-A"]), n).astype("<U7")
    d = root.create_array(
        "data",
        shape=(n, 6, 3),
        dtype="float32",
        chunks=(10, 6, 3),
        fill_value=0.0,
        dimension_names=("time", "y", "x"),
        compressors=zarr.codecs.BloscCodec(cname="zstd", clevel=3, shuffle="bitshuffle"),
    )
    values = rng.normal(size=(n, 6, 3)).astype("float32")
    values[:, 4:, :] = np.nan
    values[::7, 0, 0] = 0.0
    d[:] = values
    d.attrs.update({"units": "K", "long_name": "data"})
    flags = root.create_array(
        "flags", shape=(n, 6), dtype="int8", chunks=(10, 6), dimension_names=("time", "y")
    )
    flags[:] = rng.integers(0, 2, size=(n, 6)).astype("int8")
    scan = root.create_array("scan_angle", shape=(3,), dtype="float32", dimension_names=("x",))
    scan[:] = [1.0, 2.0, 3.0]
    scan.attrs["units"] = "degree"
    version = root.create_array("version", shape=(), dtype="int32", dimension_names=())
    version[...] = 7
    root.attrs.update({"title": "fixture"})
    if subgroup:
        root.create_group("extra").attrs["a"] = 1
    session.commit("data")
    return repo, times


@pytest.fixture
def source(tmp_path):
    """A three-block out-of-order granule store with NaN padding, 0-d and non-time arrays."""
    return _make_source(tmp_path)


def _open(repo, **kwargs):
    return zarr.open_group(repo.readonly_session("main", **kwargs).store, mode="r")


@pytest.mark.parametrize("layout", [rg.Layout(1), rg.Layout(4), rg.Layout(1, 8), rg.Layout(3, 6)])
def test_rechunk_is_sorted_bit_equal_indexed_and_recorded(source, tmp_path, layout):
    """Values, metadata and chunking survive; the axis ascends; index and revision are written."""
    src_repo, time = source
    before = src_repo.lookup_branch("main")
    dst_repo = _repo(tmp_path / "dst")
    rg.rechunk(src_repo, dst_repo, layout, code_sha="abc", batch=16, commit_every=2, workers=2)
    src, dst = _open(src_repo), _open(dst_repo)
    order = np.lexsort((np.arange(len(time)), time))
    assert (np.diff(dst["time"][:]) >= 0).all()
    for name in NAMES:
        assert rg._same_bits(dst[name][:], src[name][:][order])
        assert dst[name].dtype == src[name].dtype
        assert dict(dst[name].attrs) == dict(src[name].attrs)
        assert dst[name].chunks[0] == layout.granules_per_chunk
    assert np.isnan(dst["data"][:]).any()
    assert dst["data"].fill_value == src["data"].fill_value
    assert dst["data"].metadata.dimension_names == ("time", "y", "x")
    shards = None if layout.shard_granules is None else (layout.shard_granules, 6, 3)
    assert dst["data"].shards == shards
    assert dict(dst.attrs)["title"] == "fixture"
    state = dict(dst.attrs)[rg.PROGRESS_ATTR]
    assert state["rows_written"] == state["verified_rows"] == 150
    assert state["complete"] is True
    revisions = json.loads(dict(dst.attrs)["revisions"])
    assert len(revisions) == 1 and "verified bit for bit" in revisions[0]["change"]
    index = dst[gi.GROUP]
    assert index.attrs["count"] == 150
    assert index.attrs["out_of_order_blocks"] == 0
    assert index.attrs["chunk_length"] == layout.granules_per_chunk
    assert src_repo.lookup_branch("main") == before


def test_non_time_and_zero_d_arrays_are_copied_unchanged(source, tmp_path):
    """Arrays without the granule axis, scalars included, are not reordered."""
    src_repo, _ = source
    dst_repo = _repo(tmp_path / "dst")
    rg.rechunk(src_repo, dst_repo, rg.Layout(4), code_sha="abc")
    dst = _open(dst_repo)
    np.testing.assert_array_equal(dst["scan_angle"][:], [1.0, 2.0, 3.0])
    assert dict(dst["scan_angle"].attrs) == {"units": "degree"}
    assert dst["version"].shape == () and int(dst["version"][...]) == 7


def test_rerun_after_completion_makes_no_commit(source, tmp_path):
    """A finished copy is left alone: same tip, same history."""
    src_repo, _ = source
    dst_repo = _repo(tmp_path / "dst")
    first = rg.rechunk(src_repo, dst_repo, rg.Layout(4), code_sha="abc")
    commits = _history(dst_repo)
    assert rg.rechunk(src_repo, dst_repo, rg.Layout(4), code_sha="abc") == first
    assert _history(dst_repo) == commits
    assert len(json.loads(dict(_open(dst_repo).attrs)["revisions"])) == 1


def test_crash_in_the_copy_then_resume(source, tmp_path, monkeypatch):
    """A run killed mid-copy continues from its last commit and ends equal to a clean one."""
    src_repo, time = source
    dst_repo = _repo(tmp_path / "dst")
    real, calls = rg._read_rows, {"n": 0}

    def flaky(src, positions, workers):
        calls["n"] += 1
        if calls["n"] == 12:
            raise RuntimeError("killed")
        return real(src, positions, workers)

    monkeypatch.setattr(rg, "_read_rows", flaky)
    with pytest.raises(RuntimeError):
        rg.rechunk(src_repo, dst_repo, rg.Layout(2), code_sha="abc", batch=20, commit_every=1)
    partial = dict(_open(dst_repo).attrs)[rg.PROGRESS_ATTR]
    assert 0 < partial["rows_written"] < 150 and not partial["complete"]
    monkeypatch.setattr(rg, "_read_rows", real)
    rg.rechunk(src_repo, dst_repo, rg.Layout(2), code_sha="abc", batch=20, commit_every=1)
    order = np.lexsort((np.arange(len(time)), time))
    assert rg._same_bits(_open(dst_repo)["data"][:], _open(src_repo)["data"][:][order])
    assert dict(_open(dst_repo).attrs)[rg.PROGRESS_ATTR]["complete"] is True


def test_crash_in_the_verification_resumes_the_verification(source, tmp_path, monkeypatch):
    """Verification is its own resumable step: it restarts from its own progress."""
    src_repo, _ = source
    dst_repo = _repo(tmp_path / "dst")
    real, calls = rg._read_rows, {"n": 0}
    kwargs = dict(code_sha="abc", batch=20, commit_every=1)
    rg.rechunk(src_repo, dst_repo, rg.Layout(2), **kwargs)  # complete, so tamper a fresh one
    other = _repo(tmp_path / "dst2")

    def flaky(src, positions, workers):
        calls["n"] += 1
        if calls["n"] == 8 * 5 + 7:  # 8 copy rounds of 5 arrays, then into the verification
            raise RuntimeError("killed")
        return real(src, positions, workers)

    monkeypatch.setattr(rg, "_read_rows", flaky)
    with pytest.raises(RuntimeError):
        rg.rechunk(src_repo, other, rg.Layout(2), **kwargs)
    state = dict(_open(other).attrs)[rg.PROGRESS_ATTR]
    assert state["rows_written"] == 150 and 0 < state["verified_rows"] < 150
    monkeypatch.setattr(rg, "_read_rows", real)
    rg.rechunk(src_repo, other, rg.Layout(2), **kwargs)
    assert dict(_open(other).attrs)[rg.PROGRESS_ATTR]["complete"] is True


def test_verification_catches_a_changed_value(source, tmp_path, monkeypatch):
    """A destination edited between the copy and the verification is not marked complete."""
    src_repo, _ = source
    dst_repo = _repo(tmp_path / "dst")

    def crash(*args, **kwargs):
        raise RuntimeError("killed before verifying")

    monkeypatch.setattr(rg, "_verify_metadata", crash)
    with pytest.raises(RuntimeError):
        rg.rechunk(src_repo, dst_repo, rg.Layout(4), code_sha="abc")
    monkeypatch.undo()
    session = dst_repo.writable_session("main")
    zarr.open_group(session.store, mode="r+")["data"][3, 0, 1] = 12345.0
    session.commit("tamper")
    with pytest.raises(rg.RechunkRefused, match="data differs"):
        rg.rechunk(src_repo, dst_repo, rg.Layout(4), code_sha="abc")
    assert not dict(_open(dst_repo).attrs)[rg.PROGRESS_ATTR]["complete"]


def test_other_arguments_on_a_started_destination_are_refused(source, tmp_path):
    """Snapshot, layout, limit and offset must match what the destination was started with."""
    src_repo, _ = source
    dst_repo = _repo(tmp_path / "dst")
    rg.rechunk(src_repo, dst_repo, rg.Layout(4), code_sha="abc", allow_subset=True, limit=100)
    with pytest.raises(rg.RechunkRefused, match="other arguments"):
        rg.rechunk(src_repo, dst_repo, rg.Layout(4), code_sha="abc")
    with pytest.raises(rg.RechunkRefused, match="other arguments"):
        rg.rechunk(src_repo, dst_repo, rg.Layout(4), code_sha="abc", allow_subset=True, limit=90)
    with pytest.raises(rg.RechunkRefused, match="other arguments"):
        rg.rechunk(src_repo, dst_repo, rg.Layout(2), code_sha="abc", allow_subset=True, limit=100)
    with pytest.raises(rg.RechunkRefused, match="other arguments"):
        rg.rechunk(
            src_repo, dst_repo, rg.Layout(4), code_sha="abc", allow_subset=True, limit=100, offset=5
        )


def test_limit_and_offset_need_a_non_production_destination(source, tmp_path):
    """Subsets are refused unless the caller says the destination is a scratch one."""
    src_repo, _ = source
    with pytest.raises(rg.RechunkRefused, match="non-production"):
        rg.rechunk(src_repo, _repo(tmp_path / "d"), rg.Layout(2), code_sha="abc", limit=10)
    with pytest.raises(rg.RechunkRefused, match="non-production"):
        rg.rechunk(src_repo, _repo(tmp_path / "e"), rg.Layout(2), code_sha="abc", offset=10)


def test_slice_of_the_sorted_order(source, tmp_path):
    """A subset copies exactly its slice of the sorted order."""
    src_repo, time = source
    dst_repo = _repo(tmp_path / "dst")
    rg.rechunk(
        src_repo, dst_repo, rg.Layout(2), code_sha="abc", allow_subset=True, offset=20, limit=40
    )
    order = np.lexsort((np.arange(len(time)), time))[20:60]
    assert rg._same_bits(_open(dst_repo)["data"][:], _open(src_repo)["data"][:][order])


def test_source_that_moved_past_the_pin_is_refused(source, tmp_path):
    """The pinned snapshot must still be the source tip, at the start."""
    src_repo, _ = source
    pinned = src_repo.lookup_branch("main")
    session = src_repo.writable_session("main")
    zarr.open_group(session.store, mode="r+").attrs["later"] = 1
    session.commit("append")
    with pytest.raises(rg.RechunkRefused, match="pinned snapshot"):
        rg.rechunk(
            src_repo, _repo(tmp_path / "dst"), rg.Layout(2), code_sha="abc", source_snapshot=pinned
        )


def test_source_that_moves_during_the_copy_is_refused_at_the_end(source, tmp_path, monkeypatch):
    """A tip that moved while copying fails the run before the index is written."""
    src_repo, _ = source
    dst_repo = _repo(tmp_path / "dst")
    real = rg._check_source_unmoved
    calls = {"n": 0}

    def moving(repo, snapshot, when):
        calls["n"] += 1
        if calls["n"] == 2:
            session = repo.writable_session("main")
            zarr.open_group(session.store, mode="r+").attrs["later"] = 1
            session.commit("append")
        real(repo, snapshot, when)

    monkeypatch.setattr(rg, "_check_source_unmoved", moving)
    with pytest.raises(rg.RechunkRefused, match="at the end"):
        rg.rechunk(src_repo, dst_repo, rg.Layout(2), code_sha="abc")
    assert gi.GROUP not in _open(dst_repo)


def test_nat_times_are_refused(tmp_path):
    """int-min (NaT) granule times cannot be ordered."""
    times = np.arange(30, dtype="int64")
    times[5] = np.iinfo("int64").min
    repo, _ = _make_source(tmp_path, times=times)
    with pytest.raises(rg.RechunkRefused, match="NaT"):
        rg.rechunk(repo, _repo(tmp_path / "dst"), rg.Layout(2), code_sha="abc")


def test_duplicate_times_are_kept_and_flagged(tmp_path):
    """Repeated times are all copied, listed in the revision note and flagged."""
    times = np.array([5, 3, 3, 9, 1, 5, 5], dtype="int64")
    src_repo, _ = _make_source(tmp_path, times=times)
    dst_repo = _repo(tmp_path / "dst")
    rg.rechunk(src_repo, dst_repo, rg.Layout(2), code_sha="abc")
    dst = _open(dst_repo)
    assert dst["time"][:].tolist() == [1, 3, 3, 5, 5, 5, 9]
    note = json.loads(dict(dst.attrs)["revisions"])[0]["change"]
    assert "WARNING 5 rows share" in note and "[3, 5]" in note
    assert dict(dst.attrs)[rg.PROGRESS_ATTR]["duplicate_times"]["count"] == 5


def test_a_subgroup_is_refused_not_dropped(tmp_path):
    """Only the granule index may be left out of the copy."""
    src_repo, _ = _make_source(tmp_path, subgroup=True)
    with pytest.raises(rg.RechunkRefused, match="subgroups"):
        rg.rechunk(src_repo, _repo(tmp_path / "dst"), rg.Layout(2), code_sha="abc")


def test_old_granule_index_group_is_rebuilt_not_copied(source, tmp_path):
    """The source's own index group does not block the copy; the copy gets a fresh one."""
    src_repo, _ = source
    gi.write_index(src_repo, code_sha="old")
    dst_repo = _repo(tmp_path / "dst")
    rg.rechunk(src_repo, dst_repo, rg.Layout(4), code_sha="abc")
    assert _open(dst_repo)[gi.GROUP].attrs["out_of_order_blocks"] == 0


def test_a_destination_with_other_data_is_refused(source, tmp_path):
    """A repository that holds something that is not a rechunk in progress is not written to."""
    src_repo, _ = source
    dst_repo = _repo(tmp_path / "dst")
    session = dst_repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w")
    root.create_array("x", shape=(2,), dtype="int8")
    session.commit("something else")
    with pytest.raises(rg.RechunkRefused, match="did not write"):
        rg.rechunk(src_repo, dst_repo, rg.Layout(2), code_sha="abc")


def test_destination_checks():
    """Same, nested either way, or outside bkr/polar/ is refused."""
    rg.check_destination("bkr/polar/metop_mhs.icechunk", "bkr/polar/metop_mhs_v2.icechunk")
    for destination in ("bkr/polar/a.icechunk", "bkr/polar/a.icechunk/inner.icechunk", "bkr/polar"):
        with pytest.raises(rg.RechunkRefused, match="is, contains or is inside"):
            rg.check_destination("bkr/polar/a.icechunk", destination)
    with pytest.raises(rg.RechunkRefused, match="must be under"):
        rg.check_destination("bkr/polar/a.icechunk", "bkr/obs/b.icechunk")
    with pytest.raises(rg.RechunkRefused, match="must be under"):
        rg.check_destination("bkr/polar/a.icechunk", "nwp/b.icechunk")


def test_local_destination_never_resolves_to_the_source(tmp_path):
    """With a local store root the local destination may not be, hold or sit in the source."""

    class Config:
        use_local_store = True

        @staticmethod
        def local_store_path(prefix):
            return tmp_path / "stores" / prefix

    source = "bkr/polar/a.icechunk"
    here = tmp_path / "stores" / source
    for target in (
        here,
        here / "inner",
        tmp_path / "stores",
        tmp_path / "x" / ".." / "stores" / source,
    ):
        with pytest.raises(rg.RechunkRefused, match="local destination"):
            rg.check_destination(source, "x", target, Config)
    rg.check_destination(source, "x", tmp_path / "elsewhere", Config)


def test_a_finished_copy_is_a_no_op_even_if_the_source_moved(source, tmp_path):
    """A completed rerun returns before the source-tip check, pinned or not."""
    src_repo, _ = source
    dst_repo = _repo(tmp_path / "dst")
    pinned = src_repo.lookup_branch("main")
    first = rg.rechunk(src_repo, dst_repo, rg.Layout(4), code_sha="abc")
    session = src_repo.writable_session("main")
    zarr.open_group(session.store, mode="r+").attrs["later"] = 1
    session.commit("append")
    assert rg.rechunk(src_repo, dst_repo, rg.Layout(4), code_sha="abc") == first
    assert (
        rg.rechunk(src_repo, dst_repo, rg.Layout(4), code_sha="abc", source_snapshot=pinned)
        == first
    )
    with pytest.raises(rg.RechunkRefused, match="other arguments"):
        rg.rechunk(src_repo, dst_repo, rg.Layout(2), code_sha="abc")


def test_nan_attributes_compare_equal():
    """NaN equals NaN at any depth of an attribute value; other differences still show."""
    nan = float("nan")
    assert rg._same_attrs({"a": [nan, 1.0], "b": {"c": nan}}, {"a": [nan, 1.0], "b": {"c": nan}})
    assert not rg._same_attrs({"a": [nan]}, {"a": [1.0]})
    assert not rg._same_attrs({"a": 1}, {"a": 1, "b": 2})


def test_object_dtype_is_refused(tmp_path):
    """Variable-length strings (object dtype) cannot be compared bit for bit, so are refused."""
    with pytest.raises(rg.RechunkRefused, match="object"):
        rg._same_bits(np.array(["a"], dtype=object), np.array(["a"], dtype=object))
    repo, _ = _make_source(tmp_path)
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="r+")
    names = root.create_array("label", shape=(150,), dtype=str, dimension_names=("time",))
    names[:] = np.array(["a"] * 150, dtype=object)
    session.commit("vlen")
    with pytest.raises(rg.RechunkRefused, match="object dtype"):
        rg.rechunk(repo, _repo(tmp_path / "dst"), rg.Layout(4), code_sha="abc")


def test_layout_validation():
    """Bad layouts are refused."""
    with pytest.raises(ValueError):
        rg.Layout(0)
    with pytest.raises(ValueError):
        rg.Layout(4, 6)
