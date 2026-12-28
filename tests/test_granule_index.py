"""The time-sorted granule index, against a small store written in out-of-order blocks."""

from __future__ import annotations

import icechunk
import numpy as np
import pytest
import zarr

from planetary_datasets.common import granule_index as gi


@pytest.fixture
def repo(tmp_path):
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "r")))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w")
    rng = np.random.default_rng(0)
    # three platform blocks, each ascending, back to back like the real stores
    blocks = [np.sort(rng.integers(0, 10_000, n)) + 10_000 * k for k, n in enumerate((70, 50, 30))]
    time = np.concatenate(blocks[::-1]).astype("int64")
    t = root.create_array("time", shape=time.shape, dtype="int64", chunks=(10,))
    t[:] = time
    t.attrs.update({"units": "seconds since 1970-01-01", "calendar": "standard"})
    e = root.create_array("end_time", shape=time.shape, dtype="int64", chunks=(10,))
    e[:] = time + 100
    e.attrs.update({"units": "seconds since 1970-01-01", "calendar": "standard"})
    p = root.create_array("platform_name", shape=time.shape, dtype="<U7", chunks=(10,))
    p[:] = np.repeat(["MetOp-C", "MetOp-B", "MetOp-A"], (30, 50, 70)).astype("<U7")
    d = root.create_array("data", shape=(150, 4), dtype="float32", chunks=(10, 4))
    d[:] = np.arange(600, dtype="float32").reshape(150, 4)
    session.commit("data")
    return repo, time


def test_dry_run_writes_nothing(repo, tmp_path):
    r, _ = repo
    before = r.lookup_branch("main")
    assert gi.write_index(r, code_sha="abc", local_dir=tmp_path / "dry") is None
    assert r.lookup_branch("main") == before
    assert (tmp_path / "dry" / "position.npy").exists()


def test_index_is_sorted_complete_and_matches_a_scan(repo):
    r, time = repo
    before = r.lookup_branch("main")
    snap = gi.write_index(r, code_sha="deadbeef")
    root = zarr.open_group(r.readonly_session("main").store, mode="r")
    index = root[gi.GROUP]
    assert index.attrs["source_snapshot"] == before and index.attrs["code_sha"] == "deadbeef"
    assert index.attrs["out_of_order_blocks"] == 2 and index.attrs["count"] == 150
    position = index["position"][:]
    assert sorted(position.tolist()) == list(range(150)), "every position exactly once"
    assert (np.diff(index["time"][:]) >= 0).all()
    assert (index["chunk"][:] == position // 10).all()
    assert index["time"].attrs["units"] == "seconds since 1970-01-01"
    assert (root["time"][:] == time).all(), "data axis untouched"
    for lo in range(0, 30_000, 1_300):
        got = np.sort(gi.locate(index, lo, lo + 3_600))
        want = np.flatnonzero((time >= lo) & (time < lo + 3_600))
        assert got.tolist() == want.tolist()
    assert snap != before


def test_existing_group_needs_overwrite(repo):
    r, _ = repo
    gi.write_index(r, code_sha="a")
    with pytest.raises(FileExistsError):
        gi.write_index(r, code_sha="b")
    gi.write_index(r, code_sha="b", overwrite=True, revision_note="rerun")
    root = zarr.open_group(r.readonly_session("main").store, mode="r")
    assert root[gi.GROUP].attrs["code_sha"] == "b"


@pytest.fixture
def mid_time_repo(tmp_path):
    """A store like MHS: ``time`` is the granule mid-time in ms, start/end are in ns."""
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "m")))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w")
    start_s = np.array([5_000, 1_000, 3_000], dtype="int64")  # appended out of order
    for name, values, units in (
        ("time", (start_s + 3_060) * 1_000, "milliseconds since 1970-01-01"),
        ("start_time", start_s * 10**9, "nanoseconds since 1970-01-01"),
        ("end_time", (start_s + 6_120) * 10**9, "nanoseconds since 1970-01-01"),
    ):
        array = root.create_array(name, shape=(3,), dtype="int64", chunks=(2,))
        array[:] = values
        array.attrs.update({"units": units, "calendar": "standard"})
    session.commit("data")
    return repo


def test_start_and_end_share_units_and_the_mid_time_is_kept_apart(mid_time_repo):
    gi.write_index(mid_time_repo, code_sha="x")
    index = zarr.open_group(mid_time_repo.readonly_session("main").store, mode="r")[gi.GROUP]
    assert index.attrs["time_is"] == "start_time"
    assert index["time"][:].tolist() == [1_000 * 10**9, 3_000 * 10**9, 5_000 * 10**9]
    assert index["position"][:].tolist() == [1, 2, 0]
    assert index["time"].attrs["units"] == index["end_time"].attrs["units"]
    assert index["end_time"][:].tolist() == [(s + 6_120) * 10**9 for s in (1_000, 3_000, 5_000)]
    assert index["store_time"].attrs["units"] == "milliseconds since 1970-01-01"
    assert index["store_time"][0] == (1_000 + 3_060) * 1_000
    hit = gi.locate(index, 2_000 * 10**9, 4_000 * 10**9)
    assert hit.tolist() == [2]


def test_a_correction_is_a_new_commit_with_a_revisions_note(mid_time_repo):
    gi.write_index(mid_time_repo, code_sha="x")
    first = mid_time_repo.lookup_branch("main")
    gi.write_index(
        mid_time_repo, code_sha="y", overwrite=True, revision_note="time is the start, end in ns"
    )
    group = zarr.open_group(mid_time_repo.readonly_session("main").store, mode="r")
    assert group[gi.GROUP].attrs["revisions"] == [f"{first}: time is the start, end in ns"]
    assert group["time"][:].tolist() == [(s + 3_060) * 1_000 for s in (5_000, 1_000, 3_000)]
    ancestors = [a.id for a in mid_time_repo.ancestry(branch="main")]
    assert first in ancestors


def test_convert_units():
    ns, ms = "nanoseconds since 1970-01-01", "milliseconds since 1970-01-01"
    assert gi.convert_units(np.array([2_000_000]), ns, ms).tolist() == [2]
    assert gi.convert_units(np.array([2]), ms, ns).tolist() == [2_000_000]
    assert gi.convert_units(np.array([2_999_999]), ns, ms).tolist() == [2]  # floors
    assert gi.convert_units(np.array([-1, -1_000_001]), ns, ms).tolist() == [-1, -2]  # pre-1970
    with pytest.raises(ValueError):
        gi.convert_units(np.array([1]), ms, "seconds since 2000-01-01")


def test_overwrite_needs_a_note_and_keeps_data_and_accumulates_revisions(mid_time_repo):
    gi.write_index(mid_time_repo, code_sha="x")
    with pytest.raises(ValueError, match="revision_note"):
        gi.write_index(mid_time_repo, code_sha="y", overwrite=True)
    before = {
        name: zarr.open_group(mid_time_repo.readonly_session("main").store, mode="r")[name][:]
        for name in ("time", "start_time", "end_time")
    }
    gi.write_index(mid_time_repo, code_sha="y", overwrite=True, revision_note="first fix")
    gi.write_index(mid_time_repo, code_sha="z", overwrite=True, revision_note="second fix")
    group = zarr.open_group(mid_time_repo.readonly_session("main").store, mode="r")
    notes = group[gi.GROUP].attrs["revisions"]
    assert [n.split(": ", 1)[1] for n in notes] == ["first fix", "second fix"]
    for name, values in before.items():
        assert (group[name][:] == values).all(), "data arrays untouched"


def test_a_store_without_start_time_uses_its_dim_and_has_no_store_time(repo):
    r, _ = repo
    gi.write_index(r, code_sha="x")
    index = zarr.open_group(r.readonly_session("main").store, mode="r")[gi.GROUP]
    assert index.attrs["time_is"] == "time" and "store_time" not in index


def test_missing_units_raise_instead_of_copying_raw_values(tmp_path):
    for broken in ("time", "end_time"):
        repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / broken)))
        session = repo.writable_session("main")
        root = zarr.open_group(session.store, mode="w")
        for name in ("time", "end_time"):
            array = root.create_array(name, shape=(2,), dtype="int64", chunks=(2,))
            array[:] = [1, 2]
            if name != broken:
                array.attrs["units"] = "seconds since 1970-01-01"
        session.commit("data")
        with pytest.raises(ValueError, match="units"):
            gi.write_index(repo, code_sha="x")


def test_the_data_array_is_unchanged_after_two_overwrites(repo):
    r, time = repo

    def snapshot():
        root = zarr.open_group(r.readonly_session("main").store, mode="r")
        return root["data"][:], root["time"][:], root["end_time"][:], root["platform_name"][:]

    before = snapshot()
    gi.write_index(r, code_sha="a")
    gi.write_index(r, code_sha="b", overwrite=True, revision_note="first")
    gi.write_index(r, code_sha="c", overwrite=True, revision_note="second")
    for was, now in zip(before, snapshot()):
        assert (was == now).all()
    assert (snapshot()[0] == np.arange(600, dtype="float32").reshape(150, 4)).all()
