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
    gi.write_index(r, code_sha="b", overwrite=True)
    root = zarr.open_group(r.readonly_session("main").store, mode="r")
    assert root[gi.GROUP].attrs["code_sha"] == "b"
