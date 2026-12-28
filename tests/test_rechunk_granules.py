"""Rechunking a granule store into time order, against a small out-of-order store."""

from __future__ import annotations

import icechunk
import numpy as np
import pytest
import zarr

from planetary_datasets.common import granule_index as gi
from planetary_datasets.common import rechunk_granules as rg

UNITS = {"units": "seconds since 1970-01-01", "calendar": "standard"}


def _repo(path):
    return icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))


@pytest.fixture
def source(tmp_path):
    """A three-block out-of-order granule store with a padded 3-D array."""
    repo = _repo(tmp_path / "src")
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w")
    rng = np.random.default_rng(1)
    blocks = [np.sort(rng.integers(0, 10_000, n)) + 10_000 * k for k, n in enumerate((70, 50, 30))]
    time = np.concatenate(blocks[::-1]).astype("int64")
    t = root.create_array("time", shape=time.shape, dtype="int64", chunks=(10,))
    t[:] = time
    t.attrs.update(UNITS)
    e = root.create_array("end_time", shape=time.shape, dtype="int64", chunks=(10,))
    e[:] = time + 100
    e.attrs.update(UNITS)
    p = root.create_array("platform_name", shape=time.shape, dtype="<U7", chunks=(10,))
    p[:] = np.repeat(["MetOp-C", "MetOp-B", "MetOp-A"], (30, 50, 70)).astype("<U7")
    d = root.create_array(
        "data",
        shape=(150, 6, 3),
        dtype="float32",
        chunks=(10, 6, 3),
        fill_value=0.0,
        dimension_names=("time", "y", "x"),
        compressors=zarr.codecs.BloscCodec(cname="zstd", clevel=3, shuffle="bitshuffle"),
    )
    d[:] = rng.normal(size=(150, 6, 3)).astype("float32")
    d.attrs.update({"units": "K", "long_name": "data"})
    root.attrs.update({"title": "fixture"})
    session.commit("data")
    return repo, time


def _open(repo):
    return zarr.open_group(repo.readonly_session("main").store, mode="r")


@pytest.mark.parametrize("layout", [rg.Layout(1), rg.Layout(4), rg.Layout(1, 8), rg.Layout(3, 6)])
def test_rechunk_is_sorted_equal_and_indexed(source, tmp_path, layout):
    """Values, metadata and chunking survive; the axis is ascending; the index is rebuilt."""
    src_repo, time = source
    dst_repo = _repo(tmp_path / "dst")
    rg.rechunk(src_repo, dst_repo, layout, code_sha="abc", batch=16, commit_every=2, workers=2)
    src, dst = _open(src_repo), _open(dst_repo)
    order = np.lexsort((np.arange(len(time)), time))
    assert (np.diff(dst["time"][:]) >= 0).all()
    for name in ("time", "end_time", "platform_name", "data"):
        np.testing.assert_array_equal(dst[name][:], src[name][:][order])
        assert dst[name].dtype == src[name].dtype
        assert dict(dst[name].attrs) == dict(src[name].attrs)
        assert dst[name].chunks[0] == layout.granules_per_chunk
    assert dst["data"].fill_value == src["data"].fill_value
    assert dst["data"].metadata.dimension_names == ("time", "y", "x")
    assert dst["data"].shards == (
        None if layout.shard_granules is None else (layout.shard_granules, 6, 3)
    )
    assert dict(dst.attrs)["title"] == "fixture"
    assert dict(dst.attrs)[rg.PROGRESS_ATTR]["rows_written"] == 150
    index = dst[gi.GROUP]
    assert index.attrs["count"] == 150
    assert index.attrs["out_of_order_blocks"] == 0
    assert index.attrs["chunk_length"] == layout.granules_per_chunk
    assert (np.diff(index["time"][:]) >= 0).all()


def test_limit_and_offset_copy_a_slice_of_the_sorted_order(source, tmp_path):
    """A slice of the sorted order is copied."""
    src_repo, time = source
    dst_repo = _repo(tmp_path / "dst")
    rg.rechunk(src_repo, dst_repo, rg.Layout(2), code_sha="abc", offset=20, limit=40, batch=8)
    dst = _open(dst_repo)
    order = np.lexsort((np.arange(len(time)), time))[20:60]
    np.testing.assert_array_equal(dst["data"][:], _open(src_repo)["data"][:][order])


def test_resume_picks_up_after_the_last_commit(source, tmp_path):
    """A half-copied destination continues from its recorded progress."""
    src_repo, _ = source
    dst_repo = _repo(tmp_path / "dst")
    session = dst_repo.writable_session("main")
    src = _open(src_repo)
    root = zarr.open_group(session.store, mode="w")
    for name in ("time", "end_time", "platform_name", "data"):
        rg._create_like(root, name, src[name], rg.Layout(2), 150)
    order = rg.granule_order(src)
    for name in ("time", "end_time", "platform_name", "data"):
        root[name][:20] = src[name][:][order[:20]]
    snapshot = src_repo.lookup_branch("main")
    root.attrs.update(
        {rg.PROGRESS_ATTR: {"source_snapshot": snapshot, "rows_written": 20, "rows_total": 150}}
    )
    session.commit("partial")
    rg.rechunk(src_repo, dst_repo, rg.Layout(2), code_sha="abc", batch=16)
    np.testing.assert_array_equal(_open(dst_repo)["data"][:], src["data"][:][order])


def test_layout_validation():
    """Bad layouts are refused."""
    with pytest.raises(ValueError):
        rg.Layout(0)
    with pytest.raises(ValueError):
        rg.Layout(4, 6)
