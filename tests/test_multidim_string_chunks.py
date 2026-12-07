"""String arrays are chunked like the others, and a store's tiny string chunks are repaired."""

import icechunk
import numpy as np
import pytest
import xarray as xr
import zarr
from icechunk.xarray import to_icechunk

from planetary_datasets.common import multidim
from planetary_datasets.common.multidim import append_partition


@pytest.fixture
def repo(tmp_path):
    """An empty local repository."""
    return icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "s")))


def rows(n: int, start: int = 0) -> xr.Dataset:
    """``n`` observations with a station string and a value, from ``start``."""
    return xr.Dataset(
        {
            "station": ("obs", np.array([f"s{i}" for i in range(start, start + n)], dtype=object)),
            "value": ("obs", np.arange(start, start + n, dtype="float64")),
        }
    )


def group(repo) -> zarr.Group:
    """The store's root group, read-only."""
    return zarr.open_group(repo.readonly_session("main").store, mode="r")


def tiny_chunked_store(repo, n: int) -> None:
    """A store whose strings were written one row per chunk, as xarray used to choose."""
    session = repo.writable_session("main")
    to_icechunk(rows(n), session, mode="w-", encoding={"station": {"chunks": (1,)}})
    session.commit("tiny chunks")


def test_a_one_row_first_partition_does_not_set_the_string_chunk(repo):
    """Regression: one-row string chunks broke ICOADS's commits.

    Its first month had one report, so its strings took 124 million one-row chunks and a
    commit outgrew icechunk's 2 GiB manifest limit.
    """
    append_partition(repo, rows(1), "p0")
    assert group(repo)["station"].chunks == (multidim._string_rows(),)


def test_tiny_string_chunks_are_rechunked_before_the_next_append(repo, monkeypatch):
    """Strings in many one-row chunks are rewritten, values kept, before appending."""
    monkeypatch.setattr(multidim, "RECHUNK_MIN_CHUNKS", 3)
    tiny_chunked_store(repo, 5)
    assert append_partition(repo, rows(2, start=5), "p1")
    stored = group(repo)
    assert stored["station"].chunks == (multidim._string_rows(),)
    assert multidim.RECHUNKING not in "".join(stored.array_keys())
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert list(ds["station"].values) == [f"s{i}" for i in range(7)]
    np.testing.assert_array_equal(ds["value"].values, np.arange(7.0))


def test_few_small_chunks_are_left_alone(repo):
    """A handful of small chunks is not worth a rewrite."""
    tiny_chunked_store(repo, 5)
    assert append_partition(repo, rows(2, start=5), "p1")
    assert group(repo)["station"].chunks == (1,)


def test_an_interrupted_rechunk_is_finished(repo):
    """A copy left without its move into place is moved by the next append."""
    tiny_chunked_store(repo, 5)
    # The copy committed, the move into place not.
    session = repo.writable_session("main")
    store = zarr.open_group(session.store, mode="a")
    old = store["station"]
    copy = store.create_array(
        "station" + multidim.RECHUNKING,
        shape=old.shape,
        chunks=(multidim._string_rows(),),
        dtype=old.dtype,
        fill_value=old.fill_value,
        dimension_names=old.metadata.dimension_names,
        attributes=dict(old.attrs),
    )
    copy[:] = old[:]
    del store["station"]
    session.commit("copy")
    assert append_partition(repo, rows(2, start=5), "p1")
    stored = group(repo)
    assert sorted(stored.array_keys()) == ["station", "value"]
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert list(ds["station"].values) == [f"s{i}" for i in range(7)]


def test_rechunk_reads_through_a_handle_with_a_large_cache(repo, monkeypatch):
    """Regression: ``reopen`` kept the 2 million reference cache, so ICOADS crawled."""
    opened = []
    real_open = icechunk.Repository.open

    def spy(storage, config=None, **kwargs):
        opened.append(config.caching.num_chunk_refs)
        return real_open(storage, config=config, **kwargs)

    monkeypatch.setattr(icechunk.Repository, "open", spy)
    monkeypatch.setattr(multidim, "RECHUNK_MIN_CHUNKS", 3)
    tiny_chunked_store(repo, 5)
    assert append_partition(repo, rows(2, start=5), "p1")
    assert opened == [multidim.RECHUNK_CACHED_CHUNK_REFS]
