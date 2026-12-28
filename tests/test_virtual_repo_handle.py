"""Handles from ``open_virtual_repo`` bound their caches without persisting the bound."""

from __future__ import annotations

import icechunk

from planetary_datasets import config as config_module
from planetary_datasets.providers.virtualized import virtual_repo

PREFIX = "bkr/geo/handle_test.icechunk"
BUCKET = "s3://noaa-example-pds"


def _open(local_config, **kwargs):
    return virtual_repo.open_virtual_repo(
        PREFIX, virtual_buckets=BUCKET, split_size=24, config=local_config, **kwargs
    )


def test_a_created_store_persists_its_layout_but_not_the_handle_caches(local_config):
    """Containers and splitting are saved; the bounded caches stay on the handle."""
    repo = _open(local_config)
    caching = repo.config.caching
    assert caching.num_snapshot_nodes == config_module.DEFAULT_CACHED_SNAPSHOT_NODES
    assert caching.num_chunk_refs == config_module.DEFAULT_CACHED_CHUNK_REFS
    assert BUCKET + "/" in repo.config.virtual_chunk_containers

    stored = icechunk.Repository.fetch_config(local_config.icechunk_storage(PREFIX))
    assert stored is not None
    assert stored.caching is None, "the handle's bound must never reach the repository"
    assert BUCKET + "/" in stored.virtual_chunk_containers
    assert stored.manifest is not None and stored.manifest.splitting is not None


def test_reopening_an_existing_store_is_bounded_and_keeps_its_containers(local_config):
    """Opening again, creating or not, is bounded and never saves the bound."""
    _open(local_config)
    for create in (True, False):
        repo = _open(local_config, create=create)
        assert repo.config.caching.num_snapshot_nodes == (
            config_module.DEFAULT_CACHED_SNAPSHOT_NODES
        )
        assert BUCKET + "/" in repo.config.virtual_chunk_containers
    stored = icechunk.Repository.fetch_config(local_config.icechunk_storage(PREFIX))
    assert stored.caching is None


def test_a_store_with_huge_manifests_keeps_the_default_chunk_ref_cache(local_config):
    """The chunk-reference exemption applies; the snapshot bound still does."""
    repo = virtual_repo.open_virtual_repo(
        "bkr/mrms/handle_test.icechunk", virtual_buckets=BUCKET, config=local_config
    )
    assert repo.config.caching.num_chunk_refs is None
    assert repo.config.caching.num_snapshot_nodes == config_module.DEFAULT_CACHED_SNAPSHOT_NODES


def test_virtual_chunks_read_through_both_handles(local_config, tmp_path):
    """The reopened (created) and plain-opened handles both keep their chunk credentials."""
    import numpy as np
    import zarr

    source = tmp_path / "source"
    source.mkdir()
    values = np.arange(4, dtype="<f4")
    (source / "data.bin").write_bytes(b"pad!" + values.tobytes())
    bucket = f"file://{source}/"

    def open_store(create):
        return virtual_repo.open_virtual_repo(
            PREFIX, virtual_buckets=bucket, config=local_config, create=create
        )

    session = open_store(True).writable_session("main")
    array = zarr.create_array(
        session.store, name="v", shape=(4,), chunks=(4,), dtype="<f4", compressors=None
    )
    session.store.set_virtual_ref("v/c/0", f"{bucket}data.bin", offset=4, length=values.nbytes)
    session.commit("one virtual chunk")
    del array

    for create in (True, False):
        store = open_store(create).readonly_session("main").store
        np.testing.assert_array_equal(zarr.open_array(store, path="v", mode="r")[:], values)
