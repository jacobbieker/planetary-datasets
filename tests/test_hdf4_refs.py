"""HDF4 byte-range references: a tiny HDF4 file (3-D int16, float32, float64, zlib)."""

from __future__ import annotations

import dataclasses
import pathlib

import numpy as np
import pytest
import xarray as xr
from obspec_utils.registry import ObjectStoreRegistry
from obstore.store import LocalStore

from planetary_datasets.common.hdf4 import Hdf4Parser

FIXTURE = pathlib.Path(__file__).parent / "data" / "hdf4" / "tiny.hdf"


@pytest.fixture
def store(tmp_path):
    """The file's references written to an Icechunk store whose chunks stay in the file."""
    import icechunk
    from virtualizarr.manifests import ManifestArray

    registry = ObjectStoreRegistry({"file://": LocalStore()})
    group = Hdf4Parser()(f"file://{FIXTURE}", registry)._group
    variables = {}
    for name, array in group.arrays.items():
        dims = tuple(f"{name}_{i}" for i in range(len(array.shape)))
        bare = ManifestArray(
            metadata=dataclasses.replace(array.metadata, dimension_names=None),
            chunkmanifest=array.manifest,
        )
        variables[name] = xr.Variable(dims, bare)
    prefix = f"file://{FIXTURE.parent}/"
    config = icechunk.RepositoryConfig()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(prefix, icechunk.local_filesystem_store(str(FIXTURE.parent)))
    )
    repo = icechunk.Repository.create(
        icechunk.local_filesystem_storage(str(tmp_path / "repo")),
        config=config,
        authorize_virtual_chunk_access={prefix: None},
    )
    session = repo.writable_session("main")
    xr.Dataset(variables).vz.to_icechunk(session.store)
    session.commit("refs")
    return repo.readonly_session("main").store


def test_three_dimensional_arrays_parse():
    """Arrays of three dimensions get three dimension names instead of failing."""
    registry = ObjectStoreRegistry({"file://": LocalStore()})
    arrays = Hdf4Parser()(f"file://{FIXTURE}", registry)._group.arrays
    assert arrays["Optical_Depth"].shape == (2, 6, 8)
    assert arrays["Longitude"].shape == (6, 8)


def test_values_through_the_references_match_the_file(store):
    """Int16, float32 and float64 read back as written (floats are big-endian in HDF4)."""
    ds = xr.open_zarr(store, consolidated=False, mask_and_scale=False)
    rng = np.random.default_rng(0)
    depth = rng.integers(-5, 900, (2, 6, 8)).astype("int16")
    np.testing.assert_array_equal(ds.Optical_Depth.values, depth)
    np.testing.assert_array_equal(
        ds.Longitude.values, np.arange(48, dtype="float32").reshape(6, 8) * 0.25 + 100
    )
    np.testing.assert_allclose(ds.Scan_Time.values, np.linspace(9.9e8, 9.91e8, 48).reshape(6, 8))


def test_chunks_are_byte_ranges_of_the_original_file(store):
    """Nothing is copied: every chunk location is the HDF4 file itself."""
    import icechunk  # noqa: F401

    locations = set(store.session.all_virtual_chunk_locations())
    assert locations == {f"file://{FIXTURE}"}
