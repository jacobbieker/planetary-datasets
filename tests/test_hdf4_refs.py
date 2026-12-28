"""HDF4 byte-range references through VirtualiZarr's HDF4Parser (2.9) on tiny HDF4 files."""

from __future__ import annotations

import pathlib
import re

import numpy as np
import pytest
import virtualizarr as vz
import xarray as xr
import zarr
from obspec_utils.registry import ObjectStoreRegistry
from obstore.store import LocalStore

DATA = pathlib.Path(__file__).parent / "data" / "hdf4"
TINY = DATA / "tiny.hdf"  # 3-D int16, float32, float64, all zlib, no recorded fill
MIXED = DATA / "rle.hdf"  # an RLE-compressed array and a plain float32 with a _FillValue

pytestmark = pytest.mark.skipif(
    not hasattr(vz.parsers, "HDF4Parser"), reason="needs virtualizarr with the HDF4 parser"
)


def registry() -> ObjectStoreRegistry:
    """A registry reading local files."""
    return ObjectStoreRegistry({"file://": LocalStore()})


def open_virtual(path: pathlib.Path, **kwargs) -> xr.Dataset:
    """The file opened through the real ``open_virtual_dataset`` flow."""
    return vz.open_virtual_dataset(
        f"file://{path}", registry=registry(), parser=vz.parsers.HDF4Parser(**kwargs)
    )


@pytest.fixture
def store(tmp_path):
    """The file's references written to an Icechunk store whose chunks stay in the file."""
    import icechunk

    prefix = f"file://{DATA}/"
    config = icechunk.RepositoryConfig()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(prefix, icechunk.local_filesystem_store(str(DATA)))
    )
    repo = icechunk.Repository.create(
        icechunk.local_filesystem_storage(str(tmp_path / "repo")),
        config=config,
        authorize_virtual_chunk_access={prefix: icechunk.credentials.LocalFileSystemAccess},
    )
    session = repo.writable_session("main")
    open_virtual(TINY).vz.to_icechunk(session.store)
    session.commit("refs")
    return repo.readonly_session("main").store


def test_each_array_has_its_own_dimensions():
    """Arrays of different shapes (and of three dimensions) open together without clashes."""
    ds = open_virtual(TINY)
    assert ds["Optical_Depth"].shape == (2, 6, 8) and len(ds["Optical_Depth"].dims) == 3
    assert ds["Longitude"].shape == (6, 8)
    assert not set(ds["Longitude"].dims) & set(ds["Optical_Depth"].dims)


def test_values_through_the_references_match_the_file(store):
    """Int16, float32 and float64 read back as written (HDF4 floats are big-endian)."""
    ds = xr.open_zarr(store, consolidated=False, mask_and_scale=False)
    rng = np.random.default_rng(0)
    np.testing.assert_array_equal(
        ds.Optical_Depth.values, rng.integers(-5, 900, (2, 6, 8)).astype("int16")
    )
    np.testing.assert_array_equal(
        ds.Longitude.values, np.arange(48, dtype="float32").reshape(6, 8) * 0.25 + 100
    )
    np.testing.assert_allclose(ds.Scan_Time.values, np.linspace(9.9e8, 9.91e8, 48).reshape(6, 8))


def test_chunks_are_byte_ranges_of_the_original_file(store):
    """Nothing is copied: every chunk location is the HDF4 file itself."""
    assert set(store.session.all_virtual_chunk_locations()) == {f"file://{TINY}"}


def test_float_fill_is_never_zero():
    """A float array's fill is the source's, or the HDF4 library's default, not 0."""
    arrays = vz.parsers.HDF4Parser(skip_variables=["Rle"])(f"file://{MIXED}", registry())
    plain = zarr.open_group(arrays, mode="r")["Plain"]
    assert plain.metadata.fill_value == -999.0
    default = zarr.open_group(vz.parsers.HDF4Parser()(f"file://{TINY}", registry()), mode="r")[
        "Longitude"
    ]
    assert default.metadata.fill_value == 9.969209968386869e36


def test_unsupported_compression_is_refused_unless_skipped():
    """RLE (and szip) arrays raise, naming the array and how to skip it."""
    message = re.compile(r"Cannot virtualize 'Rle'.*run-length compression is not supported", re.S)
    with pytest.raises(ValueError, match=message):
        vz.parsers.HDF4Parser()(f"file://{MIXED}", registry())
    kept = vz.parsers.HDF4Parser(skip_variables=["Rle"])(f"file://{MIXED}", registry())
    assert list(zarr.open_group(kept, mode="r").array_keys()) == ["Plain"]
