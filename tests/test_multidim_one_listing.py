"""An append lists the store's arrays once, and writes what it wrote before.

Products sharing a store (EarthCARE's) hold thousands of arrays, and every
``group.array_keys()`` or ``group[name]`` parses array metadata, so the append looks them up
from one listing. The stores written are compared with ``multidim_before``'s.
"""

import icechunk
import multidim_before as before
import numpy as np
import xarray as xr
import zarr
from test_multidim_low_memory import _same_store

from planetary_datasets.common import multidim


def _product(prefix: str, rows: int, bins: int, seed: int, extra: bool = False) -> xr.Dataset:
    rng = np.random.default_rng(seed)
    along, frame = f"{prefix}_along_track", f"{prefix}_frame"
    variables = {
        f"{prefix}_value": ((along, f"{prefix}_bin"), rng.random((rows, bins)).astype("float32")),
        f"{prefix}_flag": (along, rng.integers(0, 5, rows).astype("int16"), {"_FillValue": 9}),
        f"{prefix}_frame_key": (frame, np.array([f"{prefix}{seed}"], dtype=object)),
        f"{prefix}_orbit": (frame, np.array([seed], dtype="int32")),
    }
    if extra:
        variables[f"{prefix}_later"] = (along, rng.random(rows))
    return xr.Dataset(variables)


def _partitions():
    """Two products appending in turn; one's fixed dimension grows, one gains a column."""
    return [
        (_product("a", 5, 3, 1), "a"),
        (_product("b", 4, 2, 2), "b"),
        (_product("a", 3, 4, 3), "a"),
        (_product("b", 6, 2, 4, extra=True), "b"),
        (_product("a", 2, 2, 5).drop_vars("a_flag"), "a"),
        (_product("b", 3, 2, 6), "b"),
    ]


def _repo(path) -> icechunk.Repository:
    return icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))


def test_products_sharing_a_store_write_what_they_did_before(tmp_path):
    """Interleaved products, a growing fixed dimension and new columns store as before."""
    new_repo, old_repo = _repo(tmp_path / "new"), _repo(tmp_path / "old")
    for ds, prefix in _partitions():
        fixed = [f"{prefix}_bin"]
        multidim.append_partition(new_repo, ds.copy(deep=True), None, fixed_dims=fixed)
        before.append_partition(old_repo, ds.copy(deep=True), None, fixed_dims=fixed)
    _same_store(new_repo, old_repo)


def test_an_append_parses_array_metadata_a_bounded_number_of_times(tmp_path, monkeypatch):
    """Two listings an append, and a lookup by name only for a column it creates."""
    repo = _repo(tmp_path)
    for ds, prefix in _partitions()[:4]:
        multidim.append_partition(repo, ds, None, fixed_dims=[f"{prefix}_bin"])
    listings, lookups = [], []
    arrays, getitem = zarr.Group.arrays, zarr.Group.__getitem__

    def counted_arrays(self):
        listings.append(1)
        return arrays(self)

    def counted_getitem(self, key):
        lookups.append(key)
        return getitem(self, key)

    monkeypatch.setattr(zarr.Group, "arrays", counted_arrays)
    monkeypatch.setattr(zarr.Group, "__getitem__", counted_getitem)
    ds = _product("a", 4, 4, 7, extra=True)
    multidim.append_partition(repo, ds, None, fixed_dims=["a_bin"])
    # One listing to check the store, one in the writable group; the before version listed
    # once per fixed dimension twice over, once per growing dimension and three times more.
    assert len(listings) <= 2
    # Only the column new to the store is looked up by name, once created.
    assert lookups == ["a_later"]
    stored = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert stored["a_value"].shape == (12, 4)
    assert stored["b_value"].shape == (10, 2)
