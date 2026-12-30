"""Which incoming append-axis values a store already holds."""

from __future__ import annotations

import time

import icechunk
import numpy as np
import xarray as xr

from planetary_datasets.common.store import already_stored, write_to_icechunk


def test_string_ids_match_np_isin():
    """Object ids give the same mask as ``np.isin``."""
    present = np.array(["a_n20", "b_n21", "c_snpp"], dtype=object)
    incoming = np.array(["b_n21", "d_n20", "a_n20"], dtype=object)
    assert already_stored(incoming, present).tolist() == [True, False, True]
    assert already_stored(incoming, present).tolist() == np.isin(incoming, present).tolist()


def test_datetimes_and_mixed_widths():
    """Non-object axes keep ``np.isin``; fixed-width strings match object ones."""
    times = np.array(["2026-01-01", "2026-01-02"], dtype="datetime64[ns]")
    assert already_stored(times[1:], times).tolist() == [True]
    assert already_stored(np.array(["x"]), np.array(["x", "y"], dtype=object)).tolist() == [True]


def test_many_string_ids_against_a_long_axis_is_fast():
    """A few thousand ids against a million stored is a hash lookup, not a nested loop."""
    present = np.array([f"2026-01-01T00:00:{i:09d}_n20" for i in range(1_000_000)], dtype=object)
    incoming = np.array([f"2026-01-01T00:00:{i:09d}_n20" for i in range(999_000, 1_004_000)])
    incoming = incoming.astype(object)
    began = time.monotonic()
    mask = already_stored(incoming, present)
    assert time.monotonic() - began < 10
    assert int(mask.sum()) == 1000


def test_a_partly_stored_granule_batch_writes_only_the_new_ids(tmp_path):
    """The writer drops the ids already stored and appends the rest."""
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path)))

    def batch(ids):
        return xr.Dataset(
            {"v": ("granule", np.arange(len(ids), dtype="float32"))},
            coords={"granule": np.array(ids, dtype=object)},
        )

    assert write_to_icechunk(repo, batch(["a", "b"]), append_dim="granule")
    assert write_to_icechunk(repo, batch(["b", "c"]), append_dim="granule")
    assert not write_to_icechunk(repo, batch(["a", "c"]), append_dim="granule")
    got = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert got["granule"].values.tolist() == ["a", "b", "c"]
