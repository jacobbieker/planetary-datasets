"""set_zstd_level: later appends compress at the new level, stored chunks read unchanged."""

from __future__ import annotations

import icechunk
import numpy as np
import pytest
import xarray as xr
import zarr

from planetary_datasets.common.store import set_zstd_level, write_to_icechunk


def step(t: int) -> xr.Dataset:
    rng = np.random.default_rng(t)
    return xr.Dataset(
        {"v": (("time", "y", "x"), rng.random((1, 16, 32)).astype("float32"))},
        coords={"time": [np.datetime64("2026-12-01T00:00") + np.timedelta64(t, "h")]},
    )


def levels(repo: icechunk.Repository, group: str = "") -> dict[str, int]:
    root = zarr.open_group(repo.readonly_session("main").store, mode="r", path=group)
    out = {}
    for _, node in root.members(max_depth=None):
        if isinstance(node, zarr.Array):
            blosc = [c for c in node.metadata.codecs if type(c).__name__ == "BloscCodec"]
            if blosc:
                out[node.path] = blosc[0].clevel
    return out


def read(repo: icechunk.Repository, group: str | None = None) -> xr.Dataset:
    return xr.open_zarr(repo.readonly_session("main").store, group=group, consolidated=False).load()


@pytest.fixture
def repo(tmp_path) -> icechunk.Repository:
    return icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path)))


def test_level_changes_and_old_and_new_steps_read_back(repo):
    write_to_icechunk(repo, step(0))
    assert set(levels(repo).values()) == {9}

    assert set_zstd_level(repo, 7) == ["v"]
    assert levels(repo)["v"] == 7

    write_to_icechunk(repo, step(1))
    stored = read(repo)
    expected = xr.concat([step(0), step(1)], dim="time")
    np.testing.assert_array_equal(stored["v"].values, expected["v"].values)
    assert levels(repo)["v"] == 7


def test_dry_run_writes_nothing_and_a_second_run_is_a_no_op(repo):
    write_to_icechunk(repo, step(0))
    commits = len(list(repo.ancestry(branch="main")))

    assert set_zstd_level(repo, 5, dry_run=True) == ["v"]
    assert levels(repo)["v"] == 9
    assert len(list(repo.ancestry(branch="main"))) == commits

    set_zstd_level(repo, 5)
    assert set_zstd_level(repo, 5) == []
    assert len(list(repo.ancestry(branch="main"))) == commits + 1


def test_only_the_named_group_changes(repo):
    write_to_icechunk(repo, step(0), group="a")
    write_to_icechunk(repo, step(0), group="b")

    assert set_zstd_level(repo, 6, group="a") == ["a/v"]
    assert levels(repo, "a")["a/v"] == 6
    assert levels(repo, "b")["b/v"] == 9

    write_to_icechunk(repo, step(1), group="a")
    assert read(repo, "a").sizes["time"] == 2


def test_out_of_range_level_is_refused(repo):
    write_to_icechunk(repo, step(0))
    with pytest.raises(ValueError):
        set_zstd_level(repo, 12)
