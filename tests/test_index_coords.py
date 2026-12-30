"""Rewriting one-value-per-chunk index coordinates into large chunks."""

from __future__ import annotations

import icechunk
import numpy as np
import pytest
import xarray as xr
import zarr

from planetary_datasets.common.index_coords import (
    IndexCoordError,
    index_coords,
    rechunk_index_coords,
)

RUNS = 7


def build(path) -> icechunk.Repository:
    """Two groups whose ``init_time`` grew one run per append, and a string ``granule``."""
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    for group in ("a/instant", "b/max"):
        g = root.create_group(group)
        t = g.create_array(
            "init_time", shape=(RUNS,), chunks=(1,), dtype="int64", dimension_names=("init_time",)
        )
        t[:] = np.arange(RUNS) * 3600
        t.attrs.update({"units": "seconds since 2026-01-01", "calendar": "proleptic_gregorian"})
        v = g.create_array(
            "v",
            shape=(RUNS, 2),
            chunks=(1, 2),
            dtype="float32",
            fill_value=np.nan,
            dimension_names=("init_time", "x"),
        )
        v[:] = np.arange(RUNS * 2, dtype="float32").reshape(RUNS, 2)
        g.create_array("x", shape=(2,), chunks=(2,), dtype="int64", dimension_names=("x",))
    s = root.create_group("s")
    gr = s.create_array(
        "granule", shape=(5,), chunks=(1,), dtype="str", dimension_names=("granule",)
    )
    gr[:] = [f"g{i}" for i in range(5)]
    session.commit("x")
    return repo


def test_finds_only_split_index_coordinates(tmp_path):
    """Single-chunk coordinates and data variables are left out."""
    repo = build(tmp_path / "s")
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert index_coords(root) == ["a/instant/init_time", "b/max/init_time", "s/granule"]


def test_rewrite_keeps_values_and_metadata(tmp_path):
    """Values, attributes and dims survive; chunks grow; data variables are untouched."""
    repo = build(tmp_path / "s")
    tip = repo.lookup_branch("main")
    summary = rechunk_index_coords(repo, chunk=64)
    assert summary["chunks_before"] == 2 * RUNS + 5 and summary["chunks_after"] == 3
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    t = root["a/instant/init_time"]
    assert t.chunks == (64,) and t[:].tolist() == [i * 3600 for i in range(RUNS)]
    assert t.attrs["units"] == "seconds since 2026-01-01"
    assert root["s/granule"][:].tolist() == [f"g{i}" for i in range(5)]
    assert root["a/instant/v"].chunks == (1, 2)
    assert index_coords(root, 64) == []
    assert "revisions" in root.attrs and tip in root.attrs["revisions"]
    ds = xr.open_zarr(repo.readonly_session("main").store, group="a/instant", consolidated=False)
    assert ds["init_time"].values[1] == np.datetime64("2026-01-01T01:00")
    # The coordinate still appends.
    session = repo.writable_session("main")
    g = zarr.open_group(session.store, mode="r+")["a/instant"]
    g["init_time"].resize((RUNS + 1,))
    g["init_time"][RUNS] = RUNS * 3600
    session.commit("append")
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root["a/instant/init_time"][:].tolist() == [i * 3600 for i in range(RUNS + 1)]


def test_dry_run_writes_nothing(tmp_path):
    """Without commit the plan is returned and the branch does not move."""
    repo = build(tmp_path / "s")
    tip = repo.lookup_branch("main")
    summary = rechunk_index_coords(repo, commit=False)
    assert len(summary["paths"]) == 3 and repo.lookup_branch("main") == tip


def test_paths_limit_the_rewrite(tmp_path):
    """Only the coordinates named are rewritten; others keep their chunks."""
    repo = build(tmp_path / "s")
    rechunk_index_coords(repo, paths=["s/granule"])
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root["s/granule"].chunks[0] > 1 and root["a/instant/init_time"].chunks == (1,)
    with pytest.raises(IndexCoordError):
        rechunk_index_coords(repo, paths=["a/instant/v"])


def test_a_racing_commit_fails_the_rewrite(tmp_path, monkeypatch):
    """The commit does not rebase: a writer committing meanwhile makes it fail."""
    from planetary_datasets.common import index_coords as module

    repo = build(tmp_path / "s")
    real = module.check_rewrite

    def race(*args, **kwargs):
        session = repo.writable_session("main")
        zarr.open_group(session.store, mode="r+").attrs["other"] = 1
        session.commit("other writer")
        module.check_rewrite = real
        return real(*args, **kwargs)

    monkeypatch.setattr(module, "check_rewrite", race)
    with pytest.raises(Exception):  # noqa: B017 - icechunk's conflict error
        rechunk_index_coords(repo)
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root["a/instant/init_time"].chunks == (1,)


def test_rebase_passes_commits_to_other_groups(tmp_path, monkeypatch):
    """With rebase, a commit to another group meanwhile does not stop the rewrite."""
    from planetary_datasets.common import index_coords as module

    repo = build(tmp_path / "s")
    real = module.check_rewrite

    def race(*args, **kwargs):
        session = repo.writable_session("main")
        g = zarr.open_group(session.store, mode="r+")["b/max"]
        g["v"][0] = [99.0, 99.0]
        session.commit("other group's writer")
        module.check_rewrite = real
        return real(*args, **kwargs)

    monkeypatch.setattr(module, "check_rewrite", race)
    rechunk_index_coords(repo, paths=["a/instant/init_time"], rebase=True)
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root["a/instant/init_time"].chunks[0] > 1
    assert root["b/max/v"][0].tolist() == [99.0, 99.0]
    assert "revisions" in root["a"].attrs and "revisions" not in root.attrs
