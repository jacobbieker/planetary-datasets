"""The densify script's axis choice and its readback against the old snapshot."""

from __future__ import annotations

import importlib.util
import pathlib

import zarr

from planetary_datasets.common.densify import axis_problems, densify_append_axis

HERE = pathlib.Path(__file__).parent


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


build = _load("densify_fixture", HERE / "test_densify.py").build
script = _load("densify_stores", HERE.parent / "scripts" / "densify_stores.py")


def test_dim_is_the_unsorted_axis_and_readback_is_clean(tmp_path):
    """A moved store passes the spot check; a corrupted one is caught."""
    repo = build(tmp_path / "s")
    group = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    assert script.pick_dim(group) == "time"
    _, summary = densify_append_axis(repo, "time")
    tip = repo.lookup_branch("main")
    assert axis_problems(repo, "time") == []
    assert script.spot_check(repo, summary["snapshot"], "time", tip) == []
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+", zarr_format=3)["full"][:] = -1.0
    session.commit("corrupt")
    bad = repo.lookup_branch("main")
    assert script.spot_check(repo, summary["snapshot"], "time", bad) != []
    group = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    assert script.pick_dim(group) is None
