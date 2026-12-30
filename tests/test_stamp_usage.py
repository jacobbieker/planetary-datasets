"""The usage texts name the right array, group and read count."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import icechunk
import zarr


def _script():
    path = Path(__file__).resolve().parents[1] / "scripts" / "stamp_usage.py"
    spec = importlib.util.spec_from_file_location("stamp_usage", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _root():
    repo = icechunk.Repository.create(icechunk.in_memory_storage())
    return zarr.open_group(repo.writable_session("main").store, mode="w", zarr_format=3)


def test_chunks_none_names_the_largest_array():
    """The text names the array with most chunks and a one-step-per-task chunks dict."""
    root = _root()
    root.create_array(
        "rad", shape=(4, 8, 8), chunks=(1, 2, 2), dtype="int16", dimension_names=("t", "y", "x")
    )
    root.create_array("t", shape=(4,), chunks=(4,), dtype="int64", dimension_names=("t",))
    text = _script().chunks_none_text(root)
    assert "chunks=None" in text and "64 tasks for rad" in text
    assert "{'t': 1, 'y': -1, 'x': -1}" in text


def test_one_group_names_a_file_group():
    """The example group is a file group three levels down."""
    root = _root()
    root.create_group("2019/03/07542/PRODUCT")
    root.create_group("2019/03/07543/PRODUCT")
    text = _script().one_group_text(root)
    assert "group='2019/03/07542'" in text


def test_per_group_coords_counts_reads():
    """Every one-value-per-chunk index coordinate counts its length in reads."""
    root = _root()
    for name in ("a/instant", "b/instant"):
        group = root.create_group(name)
        group.create_array(
            "init_time", shape=(5,), chunks=(1,), dtype="int64", dimension_names=("init_time",)
        )
    text = _script().per_group_coords_text(root)
    assert "10 small reads" in text and "group='a/instant'" in text
