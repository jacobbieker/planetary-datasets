"""Write guards: level alignment, partial appends, axis soundness and revisions."""

from __future__ import annotations

import json

import icechunk
import numpy as np
import pytest
import xarray as xr
import zarr

from planetary_datasets.common.store import (
    ALIGNMENT_COORDS,
    StoreReadError,
    record_revision,
    write_to_icechunk,
)
from planetary_datasets.common.densify import axis_problems
from planetary_datasets.providers.ifs import check_level_order

LEVELS = np.array([1.0, 500.0, 1000.0])


def day(t: int, levels: np.ndarray = LEVELS) -> xr.Dataset:
    return xr.Dataset(
        {"v": (("time", "pressure_level"), np.full((1, levels.size), float(t)))},
        coords={
            "time": np.array([np.datetime64("2026-12-01T00:00") + np.timedelta64(t, "D")]),
            "pressure_level": levels,
        },
    )


def repo_at(tmp_path) -> icechunk.Repository:
    return icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path)))


def test_a_reversed_pressure_level_axis_is_refused_when_alignment_names_it(tmp_path):
    repo = repo_at(tmp_path)
    assert write_to_icechunk(repo, day(0), alignment_coords=("pressure_level",))
    assert not write_to_icechunk(repo, day(1, LEVELS[::-1]), alignment_coords=("pressure_level",))
    assert write_to_icechunk(repo, day(1), alignment_coords=("pressure_level",))


def test_the_default_alignment_is_unchanged_for_other_providers(tmp_path):
    assert "pressure_level" not in ALIGNMENT_COORDS


def test_a_partial_append_is_not_built_on(tmp_path):
    repo = repo_at(tmp_path)
    assert write_to_icechunk(repo, day(0))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="r+")
    root.create_array("w", shape=(1,), dtype="f4", dimension_names=("time",))
    session.commit("array added with a short axis")
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+")["v"].resize((2, 3))
    session.commit("partial append")
    with pytest.raises(StoreReadError):
        write_to_icechunk(repo, day(2))

    assert any("differ from the time length" in problem for problem in axis_problems(repo))


def test_axis_problems_names_unsorted_and_duplicated_time(tmp_path):
    repo = repo_at(tmp_path)
    for t in (0, 2, 1):
        assert write_to_icechunk(repo, day(t))
    assert any("not ascending" in problem for problem in axis_problems(repo))
    repo = repo_at(tmp_path / "ok")
    for t in (0, 1):
        write_to_icechunk(repo, day(t))
    assert axis_problems(repo) == []


def test_record_revision_appends_to_the_list_without_touching_data(tmp_path):
    repo = repo_at(tmp_path)
    write_to_icechunk(repo, day(0))
    record_revision(repo, "first", {"license": "x"})
    record_revision(repo, "second")
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root.attrs["license"] == "x"
    assert [r["change"] for r in json.loads(root.attrs["revisions"])] == ["first", "second"]
    assert xr.open_zarr(repo.readonly_session("main").store, consolidated=False).sizes["time"] == 1


def test_level_order_check_ignores_nan_and_warns_without_geopotential():
    data = _profile([470000.0, 5000.0, 800.0], [1.0, 500.0, 1000.0])
    data["geopotential"][:, 0] = np.nan
    check_level_order(data)
    check_level_order(xr.Dataset({"t": (("pressure_level",), [1.0, 2.0])}))


def _profile(order_of_z: list[float], labels: list[float]) -> xr.Dataset:
    values = np.array(order_of_z)[:, None] * np.ones((1, 2))
    return xr.Dataset(
        {"geopotential": (("pressure_level", "x"), values)}, coords={"pressure_level": labels}
    )


def test_level_order_check_accepts_geopotential_falling_with_pressure():
    check_level_order(_profile([470000.0, 5000.0, 800.0], [1.0, 500.0, 1000.0]))
    check_level_order(_profile([800.0, 5000.0, 470000.0], [1000.0, 500.0, 1.0]))


def test_level_order_check_refuses_a_reversed_slab():
    with pytest.raises(ValueError, match="reversed"):
        check_level_order(_profile([800.0, 5000.0, 470000.0], [1.0, 500.0, 1000.0]))


def test_level_order_check_warns_when_it_cannot_judge():
    from loguru import logger

    messages = []
    handle = logger.add(lambda message: messages.append(str(message)), level="WARNING")
    try:
        check_level_order(xr.Dataset({"t": (("pressure_level",), [1.0, 2.0])}))
        data = _profile([470000.0, 5000.0, 800.0], [1.0, 500.0, 1000.0])
        data["geopotential"][:] = np.nan
        check_level_order(data)
    finally:
        logger.remove(handle)
    assert any("no geopotential" in m for m in messages)
    assert any("all NaN" in m for m in messages)
