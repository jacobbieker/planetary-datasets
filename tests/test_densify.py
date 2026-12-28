"""Dense sorted append axis: out-of-order rows and end-aligned short arrays."""

from __future__ import annotations

import json

import icechunk
import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr

from planetary_datasets.common.densify import DenseLayoutError, axis_problems, densify_append_axis

X = 3
#: Axis as written: block A ascending, then block B (earlier, 3-hourly) appended after it.
TIMES = pd.to_datetime(
    ["2020-01-05", "2020-01-06", "2020-01-07", "2020-01-01", "2020-01-02", "2020-01-03"]
)
SHORT = 3  # "late" variable written for block B only


def build(path) -> icechunk.Repository:
    """A store whose axis jumps back and which holds a variable for the last SHORT rows."""
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    t = root.create_array(
        "time", shape=(len(TIMES),), chunks=(1,), dtype="int64", dimension_names=("time",)
    )
    t.attrs.update({"units": "days since 1970-01-01", "calendar": "proleptic_gregorian"})
    t[:] = ((TIMES - pd.Timestamp("1970-01-01")) / pd.Timedelta(1, "D")).astype("int64")
    full = root.create_array(
        "full",
        shape=(len(TIMES), X),
        chunks=(1, X),
        dtype="float32",
        fill_value=np.nan,
        dimension_names=("time", "x"),
    )
    full[:] = np.arange(len(TIMES) * X, dtype="float32").reshape(len(TIMES), X)
    late = root.create_array(
        "late",
        shape=(SHORT, X),
        chunks=(1, X),
        dtype="float32",
        fill_value=np.nan,
        dimension_names=("time", "x"),
    )
    late[:] = 1000 + np.arange(SHORT * X, dtype="float32").reshape(SHORT, X)
    session.commit("initial")
    return repo


def test_problems_found_then_fixed(tmp_path):
    """The unsorted axis and the short array are reported, and gone after densify."""
    repo = build(tmp_path / "s")
    problems = axis_problems(repo)
    assert any("not ascending" in p for p in problems) and any("differ" in p for p in problems)
    before = repo.lookup_branch("main")
    _, summary = densify_append_axis(repo)
    assert summary["snapshot"] == before and summary["short"] == {"late": SHORT}
    assert axis_problems(repo) == []
    assert repo.lookup_branch("main") != before  # a new commit; the old one stays reachable
    assert before in {s.id for s in repo.ancestry(branch="main")}


def test_every_value_at_its_true_time(tmp_path):
    """Full rows follow their times; short rows land on the last SHORT original times."""
    repo = build(tmp_path / "s")
    densify_append_axis(repo)
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert ds.time.to_index().is_monotonic_increasing and ds.sizes["time"] == len(TIMES)
    for i, when in enumerate(TIMES):
        np.testing.assert_array_equal(
            ds.full.sel(time=when).values, np.arange(i * X, (i + 1) * X, dtype="float32")
        )
    for j in range(SHORT):
        when = TIMES[len(TIMES) - SHORT + j]
        np.testing.assert_array_equal(
            ds.late.sel(time=when).values, 1000 + np.arange(j * X, (j + 1) * X, dtype="float32")
        )
    absent = ds.late.sel(time=TIMES[:3]).values  # never had values: fill, not data
    assert np.isnan(absent).all() or (absent == 0).all()
    # value counts conserved
    assert int((ds.full.notnull()).sum()) == len(TIMES) * X


def test_revisions_attribute_names_corrected_snapshot(tmp_path):
    """The commit records which snapshot it corrects, and a second run appends a record."""
    repo = build(tmp_path / "s")
    before = repo.lookup_branch("main")
    densify_append_axis(repo)
    root = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    records = json.loads(root.attrs["revisions"])
    assert records[0]["corrects_snapshot"] == before and records[0]["short_arrays"] == 1
    tip = repo.lookup_branch("main")
    _, again = densify_append_axis(repo)  # already dense: nothing committed, no new revision
    assert again["dense"] and repo.lookup_branch("main") == tip
    root = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    assert len(json.loads(root.attrs["revisions"])) == 1
    assert axis_problems(repo) == []


def test_dry_run_commits_nothing(tmp_path):
    """With commit=False the repository is untouched."""
    repo = build(tmp_path / "s")
    before = repo.lookup_branch("main")
    session, summary = densify_append_axis(repo, commit=False)
    assert repo.lookup_branch("main") == before and summary["moved"] > 0
    assert session is not None


def test_multi_step_chunks_refused(tmp_path):
    """Arrays holding several steps per chunk cannot be remapped."""
    repo = build(tmp_path / "s")
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="r+", zarr_format=3)
    root.create_array(
        "wide",
        shape=(len(TIMES), X),
        chunks=(2, X),
        dtype="float32",
        fill_value=np.nan,
        dimension_names=("time", "x"),
    )
    session.commit("add")
    with pytest.raises(DenseLayoutError):
        densify_append_axis(repo)


def test_append_refuses_a_new_variable(tmp_path):
    """Appending a variable the store lacks would create a short array, so it is refused."""
    from planetary_datasets.common.store import MisalignedVariables, write_to_icechunk

    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "w")))

    def step(day: str, *names: str) -> xr.Dataset:
        return xr.Dataset(
            {n: (("time", "x"), np.ones((1, X), dtype="float32")) for n in names},
            coords={"time": pd.to_datetime([day]), "x": np.arange(X)},
        )

    assert write_to_icechunk(repo, step("2020-01-01", "a"))
    assert write_to_icechunk(repo, step("2020-01-02", "a"))
    with pytest.raises(MisalignedVariables):
        write_to_icechunk(repo, step("2020-01-03", "a", "b"), check_vars=False)
    assert axis_problems(repo) == []


def test_fill_value_that_hides_absence_is_refused(tmp_path):
    """A short array whose fill is 0 would make empty positions look like data."""
    repo = build(tmp_path / "s")
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="r+", zarr_format=3)
    root.create_array(
        "zero_fill", shape=(SHORT, X), chunks=(1, X), dtype="float32", fill_value=0.0,
        dimension_names=("time", "x"),
    )  # fmt: skip
    session.commit("add")
    with pytest.raises(DenseLayoutError, match="fill value"):
        densify_append_axis(repo)


def test_refs_budget_refuses_and_attrs_recorded(tmp_path):
    """Too many chunk references are refused; arrays record their original length."""
    repo = build(tmp_path / "s")
    with pytest.raises(DenseLayoutError, match="chunk references"):
        densify_append_axis(repo, refs_per_commit=3)
    densify_append_axis(repo)
    root = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    assert root["late"].attrs["rows_before_densify"] == SHORT
    assert root["full"].attrs["rows_before_densify"] == len(TIMES)


def test_branch_argument(tmp_path):
    """The densify lands on the named branch and leaves main alone."""
    repo = build(tmp_path / "s")
    repo.create_branch("work", repo.lookup_branch("main"))
    main_tip = repo.lookup_branch("main")
    densify_append_axis(repo, branch="work")
    assert repo.lookup_branch("main") == main_tip
    assert axis_problems(repo, branch="work") == [] and axis_problems(repo) != []


def _add_int_array(repo, name: str, fill_value: int, declared: int | None) -> None:
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="r+", zarr_format=3)
    array = root.create_array(
        name, shape=(SHORT, X), chunks=(1, X), dtype="int16", fill_value=fill_value,
        dimension_names=("time", "x"),
    )  # fmt: skip
    if declared is not None:
        array.attrs["_FillValue"] = declared
    session.commit("add")


def test_declared_sentinel_must_equal_the_zarr_fill(tmp_path):
    """An int array is accepted only when its zarr fill is the declared sentinel."""
    repo = build(tmp_path / "bad")
    _add_int_array(repo, "flags", fill_value=0, declared=-9999)
    with pytest.raises(DenseLayoutError, match="fill value"):
        densify_append_axis(repo)
    repo = build(tmp_path / "none")
    _add_int_array(repo, "flags", fill_value=0, declared=None)
    with pytest.raises(DenseLayoutError, match="fill value"):
        densify_append_axis(repo)
    repo = build(tmp_path / "ok")
    _add_int_array(repo, "flags", fill_value=-9999, declared=-9999)
    densify_append_axis(repo)
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False, mask_and_scale=False)
    assert (ds.flags.sel(time=TIMES[:3]).values == -9999).all()
