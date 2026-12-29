"""The densify script: axis choice, verification before commit, refusals and virtual chunks."""

from __future__ import annotations

import datetime
import importlib.util
import os
import pathlib

import icechunk
import numpy as np
import pandas as pd
import zarr

HERE = pathlib.Path(__file__).parent


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


fixture = _load("densify_fixture", HERE / "test_densify.py")
script = _load("densify_stores", HERE.parent / "scripts" / "densify_stores.py")


def root_of(repo, snapshot=None):
    """A read-only group of the branch tip, or of one snapshot."""
    session = (
        repo.readonly_session(snapshot_id=snapshot) if snapshot else repo.readonly_session("main")
    )
    return zarr.open_group(session.store, mode="r", zarr_format=3)


def test_unsorted_dim_is_found_and_applied(tmp_path):
    """The store is committed, passes the readback, and short rows sit at the end."""
    repo = fixture.build(tmp_path / "s")
    before = repo.lookup_branch("main")
    assert script.unsorted_dims(root_of(repo)) == ["time"]
    result = script.densify_checked(repo, "time", apply=True)
    assert result["status"] == "committed" and result["problems"] == []
    assert repo.lookup_branch("main") == result["tip"] != before
    old, new = root_of(repo, before), root_of(repo)
    # "late" (3 rows) is end-aligned on 6 steps: it belongs to the last three written times,
    # which are the earliest three days, so after sorting they are the first three rows
    assert np.array_equal(new["late"][:3], old["late"][:])
    assert np.isnan(new["late"][3:]).all()
    assert script.unsorted_dims(new) == []


def test_dry_run_commits_nothing(tmp_path):
    """Without apply the branch stays where it was."""
    repo = fixture.build(tmp_path / "s")
    before = repo.lookup_branch("main")
    assert script.densify_checked(repo, "time", apply=False)["status"] == "dry-run"
    assert repo.lookup_branch("main") == before


def test_failed_check_never_reaches_the_branch(tmp_path, monkeypatch):
    """A readback problem on the uncommitted session leaves main untouched."""
    repo = fixture.build(tmp_path / "s")
    before = repo.lookup_branch("main")
    monkeypatch.setattr(script, "spot_check", lambda *a: ["full: old row 0 differs"])
    result = script.densify_checked(repo, "time", apply=True)
    assert result["status"] == "failed" and repo.lookup_branch("main") == before


def test_spot_check_catches_a_corrupted_row(tmp_path):
    """Values written wrongly into the new layout are reported."""
    repo = fixture.build(tmp_path / "s")
    before = repo.lookup_branch("main")
    session, _ = script.densify_append_axis(repo, "time", commit=False)
    zarr.open_group(session.store, mode="r+", zarr_format=3)["full"][0] = -1.0
    new = zarr.open_group(session.store, mode="r")
    problems = script.spot_check(root_of(repo, before), new, "time")
    assert any(p.startswith("full") for p in problems)


def test_moved_main_refuses_the_commit(tmp_path, monkeypatch):
    """A commit landing on main after the read makes the densify refuse, not overwrite."""
    repo = fixture.build(tmp_path / "s")
    real = script.densify_append_axis

    def racing(repo_, dim, **kw):
        out = real(repo_, dim, **kw)
        other = repo_.writable_session("main")
        zarr.open_group(other.store, mode="r+", zarr_format=3).attrs["note"] = "x"
        other.commit("someone else")
        return out

    monkeypatch.setattr(script, "densify_append_axis", racing)
    result = script.densify_checked(repo, "time", apply=True)
    assert result["status"] == "refused"
    assert script.unsorted_dims(root_of(repo)) == ["time"]


def test_duplicates_and_two_unsorted_dims_are_detected(tmp_path):
    """Duplicates come from the axis index; two unsorted axes are listed."""
    repo = fixture.build(tmp_path / "s")
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, mode="r+", zarr_format=3)
    group["time"][5] = group["time"][4]
    session.commit("duplicate")
    group = root_of(repo)
    assert not script._axis_values(group, "time").is_unique
    assert script.group_problems(group, "time")[0].startswith("time holds 1 duplicated")
    two = fixture.build(tmp_path / "t")
    session = two.writable_session("main")
    group = zarr.open_group(session.store, mode="r+", zarr_format=3)
    valid = group.create_array(
        "valid_time", shape=(6,), chunks=(1,), dtype="int64", dimension_names=("valid_time",)
    )
    valid[:] = np.array([5, 4, 3, 2, 1, 0])
    session.commit("second axis")
    assert script.unsorted_dims(root_of(two)) == ["time", "valid_time"]


def test_virtual_references_are_repointed_not_copied(tmp_path):
    """Chunks that are byte ranges of other files stay byte ranges of the same files."""
    source = tmp_path / "src"
    source.mkdir()
    prefix = f"{source.as_uri()}/"
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(prefix, icechunk.local_filesystem_store(str(source)))
    )
    creds = icechunk.containers_credentials({prefix: icechunk.Credentials.LocalFileSystemAccess()})
    repo = icechunk.Repository.create(
        icechunk.local_filesystem_storage(str(tmp_path / "repo")),
        config=config,
        authorize_virtual_chunk_access=creds,
    )
    times = pd.to_datetime(["2020-01-03", "2020-01-01", "2020-01-04", "2020-01-02"])
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    t = root.create_array(
        "time", shape=(4,), chunks=(1,), dtype="int64", dimension_names=("time",)
    )
    t.attrs.update({"units": "days since 1970-01-01", "calendar": "proleptic_gregorian"})
    t[:] = ((times - pd.Timestamp("1970-01-01")) / pd.Timedelta(1, "D")).astype("int64")
    root.create_array(
        "v",
        shape=(4, 2),
        chunks=(1, 2),
        dtype="float32",
        fill_value=np.nan,
        dimension_names=("time", "x"),
        compressors=None,
    )
    for i in range(4):
        path = source / f"f{i}.bin"
        path.write_bytes(np.full(2, i, dtype="float32").tobytes())
        os.utime(path, (1_700_000_000, 1_700_000_000))
        session.store.set_virtual_ref(
            f"v/c/{i}/0",
            f"{prefix}f{i}.bin",
            offset=0,
            length=8,
            checksum=datetime.datetime.fromtimestamp(1_700_000_000, tz=datetime.timezone.utc),
        )
    session.commit("virtual")
    repo = repo.reopen(authorize_virtual_chunk_access=creds)
    locations = set(repo.readonly_session("main").all_virtual_chunk_locations())
    result = script.densify_checked(repo, "time", apply=True)
    assert result["status"] == "committed" and result["problems"] == []
    after = repo.readonly_session("main")
    assert set(after.all_virtual_chunk_locations()) == locations  # same files, none copied
    new = zarr.open_group(after.store, mode="r", zarr_format=3)
    assert new["v"][:, 0].tolist() == [1.0, 3.0, 0.0, 2.0]  # rows follow their times
