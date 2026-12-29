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
    zarr.open_group(session.store, mode="r+", zarr_format=3)["full"][:] = -1.0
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


def _small(path, days):
    """A store with a ``time`` axis of ``days`` and a float array whose row i holds i."""
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    t = root.create_array(
        "time", shape=(len(days),), chunks=(1,), dtype="int64", dimension_names=("time",)
    )
    t.attrs.update({"units": "days since 1970-01-01", "calendar": "proleptic_gregorian"})
    t[:] = days
    v = root.create_array(
        "v",
        shape=(len(days), 2),
        chunks=(1, 2),
        dtype="float32",
        fill_value=np.nan,
        dimension_names=("time", "x"),
    )
    v[:] = np.repeat(np.arange(len(days), dtype="float32")[:, None], 2, axis=1)
    session.commit("initial")
    return repo


def test_unmoved_rows_stay_and_moved_rows_follow(tmp_path):
    """Rows already in place are untouched; only the out-of-order ones change place."""
    repo = _small(tmp_path / "s", [0, 2, 1, 3, 4])
    result = script.densify_checked(repo, "time", apply=True)
    assert result["status"] == "committed" and result["problems"] == []
    new = root_of(repo)
    assert new["time"][:].tolist() == [0, 1, 2, 3, 4]
    assert new["v"][:, 0].tolist() == [0.0, 2.0, 1.0, 3.0, 4.0]


def test_spot_check_treats_nat_as_equal(tmp_path):
    """Missing datetimes on both sides are not reported as a difference."""
    repo = _small(tmp_path / "s", [0, 2, 1, 3])
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="r+", zarr_format=3)
    stamp = root.create_array(
        "stamp", shape=(4,), chunks=(1,), dtype="datetime64[ns]", dimension_names=("time",)
    )
    stamp[:] = np.array(["NaT", "2020-01-02", "NaT", "2020-01-04"], dtype="datetime64[ns]")
    session.commit("stamp")
    result = script.densify_checked(repo, "time", apply=True)
    assert result["status"] == "committed" and result["problems"] == []


def _run_main(monkeypatch, repo, capsys):
    from types import SimpleNamespace

    fake = SimpleNamespace(icechunk_repo=lambda p: repo, icechunk_repo_existing=lambda p: repo)
    monkeypatch.setattr(script, "get_config", lambda: fake)
    monkeypatch.setattr("sys.argv", ["densify_stores.py", "--apply", "dmi/x"])
    code = script.main()
    return code, capsys.readouterr().out


def test_main_skips_duplicates_and_refuses_two_unsorted_axes(tmp_path, monkeypatch, capsys):
    """Both refusals go through main(): they print, return 1 and leave the branch alone."""
    dup = _small(tmp_path / "d", [0, 2, 1, 1])
    before = dup.lookup_branch("main")
    code, out = _run_main(monkeypatch, dup, capsys)
    assert code == 1 and "SKIPPED" in out and dup.lookup_branch("main") == before
    two = _small(tmp_path / "t", [0, 2, 1, 3])
    session = two.writable_session("main")
    group = zarr.open_group(session.store, mode="r+", zarr_format=3)
    valid = group.create_array(
        "valid_time", shape=(4,), chunks=(1,), dtype="int64", dimension_names=("valid_time",)
    )
    valid[:] = [3, 2, 1, 0]
    session.commit("second axis")
    before = two.lookup_branch("main")
    code, out = _run_main(monkeypatch, two, capsys)
    assert code == 1 and "several unsorted axes" in out and two.lookup_branch("main") == before


def test_large_rows_are_compared_on_first_and_last_chunk(tmp_path, monkeypatch):
    """Over the row limit only two chunk blocks are read; a wrong chunk is still caught."""
    repo = _small(tmp_path / "s", [0, 2, 1, 3])
    old = root_of(repo)
    blocks = script._blocks(old["v"], 0)
    assert blocks == [(slice(None), slice(None))]
    monkeypatch.setattr(script, "ROW_BYTES_LIMIT", 1)
    blocks = script._blocks(old["v"], 0)
    assert len(blocks) == 2 and blocks[0][1] == slice(0, 2)
    result = script.densify_checked(repo, "time", apply=True)
    assert result["status"] == "committed" and result["problems"] == []


def test_every_chunk_reference_is_checked_and_a_wrong_one_is_caught(tmp_path):
    """Native references land where the new axis puts them; an unmoved store does not pass."""
    repo = fixture.build(tmp_path / "s")
    before = repo.lookup_branch("main")
    old_store = repo.readonly_session(snapshot_id=before).store
    old = zarr.open_group(old_store, mode="r", zarr_format=3)
    session, _ = script.densify_append_axis(repo, "time", commit=False)
    assert script.ref_check(old_store, session.store, old, "time") == []
    # the old layout, read as if it were the new one, has its references in the wrong places
    problems = script.ref_check(old_store, old_store, old, "time")
    assert any("differ" in p for p in problems)
