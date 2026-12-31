"""The hres_analysis repair on a small store with the same defects as the real one."""

from __future__ import annotations

import json

import icechunk
import numcodecs.blosc
import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr
from icechunk.xarray import to_icechunk

from planetary_datasets.common.densify import axis_problems
from planetary_datasets.common.hres_repair import (
    DuplicatesDiffer,
    RepairError,
    fill_slots,
    find_flip_boundary,
    flip_slabs,
    find_flipped,
    is_flipped,
    slabs_from,
    sort_to_grid,
    threaded_blosc,
    verify_committed,
)

GRID = pd.date_range("2026-01-01", periods=24, freq="6h")  # six days
LEVELS = np.array([1.0, 10.0, 500.0, 1000.0])
LAT, LON = 3, 5


def _slab(time: pd.Timestamp, flipped: bool = False, salt: float = 0.0):
    base = (time - pd.Timestamp("2026-01-01")) / pd.Timedelta(hours=1)
    z = np.array([47000.0, 31000.0, 5500.0, 100.0])[:, None, None] + base + np.zeros((4, LAT, LON))
    t = (base + np.arange(4.0))[:, None, None] + np.zeros((4, LAT, LON))
    s2 = np.full((LAT, LON), base + salt)
    if flipped:
        z, t = z[::-1], t[::-1]
    return z.astype("float32"), t.astype("float16"), s2.astype("float16")


def _dataset(times, flipped=(), salt=None):
    salt = salt or {}
    dims3 = ("time", LEVEL, "latitude", "longitude")
    parts = [_slab(t, t in flipped, salt.get(t, 0.0)) for t in times]
    return xr.Dataset(
        {
            "geopotential": (dims3, np.stack([p[0] for p in parts])),
            "temperature": (dims3, np.stack([p[1] for p in parts])),
            "t2m": (("time", "latitude", "longitude"), np.stack([p[2] for p in parts])),
        },
        coords={
            "time": np.array(times, dtype="datetime64[ns]"),
            LEVEL: LEVELS,
            "latitude": np.arange(LAT, dtype="float64"),
            "longitude": np.arange(LON, dtype="float64"),
        },
    )


LEVEL = "pressure_level"


def _build(tmp_path, order, duplicate=None, flipped=(), salt=None):
    """Write each day of ``order`` (list of day timestamps) as a block of four steps."""
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path)))
    first = True
    for day in order:
        times = [day + pd.Timedelta(hours=6 * i) for i in range(4)]
        ds = _dataset(times, flipped=flipped, salt=salt if day is duplicate else None)
        session = repo.writable_session("main")
        encoding = {"time": {"units": "milliseconds since 1970-01-01", "chunks": (4,)}}
        if first:
            for name in ("geopotential", "temperature"):
                encoding[name] = {"chunks": (1, 4, LAT, LON)}
            encoding["t2m"] = {"chunks": (1, LAT, LON)}
            to_icechunk(ds.chunk({"time": 1}), session, encoding=encoding)
            first = False
        else:
            to_icechunk(ds.chunk({"time": 1}), session, append_dim="time", mode="a-")
        session.commit(f"day {day}")
    return repo


def _days():
    return list(pd.date_range("2026-01-01", periods=6, freq="D"))


def _read(repo):
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False).load()


def test_sort_dedupes_identical_days_and_fills_a_missing_slot(tmp_path):
    days = _days()
    order = [days[2], days[0], days[0], days[4], days[1], days[5]]  # day 3 missing, day 0 twice
    repo = _build(tmp_path, order)
    grid = GRID
    _, summary = sort_to_grid(repo, grid)
    assert summary["missing"] == [str(t) for t in grid[12:16]]
    assert [d[0] for d in summary["dropped"]][:1] == [str(days[0])]
    out = _read(repo)
    assert out.sizes["time"] == len(grid)
    assert (out.time.values == grid.values).all()
    for i, t in enumerate(grid):
        if 12 <= i < 16:
            assert np.isnan(out.t2m.values[i]).all()
        else:
            expected = _slab(t)
            np.testing.assert_array_equal(out.geopotential.values[i], expected[0])
            np.testing.assert_array_equal(out.t2m.values[i], expected[2])
    assert axis_problems(repo) == []
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    revision = json.loads(root.attrs["revisions"])[-1]
    assert revision["missing_times"] == [str(t) for t in grid[12:16]]
    assert len(list(repo.ancestry(branch="main"))) > len(order)


def test_duplicates_that_differ_are_not_dropped(tmp_path):
    days = _days()
    repo = _build(tmp_path, [days[0], days[1], days[0], days[2], days[3], days[4], days[5]],
                  duplicate=days[0], salt={days[0]: 0.0})
    # the second copy of day 0 was written with salt=0.0 as well: make them differ
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="r+")
    root["t2m"][8] = np.float16(-1.0)
    session.commit("make the second copy differ")
    before = repo.lookup_branch("main")
    with pytest.raises(DuplicatesDiffer):
        sort_to_grid(repo, GRID)
    assert repo.lookup_branch("main") == before


def test_a_dry_run_writes_nothing(tmp_path):
    days = _days()
    repo = _build(tmp_path, [days[1], days[0], days[2], days[3], days[4], days[5]])
    before = repo.lookup_branch("main")
    _, summary = sort_to_grid(repo, GRID, commit=False)
    assert summary["moved"] > 0
    assert repo.lookup_branch("main") == before
    assert any("not ascending" in problem for problem in axis_problems(repo))


def test_flipped_slabs_are_found_bisected_and_rewritten(tmp_path):
    days = _days()
    flipped = tuple(t for d in days[3:] for t in [d + pd.Timedelta(hours=6 * i) for i in range(4)])
    repo = _build(tmp_path, days, flipped=flipped)
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert not is_flipped(group, 0) and is_flipped(group, 23)
    boundary = find_flip_boundary(group, 0, 23)
    assert boundary == 12
    tail, found = find_flipped(group, 8, stride_below=1)
    assert tail == 12 and found == list(range(12, 24))
    done = flip_slabs(repo, found)
    assert done == list(range(12, 24))
    out = _read(repo)
    for i, t in enumerate(GRID):
        expected = _slab(t)
        np.testing.assert_array_equal(out.geopotential.values[i], expected[0])
        np.testing.assert_array_equal(out.temperature.values[i], expected[1])
    assert flip_slabs(repo, [12, 13]) == []  # already in order: a re-run does nothing
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert find_flipped(group, 8, stride_below=1) == (None, [])  # complete: nothing to do


def _flipped_store(tmp_path):
    days = _days()
    flipped = tuple(t for d in days[3:] for t in [d + pd.Timedelta(hours=6 * i) for i in range(4)])
    return _build(tmp_path, days, flipped=flipped)


@pytest.mark.parametrize("workers,blosc_threads", [(1, None), (3, 2), (8, 4)])
def test_the_flip_is_the_same_whatever_the_concurrency(tmp_path, workers, blosc_threads):
    serial = _flipped_store(tmp_path / "serial")
    parallel = _flipped_store(tmp_path / "parallel")
    positions = list(range(12, 24))
    assert flip_slabs(serial, positions, workers=1, memory_budget=1) == positions
    done = flip_slabs(
        parallel, positions, workers=workers, blosc_threads=blosc_threads, memory_budget=1 << 20
    )
    assert done == positions
    one, other = _read(serial), _read(parallel)
    for name in ("geopotential", "temperature", "t2m"):
        np.testing.assert_array_equal(one[name].values, other[name].values)
    assert [c.message for c in parallel.ancestry(branch="main")][:12] == [
        f"Reverse the level axis of slab {i}" for i in range(23, 11, -1)
    ]


def test_a_failed_readback_stops_the_concurrent_slab(tmp_path, monkeypatch):
    repo = _flipped_store(tmp_path)
    real = np.array_equal
    monkeypatch.setattr(np, "array_equal", lambda *args, **kwargs: False)
    with pytest.raises(RepairError, match="does not read back"):
        flip_slabs(repo, [12], workers=3)
    monkeypatch.setattr(np, "array_equal", real)


def _stored_bytes(array: np.ndarray) -> bytes:
    """The compressed chunk the store's blosc settings (zstd 9, bitshuffle) write for ``array``."""
    store = zarr.storage.MemoryStore()
    codec = zarr.codecs.BloscCodec(
        typesize=array.dtype.itemsize, cname="zstd", clevel=9, shuffle="bitshuffle", blocksize=0
    )
    made = zarr.create_array(
        store, shape=array.shape, chunks=array.shape, dtype=array.dtype,
        compressors=codec, zarr_format=3,
    )
    made[:] = array
    return bytes(store._store_dict["c/0/0/0"].to_bytes())


@pytest.mark.parametrize("dtype", ["float16", "float32"])
def test_threaded_blosc_writes_the_same_compressed_bytes(dtype):
    rng = np.random.default_rng(0)
    field = np.cumsum(rng.standard_normal((25, 64, 128)), axis=2).astype(dtype)
    plain = _stored_bytes(field)
    with threaded_blosc(4):
        threaded = _stored_bytes(field)
    assert threaded == plain


def test_threaded_blosc_restores_the_previous_settings():
    before = numcodecs.blosc.use_threads, numcodecs.blosc.get_nthreads()
    with threaded_blosc(3):
        assert numcodecs.blosc.use_threads is True and numcodecs.blosc.get_nthreads() == 3
    assert (numcodecs.blosc.use_threads, numcodecs.blosc.get_nthreads()) == before


def test_threaded_blosc_restores_the_settings_after_an_error():
    before = numcodecs.blosc.use_threads, numcodecs.blosc.get_nthreads()
    with pytest.raises(ZeroDivisionError):
        with threaded_blosc(3):
            1 / 0
    assert (numcodecs.blosc.use_threads, numcodecs.blosc.get_nthreads()) == before


def test_a_write_failure_leaves_no_commit(tmp_path, monkeypatch):
    repo = _flipped_store(tmp_path)
    tip = repo.lookup_branch("main")
    real = zarr.Array.__setitem__

    def failing(self, key, value):
        if self.ndim == 4:
            raise OSError("upload failed")
        return real(self, key, value)

    monkeypatch.setattr(zarr.Array, "__setitem__", failing)
    with pytest.raises(OSError, match="upload failed"):
        flip_slabs(repo, [12, 13], workers=3)
    assert repo.lookup_branch("main") == tip


def _failing_once(monkeypatch, error):
    real = zarr.Array.__setitem__
    calls = {"n": 0}

    def flaky(self, key, value):
        if self.ndim == 4:
            calls["n"] += 1
            if calls["n"] == 2:
                raise error
        return real(self, key, value)

    monkeypatch.setattr(zarr.Array, "__setitem__", flaky)


def test_a_storage_error_while_writing_restarts_the_slab_in_a_fresh_session(
    tmp_path, monkeypatch
):
    repo = _flipped_store(tmp_path)
    _failing_once(monkeypatch, icechunk.StorageError("connection closed"))
    done = flip_slabs(repo, [12, 13], workers=1, retries=2, retry_wait=0)
    assert done == [12, 13]
    messages = [c.message for c in repo.ancestry(branch="main")]
    assert messages.count("Reverse the level axis of slab 12") == 1
    out = _read(repo)
    for i in (12, 13):
        assert out.geopotential.values[i].tolist() == _slab(GRID[i])[0].tolist()


def test_a_storage_error_is_raised_once_the_retries_are_used(tmp_path, monkeypatch):
    repo = _flipped_store(tmp_path)
    tip = repo.lookup_branch("main")

    def always(self, key, value):
        raise icechunk.StorageError("down")

    monkeypatch.setattr(zarr.Array, "__setitem__", always)
    with pytest.raises(icechunk.StorageError):
        flip_slabs(repo, [12], workers=1, retries=1, retry_wait=0)
    assert repo.lookup_branch("main") == tip


def _raising_reads(monkeypatch, error, times):
    """Make the first ``times`` readback comparisons raise ``error``."""
    real = np.array_equal
    calls = {"n": 0}

    def flaky(*args, **kwargs):
        calls["n"] += 1
        if calls["n"] <= times:
            raise error
        return real(*args, **kwargs)

    monkeypatch.setattr(np, "array_equal", flaky)


def test_a_transient_readback_error_is_read_again(tmp_path, monkeypatch):
    repo = _flipped_store(tmp_path)
    _raising_reads(monkeypatch, icechunk.StorageError("reset"), 1)
    assert flip_slabs(repo, [12, 13], workers=1, retries=2, retry_wait=0) == [12, 13]
    out = _read(repo)
    for i in (12, 13):
        np.testing.assert_array_equal(out.geopotential.values[i], _slab(GRID[i])[0])


def test_a_readback_mismatch_is_not_retried(tmp_path, monkeypatch):
    repo = _flipped_store(tmp_path)
    monkeypatch.setattr(np, "array_equal", lambda *args, **kwargs: False)
    with pytest.raises(RepairError, match="does not read back"):
        flip_slabs(repo, [12, 13], workers=1, retries=5, retry_wait=0)
    messages = [c.message for c in repo.ancestry(branch="main")]
    assert "Reverse the level axis of slab 13" not in messages


def test_other_errors_are_not_retried(tmp_path, monkeypatch):
    repo = _flipped_store(tmp_path)
    calls = {"n": 0}
    real = zarr.Array.__setitem__

    def broken(self, key, value):
        if self.ndim == 4:
            calls["n"] += 1
            raise ValueError("bad value")
        return real(self, key, value)

    monkeypatch.setattr(zarr.Array, "__setitem__", broken)
    with pytest.raises(ValueError, match="bad value"):
        flip_slabs(repo, [12], workers=1, retries=5, retry_wait=0)
    assert calls["n"] == 1


def test_a_commit_failure_is_ambiguous_and_not_retried(tmp_path, monkeypatch):
    repo = _flipped_store(tmp_path)
    calls = {"n": 0}

    def failing(self, message, *args, **kwargs):
        calls["n"] += 1
        raise icechunk.StorageError("lost the reply")

    monkeypatch.setattr(icechunk.Session, "commit", failing)
    with pytest.raises(RepairError, match="commit of slab 12 is ambiguous.*--verify 12"):
        flip_slabs(repo, [12, 13], workers=1, retries=3, retry_wait=0)
    assert calls["n"] == 1


def test_a_committed_slab_can_be_verified_without_writing(tmp_path):
    repo = _flipped_store(tmp_path)
    flip_slabs(repo, [12, 13], workers=1)
    tip = repo.lookup_branch("main")
    assert verify_committed(repo, 13)
    assert verify_committed(repo, 12)
    assert repo.lookup_branch("main") == tip
    with pytest.raises(RepairError, match="not committed"):
        verify_committed(repo, 14)


def test_verify_checks_the_slabs_own_commit_not_later_ones(tmp_path):
    repo = _flipped_store(tmp_path)
    flip_slabs(repo, [12], workers=1)
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+")["temperature"][12, 0, 0, 0] = 99.0
    session.commit("tamper")
    # the tamper commit is newer, but the verified commit's own contents are the rewrite
    assert verify_committed(repo, 12)


def test_first_must_be_a_flipped_slab_inside_the_store(tmp_path):
    repo = _flipped_store(tmp_path)
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert slabs_from(group, 12) == list(range(12, 24))
    for outside in (-1, 24, 100):
        with pytest.raises(RepairError, match="outside the store"):
            slabs_from(group, outside)
    with pytest.raises(RepairError, match="not flipped"):
        slabs_from(group, 5)


def test_the_script_refuses_a_negative_retry_count():
    import argparse
    import importlib.util
    import pathlib

    path = pathlib.Path(__file__).parents[1] / "scripts" / "repair_hres_analysis.py"
    spec = importlib.util.spec_from_file_location("repair_script", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module._not_negative("0") == 0
    with pytest.raises(argparse.ArgumentTypeError):
        module._not_negative("-1")


@pytest.mark.parametrize("retries", [-1, -5])
def test_a_negative_retry_count_is_refused(tmp_path, retries):
    repo = _flipped_store(tmp_path)
    tip = repo.lookup_branch("main")
    with pytest.raises(ValueError, match="must not be negative"):
        flip_slabs(repo, [12], retries=retries)
    assert repo.lookup_branch("main") == tip


def test_no_retries_means_the_first_storage_error_is_raised(tmp_path, monkeypatch):
    repo = _flipped_store(tmp_path)
    _failing_once(monkeypatch, icechunk.StorageError("down"))
    with pytest.raises(icechunk.StorageError):
        flip_slabs(repo, [12], workers=1, retries=0, retry_wait=0)


def test_bisect_refuses_bad_bounds(tmp_path):
    days = _days()
    repo = _build(tmp_path, days)
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    with pytest.raises(RepairError):
        find_flip_boundary(group, 0, 23)


def test_a_missing_day_is_filled_into_its_empty_slots_only(tmp_path):
    days = _days()
    repo = _build(tmp_path, [days[1], days[0], days[0], days[2], days[4], days[5]])
    sort_to_grid(repo, GRID)
    day = [days[3] + pd.Timedelta(hours=6 * i) for i in range(4)]
    assert fill_slots(repo, _dataset(day)) == 4
    out = _read(repo)
    for i, t in enumerate(GRID):
        np.testing.assert_array_equal(out.geopotential.values[i], _slab(t)[0])
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert len(json.loads(root.attrs["revisions"])) == 2
    with pytest.raises(RepairError, match="not recorded as missing"):
        fill_slots(repo, _dataset(day))


def test_the_sort_refuses_while_a_slab_is_flipped_even_below_the_tail(tmp_path):
    days = _days()
    stray = tuple(days[1] + pd.Timedelta(hours=6 * i) for i in range(4))
    tail = tuple(t for d in days[4:] for t in [d + pd.Timedelta(hours=6 * i) for i in range(4)])
    repo = _build(tmp_path, days, flipped=stray + tail)
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    boundary, found = find_flipped(group, 8, stride_below=1)
    assert boundary == 16 and found[:4] == [4, 5, 6, 7]
    before = repo.lookup_branch("main")
    with pytest.raises(RepairError, match="reversed levels"):
        sort_to_grid(repo, GRID, flip_stride=1)
    assert repo.lookup_branch("main") == before


def test_a_grid_shorter_than_the_stored_axis_keeps_every_row(tmp_path):
    days = _days()
    repo = _build(tmp_path, [days[2], days[0], days[0], days[1], days[3], days[4], days[5]])
    _, summary = sort_to_grid(repo, flip_stride=1, grid_start="2026-01-01")
    out = _read(repo)
    assert summary["rows_before"] == 28 and out.sizes["time"] == 24
    for i, t in enumerate(GRID):
        np.testing.assert_array_equal(out.geopotential.values[i], _slab(t)[0])


def test_fill_refuses_float32_into_a_float16_store_and_unrecorded_slots(tmp_path):
    days = _days()
    repo = _build(tmp_path, [days[1], days[0], days[2], days[4], days[5]])
    sort_to_grid(repo, GRID)
    day = [days[3] + pd.Timedelta(hours=6 * i) for i in range(4)]
    wide = _dataset(day).astype("float32")
    with pytest.raises(RepairError, match="float16"):
        fill_slots(repo, wide)
    elsewhere = [days[1] + pd.Timedelta(hours=6 * i) for i in range(4)]
    with pytest.raises(RepairError, match="not recorded as missing"):
        fill_slots(repo, _dataset(elsewhere))
    assert fill_slots(repo, _dataset(day)) == 4


def test_a_day_prepared_the_providers_way_is_accepted(tmp_path):
    from planetary_datasets.providers.ifs import to_float16_except

    days = _days()
    repo = _build(tmp_path, [days[1], days[0], days[2], days[4], days[5]])
    sort_to_grid(repo, GRID)
    day = [days[3] + pd.Timedelta(hours=6 * i) for i in range(4)]
    source = _dataset(day).astype("float32")  # what the archive decodes to
    with pytest.raises(RepairError, match="float16"):
        fill_slots(repo, source)
    prepared = to_float16_except(source, keep={"geopotential"})
    assert fill_slots(repo, prepared) == 4
    out = _read(repo)
    for i in range(12, 16):
        np.testing.assert_array_equal(out.temperature.values[i], _slab(GRID[i])[1])


def test_the_sort_records_what_it_scanned(tmp_path):
    days = _days()
    repo = _build(tmp_path, days)
    _, summary = sort_to_grid(repo, GRID, flip_stride=5, flip_offset=2)
    assert summary["flip_scan"]["stride"] == 5 and summary["flip_scan"]["offset"] == 2
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert json.loads(root.attrs["revisions"])[-1]["flip_scan"]["slabs"] == 24
