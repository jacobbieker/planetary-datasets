"""Memory estimation and guards."""

from __future__ import annotations

import os
import time

import dask.array as da
import numpy as np
import pytest
import xarray as xr

from planetary_datasets import memory

MB = 1e6 / 1024**3  # 1 MB in GiB, the unit the estimates report in.


@pytest.fixture
def ceiling(monkeypatch):
    """Set ``MEMORY_CEILING_GB``, which the guards read through the process-wide config."""
    return lambda gb: monkeypatch.setenv("MEMORY_CEILING_GB", str(gb))


def _eager_8mb() -> xr.Dataset:
    return xr.Dataset({"x": (("a", "b"), np.zeros((1000, 1000), dtype="float64"))})


def _mixed() -> xr.Dataset:
    """A tiny chunked variable beside a 32 MB eager one."""
    return xr.Dataset(
        {
            "small_chunked": (("a", "b"), da.zeros((100, 100), dtype="float64", chunks=(10, 10))),
            "big_eager": (("c", "d"), np.zeros((2000, 2000), dtype="float64")),
        }
    )


def _bulk_in_coords() -> xr.Dataset:
    """A finely chunked variable on a 32 MB eager 2-D coordinate, as geostationary data is."""
    return xr.Dataset(
        {"radiance": (("y", "x"), da.zeros((2000, 2000), dtype="float32", chunks=(10, 10)))},
        coords={"latitude": (("y", "x"), np.zeros((2000, 2000), dtype="float64"))},
    )


def test_host_and_process_memory_are_reported():
    assert memory.total_memory_gb() > 0
    assert 0 < memory.available_memory_gb() <= memory.total_memory_gb()
    assert memory.process_tree_rss_gb() > 0


def test_estimate_matches_a_known_array_size():
    ds = _eager_8mb()
    assert memory.estimate_dataset_gb(ds) == pytest.approx(8 * MB, rel=0.01)
    # Not chunked, so the peak is the whole thing.
    assert memory.estimate_peak_gb(ds) == pytest.approx(memory.estimate_dataset_gb(ds))


def test_estimate_does_not_load_a_lazy_dataset():
    # 1e11 bytes lazy, i.e. 93.1 GiB. Estimating it must not try to allocate it.
    ds = xr.Dataset({"x": (("a", "b"), da.zeros((100_000, 125_000), dtype="float64", chunks=1000))})
    assert memory.estimate_dataset_gb(ds) == pytest.approx(1e5 * MB, rel=0.01)


def test_peak_estimate_uses_chunks_for_a_lazy_dataset():
    """Regression: sizing a long lazy concat by its total rejected small streaming jobs."""
    # 100 chunks of 8 MB each: total 800 MB, largest chunk 8 MB.
    ds = xr.Dataset(
        {"x": (("a", "b"), da.zeros((100_000, 1000), dtype="float64", chunks=(1000, 1000)))}
    )
    assert memory.largest_chunk_gb(ds) == pytest.approx(8 * MB, rel=0.01)
    assert memory.estimate_dataset_gb(ds) == pytest.approx(800 * MB, rel=0.01)
    assert memory.estimate_peak_gb(ds, concurrency=4) == pytest.approx(4 * 8 * MB, rel=0.01)


def test_peak_never_exceeds_the_total():
    # One single chunk: 4x concurrency must not inflate past the real total.
    ds = xr.Dataset({"x": (("a",), da.zeros(1000, dtype="float64", chunks=1000))})
    assert memory.estimate_peak_gb(ds, concurrency=4) == pytest.approx(
        memory.estimate_dataset_gb(ds)
    )


@pytest.mark.parametrize(
    "make",
    [
        # Regression: skipping unchunked variables sized a mixed dataset at nearly zero.
        pytest.param(_mixed, id="eager-variable"),
        # Regression: sizing only ``data_vars`` hid the 2-D geostationary coordinates. A
        # 21696x21696 float64 latitude array is 3.8 GB and dwarfs any single data chunk.
        pytest.param(_bulk_in_coords, id="eager-coordinate"),
    ],
)
def test_an_eager_array_counts_as_one_whole_chunk(make):
    assert memory.largest_chunk_gb(make()) == pytest.approx(32 * MB, rel=0.01)


@pytest.mark.parametrize(
    ("ceiling_gb", "make"),
    [
        # The whole point of require_dataset_fits: refuse before the OOM killer does.
        pytest.param(0.001, _bulk_in_coords, id="bulk-in-coords"),
        pytest.param(0.001, _mixed, id="mixed"),
        pytest.param(0.001, _eager_8mb, id="oversized-eager"),
        # Rejection is driven by the peak footprint, so it needs genuinely large chunks: a
        # single 8 GB chunk cannot be streamed around.
        pytest.param(
            1,
            lambda: xr.Dataset(
                {
                    "x": (
                        ("a", "b"),
                        da.zeros((1_000_000, 1000), dtype="float64", chunks=(1_000_000, 1000)),
                    )
                }
            ),
            id="oversized-chunk",
        ),
    ],
)
def test_require_dataset_fits_rejects_what_does_not_fit(ceiling, ceiling_gb, make):
    ceiling(ceiling_gb)
    with pytest.raises(memory.MemoryLimitExceeded):
        memory.require_dataset_fits(make(), what="too big")


def test_a_streaming_job_is_no_longer_rejected(ceiling):
    ceiling(1)
    # 100 GB total, 8 MB chunks: peaks well under the 1 GB ceiling.
    ds = xr.Dataset(
        {"x": (("a", "b"), da.zeros((12_500_000, 1000), dtype="float64", chunks=(1000, 1000)))}
    )
    assert memory.require_dataset_fits(ds, what="streaming") < 1.0


def test_require_memory_passes_when_it_fits(ceiling):
    ceiling(100)
    memory.require_memory(1.0, what="small job")


def test_require_memory_raises_when_too_big(ceiling):
    ceiling(1)
    with pytest.raises(memory.MemoryLimitExceeded, match="needs ~50.0 GB"):
        memory.require_memory(50.0, what="huge job")


def test_memory_guard_reports_peak_and_allows_normal_work():
    with memory.memory_guard(ceiling_gb=1e6, what="test", interval=0.01) as usage:
        _ = [0] * 1000
    assert usage.peak_gb > 0
    assert usage.final_gb > 0


def test_memory_guard_raises_after_consecutive_breaches():
    # A ceiling of zero is breached by every sample.
    with pytest.raises(memory.MemoryLimitExceeded, match="memory ceiling"):
        with memory.memory_guard(ceiling_gb=0.0, what="always over", interval=0.01, strikes=2):
            time.sleep(0.2)


def test_memory_guard_does_not_mask_the_body_exception():
    with pytest.raises(ValueError, match="from the body"):
        with memory.memory_guard(ceiling_gb=0.0, what="failing", interval=0.01, strikes=1):
            raise ValueError("from the body")


def test_configure_malloc_arenas_sets_the_variable(monkeypatch):
    monkeypatch.delenv("MALLOC_ARENA_MAX", raising=False)
    memory.configure_malloc_arenas(2)
    assert os.environ["MALLOC_ARENA_MAX"] == "2"


@pytest.mark.parametrize(("needed_gb", "expected"), [(0.001, True), (1e9, False)])
def test_wait_for_memory_reports_whether_it_became_available(needed_gb, expected):
    assert memory.wait_for_memory(needed_gb, timeout=0) is expected


def _fake_libc(calls: list):
    """A libc whose ``malloc_trim`` records its argument and reports a release."""
    return lambda name: type("libc", (), {"malloc_trim": lambda pad: calls.append(pad) or 1})


def test_release_freed_memory_collects_then_trims_and_reports_rss(monkeypatch):
    """A full release collects garbage first, trims, and reports RSS before and after."""
    calls: list = []
    monkeypatch.setattr(memory.gc, "collect", lambda: calls.append("gc"))
    monkeypatch.setattr(memory.ctypes, "CDLL", _fake_libc(calls))
    rss = iter([5.0, 2.0])
    monkeypatch.setattr(memory, "process_tree_rss_gb", lambda: next(rss))
    result = memory.release_freed_memory("lane")
    assert calls == ["gc", 0]
    assert result == memory.MemoryRelease(True, 5.0, 2.0)


def test_release_freed_memory_quietly_skips_gc_and_rss(monkeypatch):
    """The per-batch form only trims: no collection, no RSS reads, no log."""
    calls: list = []
    monkeypatch.setattr(memory.gc, "collect", lambda: calls.append("gc"))
    monkeypatch.setattr(memory.ctypes, "CDLL", _fake_libc(calls))
    monkeypatch.setattr(memory, "process_tree_rss_gb", lambda: pytest.fail("measured"))
    assert memory.release_freed_memory(collect=False, log=False) == memory.MemoryRelease(True)
    assert calls == [0]


@pytest.mark.parametrize("error", [OSError, AttributeError])
def test_malloc_trim_is_a_no_op_off_glibc(monkeypatch, error):
    """Without glibc (macOS, musl) the trim reports nothing released and never raises."""

    def missing(name):
        raise error(name)

    monkeypatch.setattr(memory.ctypes, "CDLL", missing)
    assert memory.malloc_trim() is False
    assert memory.release_freed_memory("lane").released is False


def test_release_freed_memory_never_raises_on_this_host():
    """Whatever the host libc, a release returns rather than raising."""
    assert memory.release_freed_memory("host").released in (True, False)


def _cgroup_tree(tmp_path, groups: dict[str, dict[str, str]], own: str):
    """Lay out a fake cgroup v2 hierarchy and a /proc/self/cgroup pointing into it."""
    root = tmp_path / "cgroup"
    for rel, files in groups.items():
        directory = root / rel if rel else root
        directory.mkdir(parents=True, exist_ok=True)
        for name, value in files.items():
            (directory / name).write_text(value + "\n")
    proc = tmp_path / "proc_cgroup"
    proc.write_text(f"0::{own}\n")
    return str(root), str(proc)


GB = 1024**3
UNIT = "user.slice/app.slice/madis-bf.service"


def test_cgroup_limits_walk_up_and_ignore_unlimited(tmp_path):
    root, proc = _cgroup_tree(
        tmp_path,
        {
            "": {},
            "user.slice": {"memory.max": "max", "memory.high": "max", "memory.current": "1"},
            "user.slice/app.slice": {
                "memory.max": str(100 * GB),
                "memory.high": str(90 * GB),
                "memory.current": str(80 * GB),
                "memory.stat": f"anon {70 * GB}\ninactive_file {5 * GB}\n",
            },
            UNIT: {
                "memory.max": str(6 * GB),
                "memory.high": "max",
                "memory.current": str(2 * GB),
                "memory.stat": f"anon {GB}\nfile {GB}\ninactive_file {GB}\n",
            },
        },
        f"/{UNIT}",
    )
    groups = memory.cgroup_memory_limits(root=root, proc_cgroup=proc)
    assert [(g.limit, g.used, g.headroom) for g in groups] == [
        (6 * GB, GB, 5 * GB),  # reclaimable page cache is not counted
        (90 * GB, 75 * GB, 15 * GB),  # memory.high is tighter than memory.max
    ]


def test_no_cgroup_v2_means_no_limits(tmp_path):
    proc = tmp_path / "proc_cgroup"
    proc.write_text("12:memory:/legacy\n")
    assert memory.cgroup_memory_limits(root=str(tmp_path), proc_cgroup=str(proc)) == []
    assert memory.cgroup_memory_limits(proc_cgroup=str(tmp_path / "missing")) == []


def _patch_host(monkeypatch, groups, total_gb=125.0, available_gb=60.0):
    host = type("vm", (), {"total": int(total_gb * GB), "available": int(available_gb * GB)})
    monkeypatch.setattr(memory.psutil, "virtual_memory", lambda: host)
    monkeypatch.setattr(memory, "cgroup_memory_limits", lambda: groups)


def test_budget_follows_the_unit_limit_not_host_ram(monkeypatch):
    monkeypatch.delenv("MEMORY_CEILING_GB", raising=False)
    _patch_host(monkeypatch, [memory.CgroupMemory("unit", 6 * GB, 2 * GB)])
    assert memory.total_memory_gb() == pytest.approx(6.0)
    assert memory.available_memory_gb() == pytest.approx(4.0)
    assert memory.memory_budget_gb(0.8) == pytest.approx(3.2)
    with pytest.raises(memory.MemoryLimitExceeded, match="of 6.0 GB total"):
        memory.require_memory(5.0, what="madis day")


def test_tightest_headroom_wins_across_ancestors(monkeypatch):
    _patch_host(
        monkeypatch,
        [
            memory.CgroupMemory("unit", 12 * GB, 1 * GB),  # 11 GB room
            memory.CgroupMemory("app.slice", 90 * GB, 87 * GB),  # 3 GB room
        ],
    )
    assert memory.total_memory_gb() == pytest.approx(12.0)
    assert memory.available_memory_gb() == pytest.approx(3.0)


def test_host_memory_is_unchanged_without_cgroup_limits(monkeypatch):
    _patch_host(monkeypatch, [], total_gb=125.0, available_gb=60.0)
    assert memory.total_memory_gb() == pytest.approx(125.0)
    assert memory.available_memory_gb() == pytest.approx(60.0)
