"""DMI HARMONIE writes: a memory budget bounds the chunks in flight, not the bytes stored."""

from __future__ import annotations

import asyncio
import threading
import time

import dask.array as da
import numpy as np
import pandas as pd
import pytest
import xarray as xr
from zarr.core.buffer import default_buffer_prototype

from planetary_datasets.providers import dmi_harmonie as dmi

#: The live model-level grid: 90 levels of 1339 x 1589 float32, 0.71 GiB a chunk.
LIVE_ML_CHUNK = (1, 1, 90, 1339, 1589)


def _lazy(shape: tuple[int, ...], chunks: tuple[int, ...]) -> xr.Dataset:
    dims = ("time", "step", "hybrid", "y", "x")
    return xr.Dataset({"t": (dims, da.zeros(shape, chunks=chunks, dtype=np.float32))})


@pytest.fixture(autouse=True)
def _no_env_overrides(monkeypatch):
    monkeypatch.delenv(dmi.WRITE_MEMORY_ENV, raising=False)
    monkeypatch.delenv(dmi.WRITE_THREADS_ENV, raising=False)


def test_a_live_model_level_init_time_writes_seven_chunks_at_a_time():
    """24 chunks of 0.71 GiB in flight peaked at 22 GB; the 8 GiB budget allows seven."""
    shape = (1, 3, *LIVE_ML_CHUNK[2:])
    workers = dmi.DMIHarmonieModelLevelProvider().write_workers(_lazy(shape, LIVE_ML_CHUNK))
    assert workers == 7


def test_small_chunks_keep_the_thread_ceiling():
    """Surface-sized chunks fit many times over, so write_threads still bounds them."""
    ds = _lazy((1, 3, 1, 1339, 1589), (1, 1, 1, 1339, 1589))
    assert dmi.DMIHarmonieProvider().write_workers(ds) == dmi.DMIHarmonieProvider.write_threads


def test_a_chunk_larger_than_the_budget_still_writes(monkeypatch):
    """A budget below one chunk writes one at a time rather than refusing."""
    monkeypatch.setenv(dmi.WRITE_MEMORY_ENV, "0.1")
    ds = _lazy((1, 3, *LIVE_ML_CHUNK[2:]), LIVE_ML_CHUNK)
    assert dmi.DMIHarmonieModelLevelProvider().write_workers(ds) == 1


def test_the_environment_overrides_the_budget_and_the_ceiling(monkeypatch):
    """Both bounds can be set per host without a code change."""
    ds = _lazy((1, 3, *LIVE_ML_CHUNK[2:]), LIVE_ML_CHUNK)
    provider = dmi.DMIHarmonieModelLevelProvider()
    monkeypatch.setenv(dmi.WRITE_MEMORY_ENV, "0")
    assert provider.write_workers(ds) == provider.write_threads
    monkeypatch.setenv(dmi.WRITE_THREADS_ENV, "3")
    assert provider.write_workers(ds) == 3
    monkeypatch.setenv(dmi.WRITE_MEMORY_ENV, "4")
    monkeypatch.setenv(dmi.WRITE_THREADS_ENV, "24")
    # 4 GiB over 0.71 GiB x WRITE_OVERHEAD_FACTOR.
    assert provider.write_workers(ds) == 3


class _Tracker:
    """Counts the blocks being computed at once."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.active = 0
        self.peak = 0

    def block(self, x: np.ndarray, block_info=None) -> np.ndarray:
        with self.lock:
            self.active += 1
            self.peak = max(self.peak, self.active)
        time.sleep(0.02)
        loc = block_info[0]["chunk-location"]
        with self.lock:
            self.active -= 1
        # Distinct, compressible-but-not-trivial data per block.
        rng = np.random.default_rng(abs(hash(loc)) % 2**32)
        return np.round(rng.normal(250, 10, x.shape), 1).astype(np.float32)


def _init_time(it: pd.Timestamp, tracker: _Tracker) -> xr.Dataset:
    """A small model-level init time: 3 steps x 2 variables, 6 chunks of 4 x 8 x 10."""
    dims = ("time", "step", "hybrid", "y", "x")
    shape, chunks = (1, 3, 4, 8, 10), (1, 1, 4, 8, 10)
    data = {
        name: (
            dims,
            da.zeros(shape, chunks=chunks, dtype=np.float32).map_blocks(
                tracker.block, dtype=np.float32, meta=np.array((), dtype=np.float32)
            ),
        )
        for name in ("temperature", "specific_humidity")
    }
    return xr.Dataset(
        data,
        coords={
            "time": [it],
            "step": pd.to_timedelta([0, 1, 2], "h"),
            "hybrid": np.arange(1, 5),
            "latitude": (("y", "x"), np.linspace(60, 70, 80).reshape(8, 10)),
            "longitude": (("y", "x"), np.linspace(-40, -10, 80).reshape(8, 10)),
        },
    )


def _chunk_bytes(repo) -> dict[str, bytes]:
    """Every chunk object in the store's main branch, by key."""
    store = repo.readonly_session("main").store
    prototype = default_buffer_prototype()

    async def read() -> dict[str, bytes]:
        keys = [key async for key in store.list() if "/c/" in key]
        out = {}
        for key in sorted(keys):
            buffer = await store.get(key, prototype)
            out[key] = buffer.to_bytes()
        return out

    return asyncio.run(read())


def _write(local_config, prefix: str, threads: int, budget: float) -> tuple[dict, int]:
    provider = dmi.DMIHarmonieModelLevelProvider()
    provider.write_threads = threads
    provider.write_memory_gb = budget
    repo = local_config.icechunk_repo(prefix)
    peak = 0
    for it in pd.date_range("2026-12-20T00", periods=2, freq="3h"):
        tracker = _Tracker()
        assert provider.write_to_icechunk(repo, _init_time(it, tracker))
        peak = max(peak, tracker.peak)
    return _chunk_bytes(repo), peak


def test_the_budget_bounds_the_blocks_in_flight_and_not_the_bytes(local_config):
    """Two chunks at a time stores exactly what eight at a time does."""
    chunk_gib = 4 * 8 * 10 * 4 / 1024**3
    two_chunks = 2.5 * chunk_gib * dmi.WRITE_OVERHEAD_FACTOR
    bounded, bounded_peak = _write(local_config, "test/dmi_bounded.icechunk", 8, two_chunks)
    wide, wide_peak = _write(local_config, "test/dmi_wide.icechunk", 8, 0)
    assert bounded_peak <= 2
    assert wide_peak > 2, "the unbounded write should overlap more, or the test shows nothing"
    assert bounded and bounded.keys() == wide.keys()
    assert bounded == wide


def test_run_partition_lets_go_of_the_partition_it_wrote(local_config, monkeypatch):
    """The dataset kept for second-store writers must not outlive the write."""
    provider = dmi.DMIHarmonieModelLevelProvider()
    it = pd.Timestamp("2026-12-20T00")
    seen = []
    monkeypatch.setattr(provider, "fetch", lambda it, temp_dir=None: ["x"])
    monkeypatch.setattr(
        provider, "process", lambda files, it, temp_dir=None: _init_time(it, _Tracker())
    )

    def write(repo, processed):
        seen.append(provider.source_processed)
        return True

    monkeypatch.setattr(provider, "write_to_icechunk", write)
    monkeypatch.setattr(provider, "store_for", lambda processed, repo: repo)
    provider.source_processed = "earlier"
    assert provider.run_partition(it, check_present=False)
    assert seen and seen[0] is not None, "the write still sees it"
    assert not hasattr(provider, "source_processed")
