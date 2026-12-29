"""Memory estimation and guards so a job cannot take the host down.

These pipelines routinely open lazy datasets far larger than RAM and only discover the
problem when the kernel kills the process. The helpers here make the failure early, cheap
and legible instead:

``require_memory``
    Refuse to start work whose estimated footprint exceeds the memory actually available.
``memory_guard``
    Watch resident memory while work runs and abort past a ceiling.
``estimate_dataset_gb``
    Size a lazy :class:`xarray.Dataset` without loading it.
``release_freed_memory``
    Hand heap freed by a finished pass back to the OS (``gc`` and glibc's
    ``malloc_trim``) before a lane sleeps.

The design follows ``docker/goes-virtual/memory_watchdog.py``, which already solved this for
the EC2 ingests. Two lessons from it are carried over deliberately:

* Shed load by stopping the **parent** process, never a pool worker. Killing a
  ``ProcessPoolExecutor`` worker raises ``BrokenProcessPool`` in its parent and fails every
  remaining task, which silently lost a whole satellite in an earlier build.
* Budget against *available* memory rather than total, because these hosts run several
  ingests at once.

On Linux, "available" and "total" also respect the cgroup v2 memory limits of this
process (``memory.max`` and ``memory.high`` on its own cgroup and every ancestor, e.g. a
``systemd-run -p MemoryMax=6G`` unit inside ``app.slice``). Sizing from host RAM alone
let a job in a 6 GB unit on a 125 GB host budget ~80 GB and be OOM-killed by the cgroup
instead of backing off.
"""

from __future__ import annotations

import contextlib
import ctypes
import gc
import os
import resource
import threading
import time
from dataclasses import dataclass

import psutil
from loguru import logger

BYTES_PER_GB = 1024**3


class MemoryLimitExceeded(RuntimeError):
    """Raised when a job needs, or has grown to use, more memory than it is allowed."""


CGROUP_ROOT = "/sys/fs/cgroup"


@dataclass(frozen=True)
class CgroupMemory:
    """Memory limit and working set of one cgroup v2 directory, in bytes.

    Attributes:
        path: The cgroup directory.
        limit: The tighter of ``memory.max`` and ``memory.high``.
        used: ``memory.current`` minus ``inactive_file``: page cache the kernel would
            reclaim before OOM-killing is not counted against the limit.
    """

    path: str
    limit: int
    used: int

    @property
    def headroom(self) -> int:
        """Bytes left before the limit, never negative."""
        return max(0, self.limit - self.used)


def _read_limit(path: str) -> int | None:
    """Parse a cgroup v2 ``memory.max``/``memory.high`` file; None for ``max`` or unreadable."""
    try:
        with open(path) as fh:
            value = fh.read().strip()
    except OSError:
        return None
    if not value or value == "max":
        return None
    try:
        return int(value)
    except ValueError:
        return None


def _read_used(directory: str) -> int | None:
    try:
        with open(os.path.join(directory, "memory.current")) as fh:
            current = int(fh.read().strip())
    except (OSError, ValueError):
        return None
    inactive_file = 0
    with contextlib.suppress(OSError, ValueError):
        with open(os.path.join(directory, "memory.stat")) as fh:
            for line in fh:
                key, _, value = line.partition(" ")
                if key == "inactive_file":
                    inactive_file = int(value)
                    break
    return max(0, current - inactive_file)


def _own_cgroup_path(proc_cgroup: str = "/proc/self/cgroup") -> str | None:
    """This process's cgroup v2 path (``0::/...`` line), or None off cgroup v2."""
    try:
        with open(proc_cgroup) as fh:
            for line in fh:
                if line.startswith("0::"):
                    return line[3:].strip() or "/"
    except OSError:
        return None
    return None


def cgroup_memory_limits(
    root: str = CGROUP_ROOT, proc_cgroup: str = "/proc/self/cgroup"
) -> list[CgroupMemory]:
    """Every memory-limited cgroup from this process's own up to the root.

    Returns an empty list when not on Linux cgroup v2 or when nothing is limited. Each
    ancestor counts: a unit with ``MemoryMax=6G`` inside an ``app.slice`` already near its
    own ``MemoryHigh`` is bounded by whichever has less room.
    """
    rel = _own_cgroup_path(proc_cgroup)
    if rel is None:
        return []
    found: list[CgroupMemory] = []
    rel = rel.strip("/")
    while True:
        directory = os.path.join(root, rel) if rel else root
        limits = [
            v
            for v in (
                _read_limit(os.path.join(directory, "memory.max")),
                _read_limit(os.path.join(directory, "memory.high")),
            )
            if v is not None
        ]
        if limits:
            used = _read_used(directory)
            if used is not None:
                found.append(CgroupMemory(directory, min(limits), used))
        if not rel:
            break
        rel = os.path.dirname(rel)
    return found


def total_memory_gb() -> float:
    """Total memory this process may use, in GB.

    Physical host memory, capped by the tightest cgroup memory limit above this process.
    """
    total = psutil.virtual_memory().total
    for group in cgroup_memory_limits():
        total = min(total, group.limit)
    return total / BYTES_PER_GB


def available_memory_gb() -> float:
    """Memory currently available for allocation without swapping, in GB.

    The host's available memory, capped by the smallest headroom (limit minus working set)
    of any memory-limited cgroup above this process.
    """
    available = psutil.virtual_memory().available
    for group in cgroup_memory_limits():
        available = min(available, group.headroom)
    return available / BYTES_PER_GB


def process_tree_rss_gb(pid: int | None = None) -> float:
    """Resident memory of a process and all of its descendants, in GB.

    Pool workers carry a different command line from their parent, so this walks the
    process tree rather than matching on name.
    """
    try:
        proc = psutil.Process(pid) if pid is not None else psutil.Process()
    except psutil.NoSuchProcess:
        return 0.0

    total = 0
    for p in [proc, *proc.children(recursive=True)]:
        # A child can exit between listing and reading it; that is normal, not an error.
        with contextlib.suppress(psutil.NoSuchProcess, psutil.AccessDenied):
            total += p.memory_info().rss
    return total / BYTES_PER_GB


def estimate_dataset_gb(ds) -> float:
    """Total in-memory size of an xarray Dataset in GB, without loading it.

    Uses ``nbytes``, computed from dtype and shape, so it is valid for lazy dask-backed
    variables. This is what the dataset costs if fully materialised; for a lazy dataset
    written chunk by chunk see :func:`estimate_peak_gb`.
    """
    try:
        return float(ds.nbytes) / BYTES_PER_GB
    except (AttributeError, TypeError):
        total = 0
        for var in getattr(ds, "data_vars", {}).values():
            total += getattr(var, "nbytes", 0)
        return float(total) / BYTES_PER_GB


def largest_chunk_gb(ds) -> float:
    """Size of the largest single chunk across the dataset's variables, in GB.

    An eagerly loaded variable has no chunks and is resident in full, so it counts as one
    chunk of its whole size. Skipping those would let a dataset mixing one small chunked
    variable with a large in-memory one be sized at nearly zero.

    Coordinates count too, not just ``data_vars``. The geostationary datasets this repo
    handles carry 2-D ``latitude``/``longitude`` coordinate arrays — 21696x21696 float64 is
    3.8 GB each — which are eagerly loaded and dwarf any single data chunk. Sizing from
    ``data_vars`` alone made ``estimate_peak_gb`` return a few hundred MB for a write that
    needs tens of GB, which is exactly the case ``require_dataset_fits`` exists to refuse.

    Returns 0.0 for an empty dataset.
    """
    largest = 0
    variables = {
        **dict(getattr(ds, "coords", {}) or {}),
        **dict(getattr(ds, "data_vars", {}) or {}),
    }
    for var in variables.values():
        itemsize = getattr(getattr(var, "dtype", None), "itemsize", 0)
        chunksizes = getattr(var, "chunksizes", None)
        if not chunksizes:
            # Not chunked: the whole variable is the unit of residency.
            largest = max(largest, getattr(var, "nbytes", 0))
            continue
        # chunksizes maps dim -> tuple of chunk lengths; the largest chunk takes the
        # biggest length along each dim.
        elements = 1
        for lengths in chunksizes.values():
            if lengths:
                elements *= max(lengths)
        largest = max(largest, elements * itemsize)
    return float(largest) / BYTES_PER_GB


def estimate_peak_gb(ds, concurrency: int = 4) -> float:
    """Estimate peak memory for writing a dataset, in GB.

    An eagerly loaded dataset is already resident, so its total size is the answer. A
    dask-backed dataset is written chunk by chunk, so the peak is roughly the largest
    chunk times the number in flight — not the total, which for a long lazy concatenation
    can be hundreds of GB for a job that never exceeds a few.

    Args:
        ds: Dataset to size.
        concurrency: Assumed number of chunks resident at once.
    """
    chunk = largest_chunk_gb(ds)
    if chunk == 0.0:
        return estimate_dataset_gb(ds)
    return min(estimate_dataset_gb(ds), chunk * max(1, concurrency))


def memory_budget_gb(fraction: float | None = None) -> float:
    """The amount of memory a single job is allowed to use, in GB.

    Defaults to ``MEMORY_FRACTION`` (0.8) of currently available memory, or the explicit
    ``MEMORY_CEILING_GB`` when set.
    """
    from planetary_datasets.config import get_config

    cfg = get_config()
    if cfg.memory_ceiling_gb is not None:
        return cfg.memory_ceiling_gb
    return available_memory_gb() * (fraction if fraction is not None else cfg.memory_fraction)


def require_memory(needed_gb: float, what: str = "job") -> None:
    """Raise before starting work that will not fit in the available memory budget.

    Args:
        needed_gb: Estimated peak footprint in GB.
        what: Name used in the error message.
    """
    budget = memory_budget_gb()
    if needed_gb > budget:
        raise MemoryLimitExceeded(
            f"{what} needs ~{needed_gb:.1f} GB but only {budget:.1f} GB is budgeted "
            f"({available_memory_gb():.1f} GB available of {total_memory_gb():.1f} GB total). "
            "Reduce the chunk or partition size, or raise MEMORY_CEILING_GB."
        )
    logger.debug(f"{what}: ~{needed_gb:.1f} GB estimated, {budget:.1f} GB budgeted")


def require_dataset_fits(ds, what: str = "dataset", concurrency: int = 4) -> float:
    """Check a dataset's estimated peak write footprint against the budget.

    Uses :func:`estimate_peak_gb`, so a lazy dataset is judged on the chunks in flight
    rather than its total size. Sizing a 120-step lazy concatenation by its total would
    reject a job that peaks at a few GB, which is why providers were disabling the guard.
    """
    needed = estimate_peak_gb(ds, concurrency=concurrency)
    require_memory(needed, what)
    return needed


@dataclass
class MemoryUsage:
    """Resident memory observed by :func:`memory_guard`."""

    peak_gb: float = 0.0
    final_gb: float = 0.0
    baseline_gb: float = 0.0

    @property
    def growth_gb(self) -> float:
        """How much the guarded block added on top of what was already resident."""
        return max(0.0, self.peak_gb - self.baseline_gb)


@contextlib.contextmanager
def memory_guard(
    ceiling_gb: float | None = None,
    what: str = "job",
    interval: float = 5.0,
    strikes: int = 3,
):
    """Watch process-tree memory while the block runs and abort if it exceeds a ceiling.

    Yields a :class:`MemoryUsage` that is populated as the block runs, so callers can log
    or attach the peak as Dagster metadata.

    Requires ``strikes`` consecutive over-budget samples before acting, so a brief spike
    during a concatenate does not kill an otherwise healthy run. On breach the exception is
    raised in the *calling* thread when the block exits, leaving any pool workers intact.
    Put only the memory-hungry work inside the block and do irreversible work such as a
    commit after it, so a breach prevents the write rather than following it.

    When no explicit ceiling is given, the limit is the memory already resident at entry
    plus the available-memory budget. Comparing absolute RSS against an available-derived
    budget would abort immediately for any process that is already large, which is exactly
    the case this is meant to protect.

    Args:
        ceiling_gb: Absolute RSS limit in GB. Defaults to baseline RSS plus the budget
            from :func:`memory_budget_gb`.
        what: Name used in log lines and the error message.
        interval: Seconds between samples.
        strikes: Consecutive over-budget samples required before flagging a breach.
    """
    baseline = process_tree_rss_gb()
    if ceiling_gb is not None:
        ceiling = ceiling_gb
    else:
        ceiling = baseline + memory_budget_gb()
        logger.debug(
            f"{what}: ceiling {ceiling:.1f} GB (baseline {baseline:.1f} GB + budget "
            f"{ceiling - baseline:.1f} GB)"
        )
    usage = MemoryUsage(baseline_gb=baseline)
    stop = threading.Event()
    breached: list[float] = []

    def watch() -> None:
        consecutive = 0
        while not stop.is_set():
            rss = process_tree_rss_gb()
            usage.peak_gb = max(usage.peak_gb, rss)
            if rss > ceiling:
                consecutive += 1
                logger.warning(
                    f"{what}: {rss:.1f} GB exceeds {ceiling:.1f} GB ceiling "
                    f"({consecutive}/{strikes})"
                )
                if consecutive >= strikes and not breached:
                    breached.append(rss)
            else:
                consecutive = 0
            stop.wait(interval)

    watcher = threading.Thread(target=watch, name=f"memory-guard-{what}", daemon=True)
    watcher.start()
    try:
        yield usage
    finally:
        stop.set()
        watcher.join(timeout=interval + 1)
        usage.final_gb = process_tree_rss_gb()
        usage.peak_gb = max(usage.peak_gb, usage.final_gb)
        logger.info(f"{what}: peak memory {usage.peak_gb:.1f} GB (ceiling {ceiling:.1f} GB)")

    if breached:
        raise MemoryLimitExceeded(
            f"{what} exceeded its {ceiling:.1f} GB memory ceiling "
            f"(peak {usage.peak_gb:.1f} GB) for {strikes} consecutive samples."
        )


def limit_address_space(gb: float) -> None:
    """Cap this process's address space with ``RLIMIT_AS``.

    Intended for child processes: once set, an over-budget allocation raises
    ``MemoryError`` in the child instead of inviting the OOM killer to pick a victim.
    Lowering the limit is irreversible within the process.
    """
    limit = int(gb * BYTES_PER_GB)
    soft, hard = resource.getrlimit(resource.RLIMIT_AS)
    if hard != resource.RLIM_INFINITY and limit > hard:
        limit = hard
    resource.setrlimit(resource.RLIMIT_AS, (limit, hard))
    logger.debug(f"RLIMIT_AS set to {gb:.1f} GB")


def configure_malloc_arenas(max_arenas: int = 2) -> None:
    """Bound glibc arena growth for child processes.

    Only affects processes started afterwards. Carried over from the goes-virtual image,
    where unbounded arenas inflated RSS well past the real working set.
    """
    os.environ.setdefault("MALLOC_ARENA_MAX", str(max_arenas))


@dataclass(frozen=True)
class MemoryRelease:
    """What :func:`release_freed_memory` did.

    Attributes:
        released: glibc reported returning memory to the OS.
        before_gb: Process-tree RSS before, in GB (0.0 when not measured).
        after_gb: Process-tree RSS after, in GB (0.0 when not measured).
    """

    released: bool
    before_gb: float = 0.0
    after_gb: float = 0.0


def malloc_trim() -> bool:
    """Ask glibc to hand free heap back to the OS with ``malloc_trim(0)``.

    Returns:
        True if glibc released anything. Always False off glibc (macOS, musl), where
        this is a no-op.
    """
    try:
        return bool(ctypes.CDLL("libc.so.6").malloc_trim(0))
    except (OSError, AttributeError):  # not glibc
        return False


def release_freed_memory(what: str = "", collect: bool = True, log: bool = True) -> MemoryRelease:
    """Return the heap a pass freed to the OS, typically before a lane sleeps.

    glibc keeps freed spans in its per-thread arenas instead of unmapping them, so a
    ``--follow`` lane slept holding what its last pass had grown to (the WIS2 archiver at
    49-58 GB, the GOES points lanes ~4 GB) although Python had freed it. This runs
    :func:`gc.collect` (unless ``collect`` is False), then :func:`malloc_trim`.

    Args:
        what: Label for the log line, e.g. the lane's name.
        collect: Run a full garbage collection first.
        log: Measure process-tree RSS before and after and log it at INFO. Off for
            per-batch callers that only want the trim.

    Returns:
        A :class:`MemoryRelease`; its RSS fields are 0.0 when ``log`` is False.
    """
    before = process_tree_rss_gb() if log else 0.0
    if collect:
        gc.collect()
    released = malloc_trim()
    if not log:
        return MemoryRelease(released)
    after = process_tree_rss_gb()
    logger.info(
        f"{what + ': ' if what else ''}memory {before:.1f} GB -> {after:.1f} GB RSS "
        f"after releasing freed heap"
    )
    return MemoryRelease(released, before, after)


def log_memory(what: str = "") -> float:
    """Log and return current process-tree RSS in GB."""
    rss = process_tree_rss_gb()
    logger.info(
        f"{what + ': ' if what else ''}{rss:.1f} GB RSS, {available_memory_gb():.1f} GB available"
    )
    return rss


def wait_for_memory(needed_gb: float, timeout: float = 0.0, interval: float = 10.0) -> bool:
    """Block until ``needed_gb`` is available, up to ``timeout`` seconds.

    Returns True if the memory became available, False on timeout. With ``timeout=0`` this
    is a single non-blocking check.
    """
    deadline = time.monotonic() + timeout
    while True:
        if available_memory_gb() >= needed_gb:
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(interval)
