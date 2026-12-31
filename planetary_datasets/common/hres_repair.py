"""Repair of ``bkr/ifs/hres_analysis.icechunk``: pressure-level slabs and the time axis.

Two defects came from appends, and both are repaired as new commits of the same repository,
recorded in the root ``revisions`` attribute; nothing is deleted and the earlier snapshots
stay in the history:

* Some slabs hold their 25 pressure levels in descending order under the store's ascending
  labels (:func:`find_flipped`, :func:`flip_slabs`).
* The ``time`` axis is not ascending, holds one day twice and misses another
  (:func:`sort_to_grid`): every row is remapped onto the dense 6-hourly grid by rewriting the
  manifests only, so no chunk is read or copied.

Order matters: flipped slabs are found and rewritten by their *write position*, so that
repair runs first; the sort then moves the corrected chunks. Both functions take
``commit=False`` for a dry run that writes nothing.
"""

from __future__ import annotations

import contextlib
import datetime
import gc
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Iterable, Iterator

import icechunk
import numcodecs.blosc
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from icechunk.xarray import to_icechunk
from loguru import logger

from planetary_datasets.common.densify import _axis_values
from planetary_datasets.common.store import _axis_arrays, _encode_axis

LEVEL_DIM = "pressure_level"
HEIGHT_VARIABLE = "geopotential"


class DuplicatesDiffer(ValueError):
    """Two rows with one time hold different data; they are not a plain duplicate."""


class RepairError(ValueError):
    """The store is not in a state the repair can handle safely."""


def _append_revision(group: zarr.Group, entry: dict[str, Any]) -> None:
    """Add ``entry`` to the JSON ``revisions`` list of ``group``."""
    stored = group.attrs.get("revisions", "[]")
    revisions = json.loads(stored) if isinstance(stored, str) else list(stored)
    now = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    revisions.append({"date": now, **entry})
    group.attrs["revisions"] = json.dumps(revisions)


def level_arrays(group: zarr.Group) -> list[tuple[str, zarr.Array, int, int]]:
    """Arrays with both a ``time`` and a pressure-level dimension.

    Returns:
        ``(path, array, time_axis, level_axis)`` for each.
    """
    found = []
    for path, array in group.arrays():
        dims = tuple(array.metadata.dimension_names or ())
        if "time" in dims and LEVEL_DIM in dims:
            found.append((path, array, dims.index("time"), dims.index(LEVEL_DIM)))
    return found


def _slab(array: zarr.Array, position: int, time_axis: int) -> np.ndarray:
    index = [slice(None)] * array.ndim
    index[time_axis] = position
    return array[tuple(index)]


def is_flipped(group: zarr.Group, position: int) -> bool:
    """True when the slab at ``position`` runs against the store's level labels.

    Geopotential is far larger high up, so with ascending labels (1 hPa first) its mean over
    the grid must fall from the first to the last level. NaN is ignored; a slab with no
    geopotential at an end level is reported as an error rather than guessed at.

    Raises:
        RepairError: The slab cannot be judged (all NaN at an end level).
    """
    array = group[HEIGHT_VARIABLE]
    dims = tuple(array.metadata.dimension_names)
    labels = group[LEVEL_DIM][:]
    time_axis = dims.index("time")
    slab = _slab(array, position, time_axis)
    level_axis = dims.index(LEVEL_DIM) - (1 if dims.index(LEVEL_DIM) > time_axis else 0)
    ends = np.moveaxis(slab, level_axis, 0)[[0, -1]].reshape(2, -1).astype("float64")
    if np.isnan(ends).all(axis=1).any():
        raise RepairError(f"slab {position}: {HEIGHT_VARIABLE} is all NaN at an end level")
    first, last = np.nanmean(ends, axis=1)
    return bool((first > last) != (labels[0] < labels[-1]))


def find_flip_boundary(group: zarr.Group, low: int, high: int) -> int:
    """First flipped write position in ``[low, high]``, by bisection.

    Assumes slab ``low`` is correct and ``high`` is flipped, and that the flips begin at one
    position and run to the end (the appends in write order). The caller still checks every
    slab from the result on, so a stray interleaved one is found by :func:`find_flipped`.

    Raises:
        RepairError: ``low`` is flipped or ``high`` is not.
    """
    if is_flipped(group, low):
        raise RepairError(f"slab {low} is already flipped; start the search earlier")
    if not is_flipped(group, high):
        raise RepairError(f"slab {high} is not flipped; there is nothing to bisect")
    while high - low > 1:
        middle = (low + high) // 2
        if is_flipped(group, middle):
            high = middle
        else:
            low = middle
    return high


def scan_flipped(
    group: zarr.Group, start: int = 0, stop: int | None = None, stride: int = 1
) -> list[int]:
    """Flipped write positions in ``[start, stop)``, looking at every ``stride``-th slab.

    A slab is one chunk, so judging it reads the whole chunk (about 25 s) whatever level pair
    is looked at; ``stride`` above 1 is therefore a sample, not proof.
    """
    total = group[HEIGHT_VARIABLE].shape[0]
    end = total if stop is None else stop
    return [i for i in range(start, end, stride) if is_flipped(group, i)]


def find_flipped(
    group: zarr.Group, start: int = 0, stride_below: int = 50, offset: int = 0
) -> tuple[int | None, list[int]]:
    """Every flipped slab to repair, and the position the contiguous flipped tail begins at.

    If the last slab is in order the store is reported complete apart from strays: there is
    no tail, and the whole axis is sampled every ``stride_below`` slabs. Otherwise the tail
    start is bisected from ``start``, every slab from it on is checked, and the axis below it
    is sampled the same way so a stray flipped slab there is reported rather than missed.
    ``offset`` shifts where the sampling starts, so a second pass at another offset covers
    different slabs.

    Returns:
        The tail start (None when there is no flipped tail) and all flipped positions found.
    """
    total = group[HEIGHT_VARIABLE].shape[0]
    if not is_flipped(group, total - 1):
        return None, scan_flipped(group, offset, total, stride_below)
    boundary = find_flip_boundary(group, start, total - 1)
    below = scan_flipped(group, offset, boundary, stride_below)
    return boundary, sorted(set(below) | set(scan_flipped(group, boundary)))


def _tip(repo: icechunk.Repository) -> str:
    """The snapshot id ``main`` points at."""
    return repo.lookup_branch("main")


TRANSIENT_ERRORS = (icechunk.StorageError, TimeoutError)
"""Errors worth another try: the object store failed or timed out, nothing was committed."""


@contextlib.contextmanager
def threaded_blosc(threads: int | None = None) -> Iterator[None]:
    """Let blosc use its own threads for one chunk, as the store's one chunk per slab needs.

    zarr runs codecs off the main thread, where numcodecs keeps blosc single-threaded; a slab is
    one chunk per variable, so a level-9 zstd encode then takes minutes on one core. The
    previous settings are restored on exit.

    Args:
        threads: Blosc thread count, or None to keep numcodecs's current count.
    """
    previous = numcodecs.blosc.use_threads, numcodecs.blosc.get_nthreads()
    try:
        numcodecs.blosc.use_threads = True
        if threads is not None:
            numcodecs.blosc.set_nthreads(threads)
        yield
    finally:
        numcodecs.blosc.use_threads = previous[0]
        numcodecs.blosc.set_nthreads(previous[1])


def _run_bounded(jobs: list[tuple[int, Callable[[], None]]], workers: int, budget: int) -> None:
    """Run ``(bytes_needed, job)`` pairs on threads, keeping the bytes in flight under a budget.

    A job larger than the whole budget still runs, alone. The first failure is raised once the
    running jobs end; jobs not yet started are skipped.
    """
    condition = threading.Condition()
    in_flight = 0
    failed: list[BaseException] = []

    def run(cost: int, job: Callable[[], None]) -> None:
        nonlocal in_flight
        with condition:
            condition.wait_for(lambda: failed or in_flight == 0 or in_flight + cost <= budget)
            if failed:
                return
            in_flight += cost
        try:
            job()
        except BaseException as error:  # noqa: BLE001 - re-raised by the caller
            failed.append(error)
        finally:
            with condition:
                in_flight -= cost
                condition.notify_all()

    with ThreadPoolExecutor(max_workers=max(workers, 1)) as pool:
        for future in [pool.submit(run, cost, job) for cost, job in jobs]:
            future.result()
    if failed:
        raise failed[0]


def _slab_bytes(array: zarr.Array, time_axis: int) -> int:
    """Uncompressed bytes of one time step of ``array``."""
    return int(np.prod(array.shape) // array.shape[time_axis]) * array.dtype.itemsize


def flip_slabs(
    repo: icechunk.Repository,
    positions: Iterable[int],
    *,
    commit: bool = True,
    on_slab: Callable[[int, list[str]], None] | None = None,
    workers: int = 3,
    blosc_threads: int | None = None,
    memory_budget: int = 4 * 2**30,
    retries: int = 3,
    retry_wait: float = 30.0,
) -> list[int]:
    """Reverse the level axis of each listed slab, in every pressure-level variable.

    One commit per slab, so an interruption leaves whole slabs corrected. Each slab is read
    back from the committed snapshot and compared with the reversed values of the snapshot it
    started from, one variable per worker; geopotential must no longer be flipped. Slabs that
    are not flipped are skipped, which makes a re-run safe.

    Blosc runs on its own threads (:func:`threaded_blosc`) and up to ``workers`` variables are
    read, written and checked at once, while the uncompressed slab data in flight stays near
    ``memory_budget`` (a written slab counts three times: read, reversed copy and encoded
    form; a checked one twice).

    Args:
        repo: The store.
        positions: Write positions of the slabs.
        commit: Commit each slab; False validates and reads the plan without writing.
        on_slab: Called with each corrected position and its variables.
        workers: Variables handled at the same time.
        blosc_threads: Blosc thread count, or None to keep numcodecs's current count.
        memory_budget: Bytes of uncompressed slab data in flight.
        retries: Extra tries after a storage error while writing a slab (nothing is committed
            then, so the slab restarts in a fresh session) or while reading it back.
        retry_wait: Seconds before the first retry; each later one waits longer.

    Returns:
        The positions corrected.

    Raises:
        RepairError: A readback does not match.
    """
    if retries < 0:
        raise ValueError(f"retries must not be negative, got {retries}")
    done = []
    with threaded_blosc(blosc_threads):
        for position in positions:
            session, started, group, names = None, None, None, []
            for attempt in range(retries + 1):
                session = repo.writable_session("main")
                started = session.snapshot_id
                group = zarr.open_group(session.store, mode="r+", zarr_format=3)
                if not is_flipped(group, position):
                    logger.info(f"slab {position} is already in order, skipping")
                    session = None
                    break
                variables = level_arrays(group)
                names = [path for path, *_ in variables]
                if not commit:
                    break
                try:
                    _run_bounded(
                        [
                            (
                                3 * _slab_bytes(array, time_axis),
                                _writer(array, position, time_axis, level_axis),
                            )
                            for _, array, time_axis, level_axis in variables
                        ],
                        workers,
                        memory_budget,
                    )
                    break
                except TRANSIENT_ERRORS as error:
                    if attempt == retries:
                        raise
                    reason = str(error).splitlines()[0]
                # The failed attempt's session and slab data must be gone before the next
                # one is built, or the retry holds both and can pass the memory cap.
                session = group = variables = None
                gc.collect()
                logger.warning(
                    f"slab {position}: write failed ({reason}); "
                    f"nothing was committed, retrying {attempt + 1}/{retries}"
                )
                time.sleep(retry_wait * (attempt + 1))
            if session is None:
                continue
            if not commit:
                done.append(position)
                continue
            _append_revision(
                group,
                {
                    "action": f"reversed the pressure-level axis of slab {position} "
                    f"({len(names)} variables) to match the ascending labels",
                    "corrects_snapshot": session.snapshot_id,
                },
            )
            if _tip(repo) != started:
                raise RepairError(
                    f"main moved while slab {position} was rewritten; stop other writers"
                )
            try:
                snapshot = session.commit(f"Reverse the level axis of slab {position}")
            except icechunk.IcechunkError as error:
                raise RepairError(
                    f"commit of slab {position} is ambiguous ({str(error).splitlines()[0]}); "
                    f"verify it with --verify {position} before anything else writes"
                ) from error
            check = zarr.open_group(
                repo.readonly_session(snapshot_id=snapshot).store, mode="r", zarr_format=3
            )
            before = zarr.open_group(
                repo.readonly_session(snapshot_id=started).store, mode="r", zarr_format=3
            )
            for attempt in range(retries + 1):
                try:
                    _run_bounded(
                        [
                            (
                                2 * _slab_bytes(array, time_axis),
                                _checker(before, check, path, position),
                            )
                            for path, array, time_axis, _ in level_arrays(check)
                        ],
                        workers,
                        memory_budget,
                    )
                    break
                except TRANSIENT_ERRORS as error:
                    if attempt == retries:
                        raise
                    reason = str(error).splitlines()[0]
                gc.collect()
                logger.warning(
                    f"slab {position}: readback read failed ({reason}); "
                    f"retrying the read {attempt + 1}/{retries}"
                )
                time.sleep(retry_wait * (attempt + 1))
            if is_flipped(check, position):
                raise RepairError(f"slab {position} is still flipped after the rewrite")
            done.append(position)
            if on_slab is not None:
                on_slab(position, names)
    return done


def slabs_from(group: zarr.Group, first: int) -> list[int]:
    """Every write position from ``first`` on, once ``first`` is known to be a flipped slab.

    Raises:
        RepairError: ``first`` is outside the store or its slab is not flipped.
    """
    total = group[HEIGHT_VARIABLE].shape[0]
    if not 0 <= first < total:
        raise RepairError(f"--first {first} is outside the store (0 to {total - 1})")
    if not is_flipped(group, first):
        raise RepairError(f"slab {first} is not flipped: --first must be the first flipped slab")
    return list(range(first, total))


def verify_committed(repo: icechunk.Repository, position: int) -> str:
    """Read back slab ``position`` from the commit that reversed it, without writing.

    For a slab whose commit outcome is unknown: finds the newest commit on ``main`` named for
    the slab, and compares every variable's slab there with the reversed values in that
    commit's parent, one variable at a time.

    Returns:
        The id of the commit that was verified.

    Raises:
        RepairError: There is no such commit, a variable does not match, or the slab is still
            flipped.
    """
    message = f"Reverse the level axis of slab {position}"
    history = list(repo.ancestry(branch="main"))
    for index, commit in enumerate(history[:-1]):
        if commit.message == message:
            break
    else:
        raise RepairError(f"no commit named {message!r} on main: the slab was not committed")
    check = zarr.open_group(
        repo.readonly_session(snapshot_id=commit.id).store, mode="r", zarr_format=3
    )
    before = zarr.open_group(
        repo.readonly_session(snapshot_id=history[index + 1].id).store, mode="r", zarr_format=3
    )
    for path, array, time_axis, _ in level_arrays(check):
        _checker(before, check, path, position)()
    if is_flipped(check, position):
        raise RepairError(f"slab {position} is still flipped in commit {commit.id}")
    return commit.id


def _writer(array: zarr.Array, position: int, time_axis: int, level_axis: int):
    """A job that reverses the levels of one variable's slab in place."""
    inner = level_axis - (1 if level_axis > time_axis else 0)
    index = tuple(position if axis == time_axis else slice(None) for axis in range(array.ndim))

    def write() -> None:
        array[index] = np.flip(array[index], axis=inner)

    return write


def _checker(before: zarr.Group, check: zarr.Group, path: str, position: int):
    """A job that compares one variable's written slab with the reversed original."""
    array = check[path]
    dims = tuple(array.metadata.dimension_names)
    time_axis, level_axis = dims.index("time"), dims.index(LEVEL_DIM)
    inner = level_axis - (1 if level_axis > time_axis else 0)

    def verify() -> None:
        original = np.flip(_slab(before[path], position, time_axis), axis=inner)
        if not np.array_equal(_slab(array, position, time_axis), original, equal_nan=True):
            raise RepairError(f"slab {position}: {path} does not read back as written")

    return verify


def plan_time_axis(old: pd.Index, grid: pd.DatetimeIndex) -> dict[str, Any]:
    """Where each stored row goes on ``grid``, which rows are dropped and which slots are empty.

    Of a duplicated time the first stored row is kept and later ones dropped.

    Returns:
        ``keep`` (old positions kept), ``dest`` (their grid positions), ``dropped`` (pairs of
        dropped position and the kept one it duplicates), ``missing`` (grid times with no row).

    Raises:
        RepairError: A stored time is not on the grid.
    """
    positions = grid.get_indexer(old)
    if (positions < 0).any():
        raise RepairError(f"{int((positions < 0).sum())} stored time(s) are not on the grid")
    first_row: dict[int, int] = {}
    keep, dropped = [], []
    for row, slot in enumerate(positions):
        if slot in first_row:
            dropped.append((row, first_row[slot]))
        else:
            first_row[int(slot)] = row
            keep.append(row)
    keep_array = np.array(keep, dtype=int)
    dest = positions[keep_array]
    missing = grid[np.setdiff1d(np.arange(len(grid)), dest)]
    return {"keep": keep_array, "dest": dest, "dropped": dropped, "missing": missing}


def duplicates_identical(group: zarr.Group, pairs: list[tuple[int, int]]) -> list[str]:
    """Names of the arrays in which any dropped row differs from the row it duplicates."""
    differing = []
    for path, array, axis in _axis_arrays(group, "time"):
        if path == "time":
            continue
        for later, first in pairs:
            index = [slice(None)] * array.ndim
            index[axis] = later
            left = array[tuple(index)]
            index[axis] = first
            right = array[tuple(index)]
            if not np.array_equal(left, right, equal_nan=np.issubdtype(left.dtype, np.floating)):
                differing.append(path)
                break
    return differing


def sort_to_grid(
    repo: icechunk.Repository,
    grid: pd.DatetimeIndex | None = None,
    *,
    grid_start: str = "2016-01-01",
    flip_stride: int = 50,
    flip_offset: int = 0,
    commit: bool = True,
    message: str | None = None,
) -> tuple[icechunk.Session, dict[str, Any]]:
    """Put the time axis on the dense ``grid`` in one new commit, dropping plain duplicates.

    Every array spanning time is remapped by manifest, never read, so each row keeps its
    data. A duplicated time is dropped only after its rows are compared across every
    variable and found identical; the dropped copy stays reachable in the previous snapshot.
    Grid times with no stored row (a missing day) are left empty and read back as the fill
    value; the commit records them in ``revisions``.

    Args:
        repo: The store; nothing else may write to it meanwhile.
        grid: The dense, ascending time grid the store should end on. Default: 6-hourly from
            ``grid_start`` to the last time of the session's own axis, so the grid and the
            store come from one snapshot.
        grid_start: First time of the default grid.
        flip_stride: Every ``flip_stride``-th slab of the whole axis is checked for reversed
            levels first; one found stops the sort (see :func:`find_flipped`).
        flip_offset: First slab of that sampling; the scan and its range are recorded in the
            ``revisions`` entry and the returned summary.
        commit: Commit the result; False returns the uncommitted session for a dry run.
        message: Commit message.

    Returns:
        The session and a summary (``snapshot`` corrected, ``rows`` before and after,
        ``dropped``, ``missing``, ``moved``).

    Raises:
        DuplicatesDiffer: Two rows of one time differ.
        RepairError: A time is not on the grid, a flipped slab remains, an array is not
            chunked one step per chunk, or ``main`` moved before the commit.
    """
    session = repo.writable_session("main")
    corrected = session.snapshot_id
    group = zarr.open_group(session.store, mode="r+", zarr_format=3)
    old = _axis_values(group, "time")
    if grid is None:
        grid = pd.date_range(grid_start, old.max(), freq="6h")
    tail, flipped = find_flipped(group, stride_below=flip_stride, offset=flip_offset)
    total_rows = group[HEIGHT_VARIABLE].shape[0]
    flip_scan = {
        "stride": flip_stride,
        "offset": flip_offset,
        "sampled_range": [flip_offset, tail if tail is not None else total_rows],
        "fully_checked_from": tail if tail is not None else total_rows,
        "slabs": total_rows,
    }
    if flipped:
        raise RepairError(
            f"{len(flipped)} slab(s) still have reversed levels, e.g. {flipped[:5]}; run the "
            "level repair before sorting, which moves the slabs"
        )
    plan = plan_time_axis(old, grid)
    if plan["dropped"]:
        differing = duplicates_identical(group, plan["dropped"])
        if differing:
            raise DuplicatesDiffer(
                f"duplicated times differ in {len(differing)} array(s), e.g. {differing[:4]}; "
                "keep both copies and decide by hand"
            )
    forward_map = {int(src): int(dst) for src, dst in zip(plan["keep"], plan["dest"])}
    backward_map = {dst: src for src, dst in forward_map.items()}
    moved = 0
    for path, array, axis in _axis_arrays(group, "time"):
        if path != "time" and array.chunks[axis] != 1:
            raise RepairError(f"{path} holds {array.chunks[axis]} steps per chunk")
    longest = max(len(grid), len(old))
    for path, array, axis in _axis_arrays(group, "time"):
        shape = list(array.shape)
        shape[axis] = longest
        array.resize(tuple(shape))
        if path == "time":
            continue
        moved += sum(1 for src, dst in forward_map.items() if src != dst)

        def forward(coord, axis=axis):
            coord = list(coord)
            target = forward_map.get(coord[axis])
            if target is None or target == coord[axis]:
                return None
            coord[axis] = target
            return coord

        def backward(coord, axis=axis):
            coord = list(coord)
            source = backward_map.get(coord[axis])
            if source is None:
                return None
            coord[axis] = source
            return coord

        session.reindex_array(f"/{path}", forward, backward)
    for path, array, axis in _axis_arrays(group, "time"):
        # Shrink only now that every chunk has moved: a smaller grid cannot drop a reference
        # that was still waiting to move.
        shape = list(array.shape)
        shape[axis] = len(grid)
        array.resize(tuple(shape))
        if path == "time":
            array[:] = _encode_axis(array, grid.values)
    summary = {
        "snapshot": corrected,
        "rows_before": len(old),
        "rows_after": len(grid),
        "dropped": [(str(old[later]), later, first) for later, first in plan["dropped"]],
        "missing": [str(t) for t in plan["missing"]],
        "moved": moved,
        "flip_scan": flip_scan,
    }
    _append_revision(
        group,
        {
            "corrects_snapshot": corrected,
            "action": f"sorted time onto the dense 6-hourly grid of {len(grid)} steps; "
            f"dropped {len(plan['dropped'])} identical duplicate row(s) "
            f"{[s[0] for s in summary['dropped']]}; empty slots {summary['missing']}",
            "missing_times": summary["missing"],
            "flip_scan": flip_scan,
        },
    )
    if commit:
        if _tip(repo) != corrected:
            raise RepairError("main moved during the sort; stop other writers and run it again")
        session.commit(message or f"Sort time onto the dense grid: correct snapshot {corrected}")
        logger.info(f"sorted time onto {len(grid)} steps, corrected {corrected}")
    return session, summary


def _recorded_missing(group: zarr.Group) -> set[pd.Timestamp]:
    """Times the sort recorded as empty and no fill has yet recorded as filled."""
    stored = group.attrs.get("revisions", "[]")
    revisions = json.loads(stored) if isinstance(stored, str) else list(stored)
    missing = {pd.Timestamp(t) for r in revisions for t in r.get("missing_times", [])}
    filled = {pd.Timestamp(t) for r in revisions for t in r.get("filled_times", [])}
    return missing - filled


def fill_slots(repo: icechunk.Repository, ds: xr.Dataset, *, message: str | None = None) -> int:
    """Write ``ds`` into the slots the sort recorded as missing, and only those.

    ``ds`` must be named, ordered and typed as the store keeps it (see
    :meth:`planetary_datasets.base.BaseProvider.prepare_names` and
    ``IFSAnalysisProvider.prepare_for_write``) and cover whole slots. A slot is writable only
    if its time is in the ``missing_times`` of a ``revisions`` entry and not yet in a
    ``filled_times``: the list, not the stored values, decides, so a slot that holds data is
    never overwritten. Every variable's dtype must equal the store's, so float32 source data
    is refused by a float16 store: prepare the day through the provider's normal path first
    (``process``, ``prepare_names``, ``prepare_for_write``), which does the float16 cast.
    The commit adds a ``revisions`` entry.

    Returns:
        The number of time steps written.

    Raises:
        RepairError: A time is not a recorded missing slot, the steps are not consecutive, a
            dtype differs from the store's, or ``main`` moved before the commit.
    """
    session = repo.writable_session("main")
    started = session.snapshot_id
    group = zarr.open_group(session.store, mode="r+", zarr_format=3)
    axis = _axis_values(group, "time")
    times = pd.DatetimeIndex(ds["time"].values)
    positions = axis.get_indexer(times)
    if (positions < 0).any() or not (np.diff(positions) == 1).all():
        raise RepairError("the times are not a consecutive run of the store's axis")
    not_missing = [str(t) for t in times if t not in _recorded_missing(group)]
    if not_missing:
        raise RepairError(f"{not_missing[:4]} are not recorded as missing slots of this store")
    start, stop = int(positions[0]), int(positions[-1]) + 1
    for name in ds.data_vars:
        if "time" not in ds[name].dims:
            continue
        if name not in group:
            raise RepairError(f"{name} is not in the store")
        if ds[name].dtype != group[name].dtype:
            raise RepairError(
                f"{name} is {ds[name].dtype} but the store holds {group[name].dtype}; prepare "
                "the day through the provider (float16 cast included) first"
            )
        if tuple(ds[name].dims) != tuple(group[name].metadata.dimension_names):
            raise RepairError(
                f"{name} has dims {ds[name].dims}, the store {group[name].metadata.dimension_names}"
            )
    with_time = ds.drop_vars([v for v in ds.variables if "time" not in ds[v].dims])
    to_icechunk(with_time, session, region={"time": slice(start, stop)})
    group = zarr.open_group(session.store, mode="r+", zarr_format=3)
    _append_revision(
        group,
        {
            "action": f"filled the empty slots {[str(t) for t in times]} from the ds113.1 archive",
            "filled_times": [str(t) for t in times],
        },
    )
    if _tip(repo) != started:
        raise RepairError("main moved while the slots were written; stop other writers")
    session.commit(message or f"Fill the empty slots {times[0]}..{times[-1]}")
    return stop - start
