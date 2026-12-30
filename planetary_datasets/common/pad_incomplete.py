"""Pad arrays a partial append left short, and flag the steps they miss.

A write that stopped between two variables' resizes (a crash, a memory kill, a second writer)
commits an axis in which some arrays are shorter than the append axis. Xarray refuses to open
such a store. :func:`pad_incomplete_axis` writes one new commit that gives every array the
full axis length and adds a boolean ``complete`` array along the axis. Nothing is truncated
and nothing is deleted: the step a short array never received is padded with the array's
fill value, and ``complete`` is False there so a reader can skip or mask it.

A string array is padded with its empty-string fill. An integer array whose fill value real
data can take (a time encoded as an integer with fill 0, say) is refused unless
``sentinel=True``: the array then gets a fill value its data does not hold (the dtype's
minimum, which is also the ``NaT`` bit pattern for int64 times) and a matching ``_FillValue``
attribute, so xarray masks the padded steps instead of reading them as values. Before the fill
changes, every position of the existing extent that holds no chunk (zarr does not store a
chunk equal to the fill) gets one holding the old fill value, so every existing position reads
exactly as before. No existing chunk is overwritten.

Where an array's rows sit on the axis is read from the store's own history rather than
guessed (:func:`locate_rows`): an array first written by a later partition holds its rows from
that partition's first step (the layout :mod:`~planetary_datasets.common.densify` repairs),
while an array that missed the last append holds its rows from the start. Only manifests
change, so no chunk is read or copied. The snapshot the commit corrects stays in the history
and is named in the ``revisions`` attribute.
"""

from __future__ import annotations

import asyncio
import datetime
import itertools
import json
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import icechunk
import numpy as np
import zarr
from loguru import logger
from zarr.core.sync import sync

from planetary_datasets.common.densify import _marks_absence
from planetary_datasets.common.store import _axis_arrays

#: ``store.exists`` calls in flight at once, and chunk keys asked per row before it checks
#: whether any was found (a row stops at its first chunk). Unbounded, a 14,000-row axis stalls
#: the store.
PROBE_CONCURRENCY = 32
PROBE_BATCH = 16
#: Threads, and bytes per array per read, when the rows that moved are compared. A worker
#: holds one slab of each snapshot, so the peak is about ``2 * workers * slab`` (256 MB).
PAD_READ_WORKERS = 4
PAD_SLAB_BYTES = 32 << 20

#: Name of the per-step flag array the repair adds.
COMPLETE = "complete"

#: Largest integer array (uncompressed) scanned for the sentinel before its fill changes,
#: and most chunks of its existing extent that may lack a chunk and be given one.
SENTINEL_SCAN_BYTES = 256 << 20
SENTINEL_MAX_MATERIALIZE = 100_000


class PadError(ValueError):
    """The store cannot be padded without guessing."""


def _is_string(array: zarr.Array) -> bool:
    return getattr(array.dtype, "kind", "O") in "OUSTV" or "str" in str(array.dtype)


def _string_fill_is_empty(array: zarr.Array) -> bool:
    fill = array.fill_value
    return fill is None or (isinstance(fill, (str, bytes, np.str_, np.bytes_)) and not fill)


def sentinel_for(array: zarr.Array) -> int | None:
    """The fill value an integer array is switched to, or None for any other dtype.

    The dtype's minimum for a signed integer (for int64 the ``NaT`` bit pattern, so a time
    encoded as an integer decodes to ``NaT``), its maximum for an unsigned one.
    """
    dtype = np.dtype(array.dtype)
    if not np.issubdtype(dtype, np.integer):
        return None
    info = np.iinfo(dtype)
    return int(info.min if np.issubdtype(dtype, np.signedinteger) else info.max)


def _chunk_keys(path: str, shape: tuple[int, ...], chunks: tuple[int, ...]) -> list[str]:
    grid = [range(-(-n // c)) for n, c in zip(shape, chunks)]
    return [f"{path}/c/" + "/".join(map(str, key)) for key in itertools.product(*grid)]


def missing_chunks(store, path: str, array: zarr.Array) -> list[tuple[int, ...]]:
    """Chunk coordinates of ``array``'s current extent that hold no chunk."""
    keys = _chunk_keys(path, array.shape, array.chunks)
    if len(keys) > SENTINEL_MAX_MATERIALIZE * 10:
        raise PadError(f"{path}: {len(keys)} chunks are too many to check for a sentinel fill")
    gate = asyncio.Semaphore(PROBE_CONCURRENCY)

    async def exists(name: str) -> bool:
        async with gate:
            return await store.exists(name)

    async def probe() -> list[bool]:
        return await asyncio.gather(*(exists(k) for k in keys))

    held = sync(probe())
    return [
        tuple(int(i) for i in key.rpartition("/c/")[2].split("/"))
        for key, ok in zip(keys, held)
        if not ok
    ]


def plan_sentinel(store, path: str, array: zarr.Array) -> dict[str, Any]:
    """Check that ``array`` can switch to its sentinel fill without changing a value.

    Raises:
        PadError: Not an integer array, too large to scan, its data holds the sentinel, it
            already declares a different ``_FillValue``, or too many positions lack a chunk.
    """
    sentinel = sentinel_for(array)
    if sentinel is None:
        raise PadError(f"{path}: no sentinel fill for dtype {array.dtype}")
    if "_FillValue" in array.attrs and array.attrs["_FillValue"] != sentinel:
        raise PadError(
            f"{path} declares _FillValue {array.attrs['_FillValue']!r}, different from its "
            f"zarr fill {array.fill_value!r}"
        )
    nbytes = int(np.prod(array.shape)) * np.dtype(array.dtype).itemsize
    if nbytes > SENTINEL_SCAN_BYTES:
        raise PadError(f"{path}: {nbytes >> 20} MB is too large to scan for the sentinel")
    if np.any(array[...] == sentinel):
        raise PadError(f"{path}: its data holds the sentinel {sentinel}")
    holes = missing_chunks(store, path, array)
    if len(holes) > SENTINEL_MAX_MATERIALIZE:
        raise PadError(f"{path}: {len(holes)} positions hold no chunk, too many to materialize")
    return {"value": sentinel, "old_fill": array.fill_value.item(), "holes": holes}


def apply_sentinel(store, group: zarr.Group, path: str, plan: dict[str, Any]) -> zarr.Array:
    """Write the old fill into each chunk-less position, then switch the fill to the sentinel.

    Only positions that hold no chunk are written, so no existing chunk is overwritten, and
    every position of the existing extent reads the same before and after.
    """
    from zarr.core.buffer import default_buffer_prototype

    array = group[path]
    old = np.asarray(plan["old_fill"], dtype=array.dtype)
    with zarr.config.set({"array.write_empty_chunks": True}):
        array = group[path]
        for coord in plan["holes"]:
            region = tuple(
                slice(i * c, min((i + 1) * c, n))
                for i, c, n in zip(coord, array.chunks, array.shape)
            )
            array[region] = old
    meta = array.metadata.to_dict()
    meta["fill_value"] = plan["value"]
    meta.setdefault("attributes", {})["_FillValue"] = plan["value"]
    buffer = type(array.metadata).from_dict(meta).to_buffer_dict(default_buffer_prototype())
    sync(store.set(f"{path}/zarr.json", buffer["zarr.json"]))
    return group[path]


class _History:
    """Lengths of one array and of the append axis at every snapshot, read lazily.

    Snapshots are ordered oldest first. Renamed arrays are followed through their
    ``source_name`` attribute, which the naming tool records.
    """

    def __init__(self, repo: icechunk.Repository, branch: str, append_dim: str):
        self.repo = repo
        self.append_dim = append_dim
        self.ids = [a.id for a in repo.ancestry(branch=branch)][::-1]
        self._groups: dict[int, zarr.Group | None] = {}
        self._tip = zarr.open_group(
            repo.readonly_session(snapshot_id=self.ids[-1]).store, mode="r", zarr_format=3
        )

    def __len__(self) -> int:
        return len(self.ids)

    def group(self, index: int) -> zarr.Group | None:
        if index not in self._groups:
            try:
                store = self.repo.readonly_session(snapshot_id=self.ids[index]).store
                self._groups[index] = zarr.open_group(store, mode="r", zarr_format=3)
            except zarr.errors.GroupNotFoundError:
                self._groups[index] = None
        return self._groups[index]

    def _names(self, path: str) -> list[str]:
        """The names ``path`` has had, current first."""
        names = [path]
        source = self._tip[path].attrs.get("source_name")
        if source:
            names.append(f"{path.rpartition('/')[0]}/{source}".lstrip("/"))
        return names

    def _length(self, index: int, path: str, axis: int | None) -> int:
        group = self.group(index)
        if group is None:
            return 0
        for name in self._names(path):
            try:
                array = group[name]
            except KeyError:
                continue
            return array.shape[0] if axis is None else array.shape[axis]
        return 0

    def axis_length(self, index: int, path: str) -> int:
        """Length of the append axis next to ``path`` at snapshot ``index``."""
        prefix = path.rpartition("/")[0]
        return self._length(index, f"{prefix}/{self.append_dim}".lstrip("/"), None)

    def array_length(self, index: int, path: str, axis: int) -> int:
        """Length of ``path`` along the append axis at snapshot ``index`` (0 if absent)."""
        return self._length(index, path, axis)

    def first(self, predicate, start: int = 0) -> int:
        """Smallest index at or after ``start`` where the monotone ``predicate`` is true.

        Searches outward from ``start`` in doubling steps before bisecting, so a change at or
        just after ``start`` (the usual case when walking a store commit by commit) costs a
        couple of snapshot reads rather than a full bisection.
        """
        low, high = start, len(self)
        step = 1
        while low < high:
            probe = min(low + step - 1, high - 1)
            if predicate(probe):
                high = probe
                break
            low = probe + 1
            step *= 2
        while low < high:
            mid = (low + high) // 2
            if predicate(mid):
                high = mid
            else:
                low = mid + 1
        return low


def check_monotone(history: _History, path: str, axis: int, probes: int = 64) -> None:
    """Refuse when the sampled history shows the array shrinking or catching up on the axis.

    The bisection in :func:`locate_rows` is only valid while the array and the axis never
    shrink and the array never gains on the axis (the number of steps it lacks never falls). An
    array that caught up (an earlier densify or pad) or was cut back is refused rather than
    located wrongly.

    Raises:
        PadError: A sampled length shrinks or the lag falls.
    """
    indexes = sorted({round(i * (len(history) - 1) / probes) for i in range(probes + 1)})
    array_seen = axis_seen = lag_seen = 0
    for j in indexes:
        array_now = history.array_length(j, path, axis)
        axis_now = history.axis_length(j, path)
        lag = axis_now - array_now
        if array_now < array_seen or axis_now < axis_seen or lag < lag_seen:
            raise PadError(f"{path}: not a plain partial append at snapshot {history.ids[j]}")
        array_seen, axis_seen, lag_seen = array_now, axis_now, lag


def present_rows(store, path: str, shape: tuple[int, ...], chunks: tuple[int, ...], axis: int):
    """Rows along ``axis`` holding at least one chunk; a row with none reads as fill.

    Every chunk along the other dimensions is probed, ``PROBE_BATCH`` keys at a time per row,
    stopping at the row's first chunk. At most ``PROBE_CONCURRENCY`` ``exists`` calls are in
    flight at any moment.
    """
    other = [range(-(-n // c)) for i, (n, c) in enumerate(zip(shape, chunks)) if i != axis]
    keys = list(itertools.product(*other))

    gate = asyncio.Semaphore(PROBE_CONCURRENCY)

    async def exists(name: str) -> bool:
        async with gate:
            return await store.exists(name)

    async def probe() -> list[int]:
        async def row_held(row: int) -> bool:
            for start in range(0, len(keys), PROBE_BATCH):
                names = []
                for key in keys[start : start + PROBE_BATCH]:
                    index = list(key)
                    index.insert(axis, row)
                    names.append(f"{path}/c/" + "/".join(map(str, index)))
                if any(await asyncio.gather(*(exists(name) for name in names))):
                    return True
            return False

        flags = await asyncio.gather(*(row_held(row) for row in range(shape[axis])))
        return [row for row, held in enumerate(flags) if held]

    return sync(probe())


def locate_rows(history: _History, path: str, axis: int) -> list[int]:
    """The axis step each row of ``path`` was written for, from the store's history.

    Each commit that lengthens the array put its new rows on the steps that commit added to
    the append axis, starting at the axis length before it. Before the array first falls
    behind the axis, row ``i`` is at step ``i``.

    Args:
        history: Snapshots of the store.
        path: Array path.
        axis: The array's append axis.

    Returns:
        One axis step per row.

    Raises:
        PadError: A commit lengthened the array by more than it lengthened the axis.
    """
    last = len(history) - 1
    logger.info(f"locating the rows of {path} over {len(history)} snapshot(s)")
    final = history.array_length(last, path, axis)
    behind = history.first(
        lambda j: history.array_length(j, path, axis) != history.axis_length(j, path)
    )
    positions: list[int] = []
    current = 0
    if behind > 0:
        current = history.array_length(behind - 1, path, axis)
        positions = list(range(current))
    while current < final:
        step = history.first(
            lambda j, c=current: history.array_length(j, path, axis) > c, start=behind
        )
        before = history.array_length(step - 1, path, axis) if step else 0
        grown = history.array_length(step, path, axis) - before
        axis_before = history.axis_length(step - 1, path) if step else 0
        axis_grown = history.axis_length(step, path) - axis_before
        if grown > axis_grown:
            raise PadError(
                f"{path}: commit {history.ids[step]} added {grown} rows but only {axis_grown} "
                "steps to the axis"
            )
        positions.extend(range(axis_before, axis_before + grown))
        logger.info(f"{path}: {len(positions)} row(s) located, step {step} of {last}")
        current = before + grown
        behind = step
    return positions


def pad_incomplete_axis(
    repo: icechunk.Repository,
    append_dim: str = "time",
    *,
    message: str | None = None,
    commit: bool = True,
    branch: str = "main",
    values: bool = True,
    sentinel: bool = False,
) -> tuple[icechunk.Session, dict[str, Any]]:
    """Give every array the full axis and flag the steps a short array lacks, in a new commit.

    The padding, the ``complete`` flag and the ``revisions`` entry are one commit. Before it,
    every row that moved is read back from the new session and compared with the snapshot being
    corrected, and every vacated or padded position is checked to hold no chunk; any mismatch
    raises and nothing is committed.

    Args:
        repo: The store. Nothing else may be writing to it.
        append_dim: The append dimension, chunked one step per chunk in every short array.
        message: Commit message.
        commit: Commit the result. With False nothing is written or staged: the plan is
            computed and returned (a dry run).
        branch: Branch to read and commit to.
        values: Compare the values of moved rows before committing (False on a metadata
            copy, which holds no chunks to read; positions are still checked).
        sentinel: Give a short integer array whose fill value real data can take a fill
            value its data does not hold, with a matching ``_FillValue`` attribute (see the
            module docstring), instead of refusing it.

    Returns:
        The session, and a summary: ``snapshot`` (the one corrected), ``steps``, ``short``
        (array -> original length), ``rows`` (array -> axis step of each row, as a list),
        ``incomplete`` (steps where an array that exists is missing), ``late`` (array -> first
        step it holds), ``sentinel`` (array -> the new fill value), ``padded`` (False when the
        store was already dense or a dry run) and ``snapshot_after`` (set once committed).

    Raises:
        PadError: An array is longer than the axis or holds no rows, a short array cannot take
            padding without looking like data, is chunked several steps per chunk, its rows
            cannot be placed from the history, or the check before the commit fails.
    """
    session = repo.writable_session(branch)
    corrected = session.snapshot_id
    group = zarr.open_group(session.store, mode="r+" if commit else "r", zarr_format=3)
    total = int(group[append_dim].shape[0])
    arrays = [(p, a, ax) for p, a, ax in _axis_arrays(group, append_dim) if p != append_dim]
    summary: dict[str, Any] = {
        "snapshot": corrected,
        "steps": total,
        "short": {},
        "rows": {},
        "incomplete": 0,
        "late": {},
        "sentinel": {},
        "padded": False,
    }
    longer = [p for p, a, ax in arrays if a.shape[ax] > total]
    if longer:
        raise PadError(f"{len(longer)} array(s) longer than the {append_dim} axis: {longer[:5]}")
    short = [(p, a, ax) for p, a, ax in arrays if a.shape[ax] < total]
    if not short:
        return session, summary
    if COMPLETE in group:
        raise PadError(f"{COMPLETE!r} already exists")
    sentinels: dict[str, dict[str, Any]] = {}
    for path, array, axis in short:
        if array.shape[axis] == 0:
            raise PadError(f"{path} holds no rows; its steps cannot be placed")
        if array.chunks[axis] != 1:
            raise PadError(f"{path} holds {array.chunks[axis]} steps per chunk")
        if _is_string(array):
            if not _string_fill_is_empty(array):
                raise PadError(f"{path} is a string array with fill {array.fill_value!r}")
            continue
        if _marks_absence(array):
            continue
        if not sentinel or sentinel_for(array) is None:
            raise PadError(f"{path} has fill value {array.fill_value!r}, which real data can take")
        sentinels[path] = plan_sentinel(session.store, path, array)
        summary["sentinel"][path] = sentinels[path]["value"]
        summary.setdefault("materialized", {})[path] = sorted(
            {int(c[axis]) for c in sentinels[path]["holes"]}
        )
    history = _History(repo, branch, append_dim)
    complete = np.ones(total, dtype=bool)
    for path, array, axis in short:
        check_monotone(history, path, axis)
        rows = locate_rows(history, path, axis)
        if len(rows) != array.shape[axis] or rows[-1] >= total or rows != sorted(set(rows)):
            raise PadError(f"{path}: {len(rows)} rows located for {array.shape[axis]}")
        present = np.zeros(total, dtype=bool)
        present[rows] = True
        complete[rows[0] :] &= present[rows[0] :]
        summary["rows"][path] = rows
        summary["short"][path] = array.shape[axis]
        if rows[0]:
            summary["late"][path] = int(rows[0])
    summary["incomplete"] = int((~complete).sum())
    if not commit:
        return session, summary
    before = zarr.open_group(
        repo.readonly_session(snapshot_id=corrected).store, mode="r", zarr_format=3
    )
    for path, plan in sentinels.items():
        logger.info(
            f"{path}: fill {plan['old_fill']!r} -> {plan['value']}, "
            f"{len(plan['holes'])} chunk-less position(s) given the old fill"
        )
        apply_sentinel(session.store, group, path, plan)
    for path, _, axis in short:
        array = group[path]
        rows = summary["rows"][path]
        shape = list(array.shape)
        shape[axis] = total
        array.attrs["rows_before_pad"] = array.shape[axis]
        array.resize(tuple(shape))
        forward_map = dict(enumerate(rows))
        backward_map = {dst: src for src, dst in forward_map.items()}
        if all(src == dst for src, dst in forward_map.items()):
            continue

        def forward(coord, axis=axis, forward_map=forward_map):
            coord = list(coord)
            target = forward_map.get(coord[axis])
            if target is None or target == coord[axis]:
                return None
            coord[axis] = target
            return coord

        def backward(coord, axis=axis, backward_map=backward_map):
            coord = list(coord)
            source = backward_map.get(coord[axis])
            if source is None:
                return None
            coord[axis] = source
            return coord

        session.reindex_array(f"/{path}", forward, backward)
    flag = group.create_array(
        COMPLETE,
        shape=(total,),
        chunks=(min(total, 65536),),
        dtype="bool",
        fill_value=True,
        dimension_names=(append_dim,),
    )
    flag[:] = complete
    flag.attrs.update(
        {
            "long_name": "every variable holds data at this step",
            "comment": (
                "False where a variable that exists at an earlier step was never written for "
                "this step (a partial append); that variable reads as its fill value there "
                "(NaN, NaT, an empty string, or its _FillValue, which xarray masks). "
                "Variables first written later are absent before their first step by design "
                "and do not clear this flag; see late_variables."
            ),
            "late_variables": json.dumps(summary["late"]),
            "sentinel_fill_variables": json.dumps(summary["sentinel"]),
        }
    )
    change = (
        f"padded {len(short)} array(s) to all {total} {append_dim} steps and added "
        f"{COMPLETE!r} ({summary['incomplete']} incomplete step(s)); nothing truncated; "
        f"corrects snapshot {corrected}"
    )
    if sentinels:
        change += f"; fill switched to a sentinel for {sorted(sentinels)}"
    revisions = json.loads(group.attrs.get("revisions", "[]"))
    revisions.append(
        {
            "date": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%MZ"),
            "change": change,
            "from_snapshot": corrected,
        }
    )
    group.attrs["revisions"] = json.dumps(revisions)
    problems = check_padding(session.store, before, summary, append_dim, values)
    if problems:
        raise PadError("; ".join(problems[:5]))
    summary["snapshot_after"] = session.commit(
        message or f"Pad {len(short)} short array(s): correct snapshot {corrected}"
    )
    summary["padded"] = True
    logger.info(change)
    return session, summary


def _equal(a: np.ndarray, b: np.ndarray) -> bool:
    """Element-wise equality, NaN and NaT equal to themselves; strings compared plainly."""
    try:
        return bool(np.array_equal(a, b, equal_nan=True))
    except TypeError:
        return bool(np.array_equal(a, b))


def _slabs(moved: list[int], rows: dict[int, int] | list[int], per_slab: int):
    """Runs of consecutive moved rows that keep one offset, split into ``per_slab`` rows.

    Yields:
        ``(first source row, last source row + 1, offset)``.
    """
    start = prev = None
    offset = 0
    for src in moved:
        delta = rows[src] - src
        if start is not None and src == prev + 1 and delta == offset and src - start < per_slab:
            prev = src
            continue
        if start is not None:
            yield start, prev + 1, offset
        start, prev, offset = src, src, delta
    if start is not None:
        yield start, prev + 1, offset


def compare_moved(
    old: zarr.Array,
    new: zarr.Array,
    axis: int,
    moved: list[int],
    rows,
    path: str,
    workers: int = PAD_READ_WORKERS,
) -> str | None:
    """Compare every moved row of ``old`` with its new position, in slabs, in a thread pool.

    Every row is still compared in full: rows are only read together (contiguous runs that
    moved by the same offset) instead of one request each. A worker holds one slab of each
    array, at most :data:`PAD_SLAB_BYTES` apiece, so the peak is about
    ``2 * workers * PAD_SLAB_BYTES``. A single row larger than that is read whole (with a
    warning). The mismatch reported is the lowest source row, whatever order the slabs finish
    in; ``moved`` is sorted here to say so.

    Returns:
        A sentence for the first mismatch (the lowest source row), or None.
    """
    if not moved:
        return None
    moved = sorted(moved)
    row_bytes = max(old.dtype.itemsize * int(np.prod(old.shape)) // max(old.shape[axis], 1), 1)
    if row_bytes > PAD_SLAB_BYTES:
        logger.warning(
            f"{path}: one row is {row_bytes >> 20} MB, over the {PAD_SLAB_BYTES >> 20} MB slab "
            "cap; rows are read one at a time, whole"
        )
    per_slab = max(1, PAD_SLAB_BYTES // row_bytes)
    slabs = list(_slabs(moved, rows, per_slab))
    done = itertools.count(1)

    def check(slab) -> int | None:
        lo, hi, delta = slab
        index = [slice(None)] * old.ndim
        index[axis] = slice(lo, hi)
        want = old[tuple(index)]
        index[axis] = slice(lo + delta, hi + delta)
        got = new[tuple(index)]
        n = next(done)
        if n % 50 == 0 or n == len(slabs):
            logger.info(f"{path}: compared {n} of {len(slabs)} slab(s) of moved rows")
        if _equal(want, got):
            return None
        for src in range(lo, hi):
            i = src - lo
            here = tuple(i if d == axis else slice(None) for d in range(old.ndim))
            if not _equal(want[here], got[here]):
                return src
        return lo

    with ThreadPoolExecutor(workers) as pool:
        bad = [src for src in pool.map(check, slabs) if src is not None]
    if not bad:
        return None
    return f"{path}: row {min(bad)} differs at step {rows[min(bad)]}"


def check_padding(
    store, before: zarr.Group, summary: dict[str, Any], append_dim: str, values: bool = True
) -> list[str]:
    """Compare a padded ``store`` with the ``before`` group it corrects, row by row.

    The old rows that hold a chunk are probed in ``before`` the same way as the new ones, so a
    step the source never wrote (an all-fill step, no chunk) does not count as a failure. The
    rows holding a chunk after must be exactly the image of that set under the planned
    positions, so every vacated or padded position holds no chunk and reads as fill. Every row
    that moved is compared in full (when ``values``).

    Returns:
        One sentence per mismatch, empty when the store matches.
    """
    after = zarr.open_group(store, mode="r", zarr_format=3)
    problems = []
    for path, length in summary["short"].items():
        new, old = after[path], before[path]
        axis = new.metadata.dimension_names.index(append_dim)
        if new.shape[axis] != summary["steps"]:
            problems.append(f"{path}: length {new.shape[axis]}, expected {summary['steps']}")
            continue
        rows = summary["rows"][path]
        written = present_rows(before.store, path, old.shape, old.chunks, axis)
        # Rows given a chunk holding the old fill before a sentinel switch hold one now.
        given = set(summary.get("materialized", {}).get(path, []))
        wanted = sorted(rows[i] for i in set(written) | given)
        held = present_rows(store, path, new.shape, new.chunks, axis)
        if held != wanted:
            problems.append(f"{path}: chunks sit at steps {held[:3]}.., expected {wanted[:3]}..")
            continue
        if not values:
            continue
        moved = [src for src in written if src != rows[src]]
        problem = compare_moved(old, new, axis, moved, rows, path)
        if problem:
            problems.append(problem)
    return problems
