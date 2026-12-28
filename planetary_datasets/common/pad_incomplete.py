"""Pad arrays a partial append left short, and flag the steps they miss.

A write that stopped between two variables' resizes (a crash, a memory kill, a second writer)
commits an axis in which some arrays are shorter than the append axis. Xarray refuses to open
such a store. :func:`pad_incomplete_axis` writes one new commit that gives every array the
full axis length and adds a boolean ``complete`` array along the axis. Nothing is truncated
and nothing is deleted: the step a short array never received is padded with the array's
fill value, and ``complete`` is False there so a reader can skip or mask it.

Where an array's rows sit on the axis is read from the store's own history rather than
guessed (:func:`locate_rows`): an array first written by a later partition holds its rows from
that partition's first step (the layout :mod:`~planetary_datasets.common.densify` repairs),
while an array that missed the last append holds its rows from the start. Only manifests
change, so no chunk is read or copied. The snapshot the commit corrects stays in the history
and is named in the ``revisions`` attribute.
"""

from __future__ import annotations

import datetime
import json
from typing import Any

import icechunk
import numpy as np
import zarr
from loguru import logger
from zarr.core.sync import sync

from planetary_datasets.common.densify import _marks_absence
from planetary_datasets.common.store import _axis_arrays

#: Name of the per-step flag array the repair adds.
COMPLETE = "complete"


class PadError(ValueError):
    """The store cannot be padded without guessing."""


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
        """Smallest index at or after ``start`` where the monotone ``predicate`` is true."""
        low, high = start, len(self)
        while low < high:
            mid = (low + high) // 2
            if predicate(mid):
                high = mid
            else:
                low = mid + 1
        return low


def check_monotone(history: _History, path: str, axis: int, probes: int = 64) -> None:
    """Refuse when the sampled history shows the array or the axis shrinking.

    The bisection in :func:`locate_rows` is only valid while both lengths never decrease, so
    an array that caught up (an earlier densify or pad) or was cut back is refused rather than
    located wrongly.

    Raises:
        PadError: A sampled length is lower than an older one.
    """
    indexes = sorted({round(i * (len(history) - 1) / probes) for i in range(probes + 1)})
    array_seen = axis_seen = 0
    for j in indexes:
        array_now = history.array_length(j, path, axis)
        axis_now = history.axis_length(j, path)
        if array_now < array_seen or axis_now < axis_seen:
            raise PadError(f"{path}: length shrinks in the history (snapshot {history.ids[j]})")
        array_seen, axis_seen = array_now, axis_now


def present_rows(store, path: str, shape: tuple[int, ...], axis: int) -> list[int]:
    """Rows along ``axis`` that hold a chunk (other indices at 0); absent rows read as fill."""
    found = []
    for row in range(shape[axis]):
        index = ["0"] * len(shape)
        index[axis] = str(row)
        if sync(store.exists(f"{path}/c/" + "/".join(index))):
            found.append(row)
    return found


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

    Returns:
        The session, and a summary: ``snapshot`` (the one corrected), ``steps``, ``short``
        (array -> original length), ``rows`` (array -> axis step of each row, as a list),
        ``incomplete`` (steps where an array that exists is missing), ``late`` (array -> first
        step it holds), ``padded`` (False when the store was already dense or a dry run) and
        ``snapshot_after`` (set once committed).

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
    for path, array, axis in short:
        if array.shape[axis] == 0:
            raise PadError(f"{path} holds no rows; its steps cannot be placed")
        if not _marks_absence(array):
            raise PadError(f"{path} has fill value {array.fill_value!r}, which real data can take")
        if array.chunks[axis] != 1:
            raise PadError(f"{path} holds {array.chunks[axis]} steps per chunk")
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
    for path, array, axis in short:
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
                "this step (a partial append); that variable reads as its fill value there. "
                "Variables first written later are absent before their first step by design "
                "and do not clear this flag; see late_variables."
            ),
            "late_variables": json.dumps(summary["late"]),
        }
    )
    change = (
        f"padded {len(short)} array(s) to all {total} {append_dim} steps and added "
        f"{COMPLETE!r} ({summary['incomplete']} incomplete step(s)); nothing truncated; "
        f"corrects snapshot {corrected}"
    )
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


def check_padding(
    store, before: zarr.Group, summary: dict[str, Any], append_dim: str, values: bool = True
) -> list[str]:
    """Compare a padded ``store`` with the ``before`` group it corrects, row by row.

    The rows are found from where chunks now sit, not from the history: the i-th row holding a
    chunk must be the i-th row of the old array. Every row that moved is compared in full (when
    ``values``), and every other position must hold no chunk, so it reads as fill.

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
        held = present_rows(store, path, new.shape, axis)
        expected = summary["rows"][path]
        if len(held) == length and held != expected:
            problems.append(f"{path}: chunks sit at steps {held[:3]}.., expected {expected[:3]}..")
            continue
        if len(held) != length:
            problems.append(f"{path}: {len(held)} rows hold chunks, {length} before")
            continue
        if not values:
            continue
        for src, dst in enumerate(held):
            if src == dst:
                continue
            index = [slice(None)] * new.ndim
            index[axis] = src
            want = old[tuple(index)]
            index[axis] = dst
            if not np.array_equal(want, new[tuple(index)], equal_nan=True):
                problems.append(f"{path}: row {src} differs at step {dst}")
                break
    return problems
