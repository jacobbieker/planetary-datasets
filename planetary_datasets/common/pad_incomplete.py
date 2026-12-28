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

import json
from typing import Any

import icechunk
import numpy as np
import zarr
from loguru import logger

from planetary_datasets.common.densify import _marks_absence
from planetary_datasets.common.store import _axis_arrays, record_revision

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
) -> tuple[icechunk.Session, dict[str, Any]]:
    """Give every array the full axis and flag the steps a short array lacks, in a new commit.

    Args:
        repo: The store. Nothing else may be writing to it.
        append_dim: The append dimension, chunked one step per chunk in every short array.
        message: Commit message.
        commit: Commit the result. With False the session is returned uncommitted (a dry run).
        branch: Branch to read and commit to.

    Returns:
        The session, and a summary: ``snapshot`` (the one corrected), ``steps``, ``short``
        (array -> original length), ``incomplete`` (steps where an array that exists is
        missing), ``late`` (array -> first step it holds) and ``padded`` (False when the store
        was already dense, in which case nothing is committed).

    Raises:
        PadError: An array is longer than the axis, a short array cannot take padding without
            looking like data, is chunked several steps per chunk, or its rows cannot be placed
            from the history.
    """
    session = repo.writable_session(branch)
    corrected = session.snapshot_id
    group = zarr.open_group(session.store, mode="r+", zarr_format=3)
    total = int(group[append_dim].shape[0])
    arrays = [(p, a, ax) for p, a, ax in _axis_arrays(group, append_dim) if p != append_dim]
    summary: dict[str, Any] = {
        "snapshot": corrected,
        "steps": total,
        "short": {},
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
    for path, array, axis in short:
        if not _marks_absence(array):
            raise PadError(f"{path} has fill value {array.fill_value!r}, which real data can take")
        if array.chunks[axis] != 1:
            raise PadError(f"{path} holds {array.chunks[axis]} steps per chunk")
    history = _History(repo, branch, append_dim)
    present = np.zeros(total, dtype=bool)
    complete = np.ones(total, dtype=bool)
    placed = {}
    for path, array, axis in short:
        rows = locate_rows(history, path, axis)
        if len(rows) != array.shape[axis] or (rows and rows[-1] >= total):
            raise PadError(f"{path}: {len(rows)} rows located for {array.shape[axis]}")
        placed[path] = rows
        present[:] = False
        present[rows] = True
        complete[int(rows[0]) :] &= present[int(rows[0]) :]
        summary["short"][path] = array.shape[axis]
        if rows[0]:
            summary["late"][path] = int(rows[0])
    summary["incomplete"] = int((~complete).sum())
    if COMPLETE in group:
        raise PadError(f"{COMPLETE!r} already exists")
    for path, array, axis in short:
        rows = placed[path]
        shape = list(array.shape)
        shape[axis] = total
        length = array.shape[axis]
        array.attrs["rows_before_pad"] = length
        array.resize(tuple(shape))
        moves = {src: dst for src, dst in enumerate(rows) if src != dst}
        if not moves:
            continue

        def forward(coord, axis=axis, moves=moves):
            coord = list(coord)
            target = moves.get(coord[axis])
            if target is None:
                return None
            coord[axis] = target
            return coord

        def backward(coord, axis=axis, moves={d: s for s, d in moves.items()}):
            coord = list(coord)
            source = moves.get(coord[axis])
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
    summary["padded"] = True
    if commit:
        session.commit(message or f"Pad {len(short)} short array(s): correct snapshot {corrected}")
        change = (
            f"padded {len(short)} array(s) to all {total} {append_dim} steps and added "
            f"{COMPLETE!r} ({summary['incomplete']} incomplete step(s)); nothing truncated; "
            f"corrects snapshot {corrected}"
        )
        record_revision(repo, change)
        logger.info(change)
    return session, summary
