"""Put a store's append axis in order and every array on all of it, by remapping chunks.

Two things go wrong when a backfill appends out of order and adds variables later:

* the append axis (``time``) stops ascending, which :func:`planetary_datasets.common.store
  .sort_append_axis` repairs; and
* a variable written for the first time by a later partition is created as long as that
  partition only, so it is *shorter* than the axis. Icechunk keeps its first value at index
  0, but the value belongs at the first step of the partition that created it, so such an
  array is *end-aligned* to the axis: row ``i`` of an array of length ``n`` on an axis of
  length ``N`` belongs to axis step ``N - n + i``. Read as-is, every value is paired with the
  wrong time.

:func:`densify_append_axis` writes one new commit that sorts the axis and gives every array
the full axis length, placing each short array's rows at their true times. Only the
manifests change: no chunk is read or copied. Positions with no source stay empty and read
back as the array's fill value, which marks "no data here" and masks nothing. Nothing is
deleted: the snapshot the commit corrects stays in the history, and the commit records it in
the ``revisions`` attribute of the root group.

Use :func:`axis_problems` before and after, and after every backfill.
"""

from __future__ import annotations

import datetime
import json
from typing import Any

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.common.store import (
    SORT_REFS_PER_COMMIT,
    _axis_arrays,
    _chunk_count,
    _encode_axis,
)


class DenseLayoutError(ValueError):
    """The store cannot be put on a dense sorted axis safely."""


def _axis_values(group: zarr.Group, append_dim: str) -> pd.Index:
    """The decoded values of the store's append axis.

    Read from the coordinate array alone: ``xarray.open_zarr`` refuses a store whose arrays
    disagree on the axis length, which is exactly the store this module repairs.
    """
    array = group[append_dim]
    raw = array[:]
    units = array.attrs.get("units")
    if units is None:
        return pd.Index(raw)
    if "since" in str(units):
        decoded = xr.coding.times.decode_cf_datetime(
            raw, units, array.attrs.get("calendar", "standard")
        )
        return pd.Index(decoded)
    return pd.Index(raw)


def _marks_absence(array: zarr.Array) -> bool:
    """True when an unwritten position of ``array`` cannot be mistaken for a value.

    A float array must have a NaN fill value, a datetime or timedelta array a NaT one. Any
    other dtype needs a ``_FillValue`` attribute naming its sentinel *and* a zarr fill value
    equal to it: a zarr fill of 0 under a declared ``_FillValue`` of -9999 would read empty
    positions back as 0, a real value.
    """
    fill = array.fill_value
    if np.issubdtype(array.dtype, np.floating):
        return bool(np.isnan(fill))
    if np.issubdtype(array.dtype, np.datetime64) or np.issubdtype(array.dtype, np.timedelta64):
        return bool(np.isnat(fill))
    if "_FillValue" not in array.attrs:
        return False
    declared = array.attrs["_FillValue"]
    try:
        return bool(np.asarray(fill).item() == np.asarray(declared).item())
    except (TypeError, ValueError):
        return False


def axis_problems(
    repo: icechunk.Repository, append_dim: str = "time", branch: str = "main"
) -> list[str]:
    """Everything wrong with the append axis of the store's root group, empty if sound.

    Reports an axis that does not strictly ascend (and how many rows are out of order),
    duplicated values, and every array whose length along the axis differs from the axis.

    Args:
        repo: The store.
        append_dim: The append dimension.
        branch: Branch to read.

    Returns:
        One sentence per problem.
    """
    group = zarr.open_group(repo.readonly_session(branch).store, mode="r", zarr_format=3)
    axis = _axis_values(group, append_dim)
    problems = []
    if not axis.is_unique:
        problems.append(f"{append_dim} holds {int(axis.duplicated().sum())} duplicated value(s)")
    if not axis.is_monotonic_increasing:
        steps = np.diff(axis.values.astype("int64"))
        problems.append(f"{append_dim} is not ascending at {int((steps <= 0).sum())} step(s)")
    short = {}
    for path, array, position in _axis_arrays(group, append_dim):
        if array.shape[position] != len(axis):
            short[path] = array.shape[position]
    if short:
        lengths = sorted(set(short.values()))
        problems.append(
            f"{len(short)} array(s) differ from the {append_dim} length {len(axis)}; "
            f"lengths {lengths[:6]}"
        )
    return problems


def densify_append_axis(
    repo: icechunk.Repository,
    append_dim: str = "time",
    *,
    alignment: str = "end",
    message: str | None = None,
    commit: bool = True,
    branch: str = "main",
    refs_per_commit: int = SORT_REFS_PER_COMMIT,
) -> tuple[icechunk.Session, dict[str, Any]]:
    """Sort the append axis and put every array on all of it, in one new commit.

    Args:
        repo: The store. Nothing else may be writing to it.
        append_dim: The append dimension, chunked one step per chunk in every array.
        alignment: Where an array shorter than the axis sits: ``"end"`` (row ``i`` of an
            array of length ``n`` is axis step ``N - n + i``, the layout out-of-order backfills
            leave) or ``"start"``.
        message: Commit message.
        commit: Commit the result. With False the session is returned uncommitted, for a dry
            run that writes nothing.
        branch: Branch to read and commit to.
        refs_per_commit: Most chunk references one commit may move (see
            :data:`~planetary_datasets.common.store.SORT_REFS_PER_COMMIT`); a store above it is
            refused rather than risk Icechunk's change-set limit.

    Returns:
        The session, and a summary: ``snapshot`` corrected, ``rows``, ``moved`` (rows that
        changed position, summed over arrays), ``short`` (array -> original length) and
        ``dense`` (True when the store needed nothing, in which case nothing is committed and no
        revision is recorded).

    Raises:
        DenseLayoutError: An axis array is chunked several steps per chunk, the axis has
            duplicates, ``alignment`` is unknown, the move is over ``refs_per_commit`` chunk
            references, or an array that would gain empty positions has a fill value that
            real data can take (anything but NaN for floats).
    """
    if alignment not in ("end", "start"):
        raise DenseLayoutError(f"alignment must be 'end' or 'start', got {alignment!r}")
    session = repo.writable_session(branch)
    corrected = session.snapshot_id
    group = zarr.open_group(session.store, mode="r+", zarr_format=3)
    old = _axis_values(group, append_dim)
    if not old.is_unique:
        raise DenseLayoutError(f"{append_dim} has duplicated values; resolve them first")
    new = old.sort_values()
    total = len(old)
    forward_all = new.get_indexer(old)
    summary: dict[str, Any] = {
        "snapshot": corrected,
        "rows": total,
        "moved": 0,
        "short": {},
        "dense": False,
    }
    arrays = _axis_arrays(group, append_dim)
    if old.is_monotonic_increasing and all(a.shape[axis] == total for _, a, axis in arrays):
        summary["dense"] = True
        logger.info(f"{append_dim} is already sorted and dense over {total} step(s)")
        return session, summary
    refs = sum(_chunk_count(a) for path, a, _ in arrays if path != append_dim)
    if refs > refs_per_commit:
        raise DenseLayoutError(
            f"{refs} chunk references would move in one commit, over {refs_per_commit}; "
            "split the arrays over several runs"
        )
    for path, array, axis in arrays:
        if path == append_dim or array.shape[axis] == total:
            continue
        if not _marks_absence(array):
            raise DenseLayoutError(
                f"{path} has fill value {array.fill_value!r}, which real data can take; empty "
                f"positions would be indistinguishable from values (floats need a NaN fill)"
            )
    for path, array, axis in _axis_arrays(group, append_dim):
        if path != append_dim and array.chunks[axis] != 1:
            raise DenseLayoutError(
                f"{path} holds {array.chunks[axis]} steps per chunk; it cannot be remapped"
            )
    for path, array, axis in _axis_arrays(group, append_dim):
        length = array.shape[axis]
        if length > total:
            raise DenseLayoutError(f"{path} is longer ({length}) than the {append_dim} axis")
        shape = list(array.shape)
        shape[axis] = total
        if path == append_dim:
            array.resize(tuple(shape))
            array[:] = _encode_axis(array, new.values)
            continue
        first = total - length if alignment == "end" else 0
        forward_map = {i: int(forward_all[first + i]) for i in range(length)}
        backward_map = {dst: src for src, dst in forward_map.items()}
        if length != total:
            summary["short"][path] = length
        array.attrs["rows_before_densify"] = length
        summary["moved"] += sum(1 for src, dst in forward_map.items() if src != dst)
        array.resize(tuple(shape))
        if all(src == dst for src, dst in forward_map.items()):
            continue  # nothing moves (rows_before_densify is already recorded above)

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
    revisions = json.loads(group.attrs.get("revisions", "[]"))
    revisions.append(
        {
            "date": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
            "corrects_snapshot": corrected,
            "action": f"sorted {append_dim} and put every array on all {total} steps "
            f"({alignment}-aligned short arrays placed at their true times; empty positions "
            "read as fill, nothing masked)",
            "short_arrays": len(summary["short"]),
        }
    )
    group.attrs["revisions"] = json.dumps(revisions)
    if commit:
        session.commit(message or f"Densify {append_dim}: correct snapshot {corrected}")
        logger.info(f"densified {append_dim} over {total} step(s), corrected {corrected}")
    return session, summary
