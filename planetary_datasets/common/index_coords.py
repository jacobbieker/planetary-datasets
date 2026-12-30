"""Rewrite index coordinates stored one value per chunk into large chunks.

xarray reads every index (dimension) coordinate when it opens a dataset, one request per
chunk. An append coordinate created by a one-step write (a model run's ``init_time``, a
granule id) keeps that one-value chunk shape for good, so a grouped store with a hundred
groups of 25,000 runs needs about 2.5 million small reads to open: half an hour or more.
:func:`rechunk_index_coords` rewrites each such coordinate with :data:`INDEX_COORD_CHUNK`
values per chunk, the same values, dtype, fill value, codecs, attributes and dimension
names, in one commit. Appends then extend the large chunk. The old arrays stay in the
snapshot history, which the ``revisions`` attribute names.
"""

from __future__ import annotations

from typing import Any

import icechunk
import numpy as np
import zarr
from loguru import logger

from planetary_datasets.common.store import add_revision

#: Values per chunk of a rewritten index coordinate, and of one created by a writer that
#: appends a step at a time (``init_time`` is 512 KB of int64 per chunk).
INDEX_COORD_CHUNK = 65536


class IndexCoordError(ValueError):
    """A coordinate could not be rewritten without changing it."""


def index_coords(group: zarr.Group, chunk: int = INDEX_COORD_CHUNK) -> list[str]:
    """Paths of the 1-D index coordinates under ``group`` held in more than one chunk.

    An index coordinate is a 1-D array named as its only dimension. One already held in a
    single chunk, or in chunks of at least ``chunk`` values, is left out.
    """
    found = []
    for path, node in group.members(max_depth=None):
        if not isinstance(node, zarr.Array) or node.ndim != 1:
            continue
        name = path.rpartition("/")[2]
        if tuple(node.metadata.dimension_names or ()) != (name,):
            continue
        if node.chunks[0] >= min(node.shape[0], chunk):
            continue
        found.append(path)
    return sorted(found)


def _same(a: np.ndarray, b: np.ndarray) -> bool:
    if a.shape != b.shape or a.dtype != b.dtype:
        return False
    if a.dtype.kind in "fc":
        return bool(np.array_equal(a, b, equal_nan=True))
    if a.dtype.kind in "mM":
        return bool(np.array_equal(a.view("int64"), b.view("int64")))
    if a.dtype.kind in "OTUS":
        return a.astype(object).tolist() == b.astype(object).tolist()
    return bool(np.array_equal(a, b))


def _describe(array: zarr.Array) -> dict[str, Any]:
    """Everything about ``array`` the rewrite must keep, except its chunk shape."""
    meta = array.metadata.to_dict()
    for key in ("chunk_grid", "shape"):
        meta.pop(key, None)
    return meta


def check_rewrite(
    old: zarr.Array, new: zarr.Array, chunk: int, old_values: np.ndarray | None = None
) -> list[str]:
    """Differences between ``old`` and its rewrite ``new``, empty when only chunks differ.

    ``old_values`` are ``old``'s values when already read (they are read here otherwise).
    """
    problems = []
    if new.shape != old.shape:
        problems.append(f"shape {new.shape} != {old.shape}")
    if new.chunks != (chunk,):
        problems.append(f"chunks {new.chunks} != {(chunk,)}")
    if _describe(new) != _describe(old):
        problems.append("metadata other than chunks differs")
    if not _same(old[...] if old_values is None else old_values, new[...]):
        problems.append("values differ")
    return problems


def rechunk_index_coords(
    repo: icechunk.Repository,
    *,
    paths: list[str] | None = None,
    chunk: int = INDEX_COORD_CHUNK,
    commit: bool = True,
    branch: str = "main",
    message: str | None = None,
    rebase: bool = False,
) -> dict[str, Any]:
    """Rewrite index coordinates into ``chunk`` values per chunk, in one commit.

    Every rewritten array is compared with the snapshot it came from (values, dtype, fill
    value, codecs, attributes and dimension names) before the commit; any difference raises
    and nothing is committed. By default the commit does not rebase: if anything committed
    to the branch meanwhile, it fails and nothing changes. With ``rebase`` (a store whose other
    groups keep being written) it rebases with icechunk's ``ConflictDetector``, which fails it
    if any of those commits touched the same nodes, and the ``revisions`` entry goes on each
    top-level group rewritten instead of the root, which other writers may update.

    Args:
        repo: The store. Nothing may be writing to the groups that hold ``paths``.
        paths: Coordinates to rewrite; default every one :func:`index_coords` finds.
        chunk: Values per chunk.
        commit: With False, only the plan is returned (a dry run).
        branch: Branch to read and commit to.
        message: Commit message.
        rebase: Rebase past commits to other groups (see above).

    Returns:
        ``snapshot`` (the one rewritten), ``paths`` (path -> (length, old chunk)),
        ``chunks_before`` and ``chunks_after`` (chunk reads an open needs for them), and
        ``snapshot_after`` once committed.

    Raises:
        IndexCoordError: A path is not an index coordinate, or the check before the commit
            failed.
    """
    session = repo.writable_session(branch)
    before = session.snapshot_id
    root = zarr.open_group(session.store, mode="r+" if commit else "r", zarr_format=3)
    candidates = index_coords(root, chunk)
    paths = candidates if paths is None else sorted(paths)
    unknown = sorted(set(paths) - set(candidates))
    if unknown:
        raise IndexCoordError(f"not one-value-chunked index coordinates: {unknown[:5]}")
    plan = {p: (int(root[p].shape[0]), int(root[p].chunks[0])) for p in paths}
    summary: dict[str, Any] = {
        "snapshot": before,
        "paths": plan,
        "chunks_before": sum(-(-n // c) for n, c in plan.values()),
        "chunks_after": sum(-(-n // chunk) for n, _ in plan.values()),
    }
    if not commit or not paths:
        return summary
    pinned = zarr.open_group(
        repo.readonly_session(snapshot_id=before).store, mode="r", zarr_format=3
    )
    originals = {}
    for path in paths:
        old = root[path]
        # Read once, from the pinned snapshot; the check below compares against these values,
        # so a large store is read once rather than twice (each value is its own request).
        values = originals[path] = pinned[path][...]
        parent_path, _, name = path.rpartition("/")
        parent = root[parent_path] if parent_path else root
        new = parent.create_array(
            name,
            shape=old.shape,
            chunks=(chunk,),
            dtype=old.dtype,
            fill_value=old.fill_value,
            dimension_names=old.metadata.dimension_names,
            attributes=dict(old.attrs),
            compressors=old.compressors,
            filters=old.filters,
            serializer=old.serializer,
            overwrite=True,
        )
        new[...] = values
        logger.info(f"{path}: {plan[path][0]} values, {plan[path][1]} -> {chunk} per chunk")
    problems = []
    for path in paths:
        found = check_rewrite(pinned[path], root[path], chunk, old_values=originals[path])
        problems += [f"{path}: {p}" for p in found]
    if problems:
        raise IndexCoordError("; ".join(problems[:5]))
    change = (
        f"rewrote {len(paths)} index coordinate(s) with {chunk} values per chunk (values "
        f"unchanged; {summary['chunks_before']} -> {summary['chunks_after']} chunks to open)"
    )
    if rebase:
        for top in sorted({p.split("/", 1)[0] for p in paths if "/" in p}):
            add_revision(root[top], change, before)
        if any("/" not in p for p in paths):
            add_revision(root, change, before)
        summary["snapshot_after"] = session.commit(
            message or f"Rechunk index coordinates: {change}",
            rebase_with=icechunk.ConflictDetector(),
        )
    else:
        add_revision(root, change, before)
        summary["snapshot_after"] = session.commit(
            message or f"Rechunk index coordinates: {change}"
        )
    logger.info(change)
    return summary
