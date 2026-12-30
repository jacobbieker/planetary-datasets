"""An unindexed row dimension for long 1-D observation stores.

A point store keeps one row per observation. Written the obvious way, its rows run along a
``time`` dimension whose ``time`` coordinate repeats, and xarray builds a pandas index from
every dimension coordinate when it opens a store: about 32 bytes a row, so 4 GB for 130
million rows and 50 GB for ``osmc_all``, before a single value is read.

Here the rows run along :data:`ROW_DIM` (``observation``), a dimension with no coordinate
of its own, and ``time`` is an ordinary coordinate on it. Opening reads metadata only, like
ARCO-ERA5::

    ds = xr.open_zarr(session.store, consolidated=False)
    ds.time[-1000:].values

Three pieces:

* :func:`stored_row_dim` -- which dimension a store's rows run along, ``time`` for a store
  not migrated yet. Writers append along that, so a store keeps one layout.
* :func:`to_row_dim` -- a dataset built along ``time`` moved onto another row dimension,
  ``time`` kept as a coordinate. New stores are created this way.
* :func:`unindex_dimension` -- the migration: rewrites ``dimension_names`` (and adds the
  coordinate to each variable's ``coordinates`` attribute) in each array's ``zarr.json``.
  Metadata only; no chunk is read, written or moved.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field

import numpy as np
import xarray as xr
import zarr

#: Dimension the rows of an unindexed point store run along.
ROW_DIM = "observation"


def _dims_of(array: zarr.Array) -> tuple[str, ...] | None:
    names = array.metadata.dimension_names
    return tuple(names) if names is not None else None


def stored_row_dim(group: zarr.Group | None, coord: str = "time") -> str | None:
    """The dimension the stored ``coord`` array runs along, or None if there is none.

    Args:
        group: The store's group; None for a store not created yet.
        coord: Name of the row coordinate.

    Returns:
        ``coord`` itself for a store whose rows run along an indexed ``coord`` dimension,
        the row dimension of an unindexed store, or None when ``coord`` is not stored.
    """
    if group is None or coord not in group:
        return None
    node = group[coord]
    if not isinstance(node, zarr.Array) or node.ndim != 1:
        return None
    dims = _dims_of(node)
    return dims[0] if dims else coord


def to_row_dim(ds: xr.Dataset, dim: str = ROW_DIM, coord: str = "time") -> xr.Dataset:
    """``ds`` with its ``coord`` dimension renamed to ``dim``; ``coord`` stays, unindexed.

    A no-op when ``dim`` is ``coord`` or ``ds`` has no ``coord`` dimension (it already
    runs along ``dim``).
    """
    if dim == coord or coord not in ds.dims:
        return ds
    if dim in ds.dims:
        raise ValueError(f"dataset already has a {dim!r} dimension next to {coord!r}")
    if coord in ds.indexes:
        ds = ds.drop_indexes(coord)
    return ds.rename_dims({coord: dim})


def write_dim(group: zarr.Group | None, coord: str = "time", default: str = ROW_DIM) -> str:
    """The row dimension to write along: the store's own, or ``default`` for a new store."""
    return stored_row_dim(group, coord) or default


@dataclass
class UnindexPlan:
    """What :func:`unindex_dimension` changes in one store.

    Attributes:
        dims: Array path -> its new ``dimension_names``.
        coordinates: Array path -> its new ``coordinates`` attribute.
        already: Group paths whose rows already run along the new dimension.
    """

    dims: dict[str, list[str]] = field(default_factory=dict)
    coordinates: dict[str, str] = field(default_factory=dict)
    already: list[str] = field(default_factory=list)

    @property
    def paths(self) -> list[str]:
        """Every array path the plan rewrites."""
        return sorted(set(self.dims) | set(self.coordinates))


def _coordinate_names(group: zarr.Group) -> set[str]:
    names = set(str(group.attrs.get("coordinates", "")).split())
    for _, node in group.arrays():
        names |= set(str(node.attrs.get("coordinates", "")).split())
    return names


def plan_unindex(
    root: zarr.Group, old: str = "time", new: str = ROW_DIM, coord: str | None = None
) -> UnindexPlan:
    """Plan moving every array on ``old`` onto ``new``, in every group of ``root``.

    Only a group holding a 1-D ``coord`` array on ``old`` is changed. ``coord`` (``old``
    by default) is added to the ``coordinates`` attribute of the group's other arrays on
    the new dimension that are not coordinates already, so xarray keeps it a coordinate.

    Raises:
        ValueError: A group to change already uses ``new``.
    """
    coord = coord or old
    plan = UnindexPlan()
    groups = [("", root)] + [
        (path, node) for path, node in root.members(max_depth=None) if isinstance(node, zarr.Group)
    ]
    for path, group in groups:
        row = stored_row_dim(group, coord)
        if row == new:
            plan.already.append(path or "/")
            continue
        if row != old:
            continue
        arrays = dict(group.arrays())
        if any(new in (_dims_of(a) or ()) for a in arrays.values()):
            raise ValueError(f"group {path or '/'!r} already has arrays on {new!r}")
        coords = _coordinate_names(group)
        for name, array in arrays.items():
            dims = _dims_of(array)
            if not dims or old not in dims:
                continue
            key = f"{path}/{name}" if path else name
            plan.dims[key] = [new if d == old else d for d in dims]
            if name != coord and name not in coords:
                listed = str(array.attrs.get("coordinates", "")).split()
                if coord not in listed:
                    plan.coordinates[key] = " ".join([*listed, coord])
    return plan


def unindex_dimension(
    session, old: str = "time", new: str = ROW_DIM, coord: str | None = None
) -> UnindexPlan:
    """Rewrite the store in ``session`` so its rows run along ``new`` instead of ``old``.

    Each changed array's ``zarr.json`` is rewritten with the same shape, chunks, codecs and
    fill value: only ``dimension_names`` and the ``coordinates`` attribute change, so no
    chunk is read, written or moved. Nothing is committed; the caller checks and commits.

    Args:
        session: A writable icechunk session.
        old: The indexed row dimension, usually ``time``.
        new: The unindexed row dimension.
        coord: The row coordinate; ``old`` by default.

    Returns:
        The plan that was applied.
    """
    from zarr.core.buffer import default_buffer_prototype
    from zarr.core.sync import sync

    store = session.store
    root = zarr.open_group(store, mode="r", zarr_format=3)
    plan = plan_unindex(root, old, new, coord)
    prototype = default_buffer_prototype()
    for path in plan.paths:
        key = f"{path}/zarr.json"
        meta = json.loads(sync(store.get(key, prototype=prototype)).to_bytes())
        if meta.get("node_type") != "array":
            raise ValueError(f"{path} is not an array")
        if path in plan.dims:
            meta["dimension_names"] = plan.dims[path]
        if path in plan.coordinates:
            meta.setdefault("attributes", {})["coordinates"] = plan.coordinates[path]
        sync(store.set(key, prototype.buffer.from_bytes(json.dumps(meta).encode())))
    return plan


#: Rows compared at each end of every changed array before a migration is committed.
SAMPLE_ROWS = 4096


def _sample(array: zarr.Array, rows: int):
    if array.ndim == 0 or array.shape[0] == 0:
        return None, None
    n = min(rows, array.shape[0])
    head = np.asarray(array[:n])
    tail = np.asarray(array[array.shape[0] - n :])
    return head, tail


def _equal(a, b) -> bool:
    if a is None or b is None:
        return a is None and b is None
    if a.shape != b.shape:
        return False
    if a.dtype.kind in "fc":
        return bool(np.array_equal(a, b, equal_nan=True))
    return bool(np.array_equal(a, b))


def check_unchanged(before: zarr.Group, after: zarr.Group, paths, rows: int = SAMPLE_ROWS):
    """Problems found comparing each array in ``paths`` between two versions of a store.

    Shape, chunk shape, dtype and the first and last ``rows`` values must match.
    """
    problems = []
    for path in paths:
        a, b = after[path], before[path]
        if a.shape != b.shape or a.chunks != b.chunks or a.dtype != b.dtype:
            problems.append(f"{path}: shape/chunks/dtype changed")
            continue
        (ah, at), (bh, bt) = _sample(a, rows), _sample(b, rows)
        if not _equal(ah, bh):
            problems.append(f"{path}: first values differ")
        if not _equal(at, bt):
            problems.append(f"{path}: last values differ")
    return problems


class MigrationError(RuntimeError):
    """A migration was not committed, or its commit changed more than metadata."""


@dataclass
class MigrationResult:
    """The outcome of :func:`migrate` for one store."""

    plan: UnindexPlan
    base: str
    snapshot: str | None = None


def migrate(
    repo,
    old: str = "time",
    new: str = ROW_DIM,
    coord: str | None = None,
    message: str | None = None,
    dry_run: bool = False,
    rows: int = SAMPLE_ROWS,
) -> MigrationResult:
    """Move a store's rows from indexed ``old`` onto unindexed ``new``, in one commit.

    Before committing, every changed array is compared with the base snapshot (shape,
    chunks, dtype and the first and last ``rows`` values). After, the commit's diff must
    list no added, deleted or rewritten chunk and no added or deleted node. The commit is
    not rebased: a writer committing meanwhile makes it fail rather than race.

    Args:
        repo: The store's repository, with write access.
        old: The indexed row dimension.
        new: The unindexed row dimension.
        coord: The row coordinate; ``old`` by default.
        message: Commit message; a default naming the change is used when omitted.
        dry_run: Plan only; write nothing.
        rows: Values compared at each end of every changed array.

    Returns:
        The plan, the base snapshot and the new snapshot (None when nothing changed).

    Raises:
        MigrationError: A check failed. Nothing is committed if it failed before the commit.
    """
    session = repo.readonly_session("main") if dry_run else repo.writable_session("main")
    base = session.snapshot_id
    if dry_run:
        plan = plan_unindex(
            zarr.open_group(session.store, mode="r", zarr_format=3), old, new, coord
        )
        return MigrationResult(plan, base)
    plan = unindex_dimension(session, old, new, coord)
    if not plan.paths:
        return MigrationResult(plan, base)
    before = zarr.open_group(repo.readonly_session(snapshot_id=base).store, mode="r")
    after = zarr.open_group(session.store, mode="r")
    problems = check_unchanged(before, after, plan.paths, rows)
    for path, names in plan.dims.items():
        if list(after[path].metadata.dimension_names or []) != names:
            problems.append(f"{path}: dimension_names not applied")
    if problems:
        raise MigrationError(f"not committed: {problems[:10]}")
    snapshot = session.commit(
        message
        or f"metadata: rows moved from indexed {old!r} onto unindexed {new!r} "
        f"({len(plan.dims)} array(s)); no chunk changed"
    )
    diff = repo.diff(from_snapshot_id=base, to_snapshot_id=snapshot)
    changed = {
        "new_arrays": diff.new_arrays,
        "new_groups": diff.new_groups,
        "deleted_arrays": diff.deleted_arrays,
        "deleted_groups": diff.deleted_groups,
        "updated_chunks": diff.updated_chunks,
    }
    bad = {k: v for k, v in changed.items() if v}
    if bad:
        raise MigrationError(f"commit {snapshot} changed more than metadata: {str(bad)[:500]}")
    return MigrationResult(plan, base, snapshot)
