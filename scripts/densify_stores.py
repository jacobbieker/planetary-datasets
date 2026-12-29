"""Sort the append axis of stores and put every array on all of it (C9), one new commit each.

    python scripts/densify_stores.py [--apply] [--dim DIM] PREFIX [PREFIX ...]

PREFIX is ``dmi/amps_d1`` or ``bkr/dmi/amps_d1.icechunk``. Without ``--apply`` the work is
done in an uncommitted session and only a summary is printed. With it, each store gets one new
commit (:func:`planetary_datasets.common.densify.densify_append_axis`; nothing is deleted and
the snapshot it corrects stays in the history), then a readback: no axis problems remain, the
axis is ascending, and sampled rows of every array equal the row they came from in the old
snapshot. A store whose axis holds duplicated values is reported and left alone, because
dropping a duplicate is only safe once the copies are known to be identical.

The readback runs on the uncommitted session, so a failing store never reaches the branch;
the commit is refused when ``main`` has moved since the session was opened. Only manifests
change: chunk references (virtual ones included) are re-pointed, never read or materialised.
A short array is taken to be end-aligned: row ``i`` of ``n`` rows on an axis of ``N`` steps
belongs to step ``N - n + i`` (the layout out-of-order backfills leave), and the readback checks
exactly that against the old snapshot. Arrays nested in sub-groups, which the densify does not
move, make a store refuse.
"""

from __future__ import annotations

import argparse
import sys
from typing import Any

import icechunk
import numpy as np
import zarr

from planetary_datasets.common.densify import (
    DenseLayoutError,
    _axis_values,
    densify_append_axis,
)
from planetary_datasets.common.store import _axis_arrays
from planetary_datasets.config import StoreMissing, get_config

CANDIDATE_DIMS = ("init_time", "time", "valid_time")
#: Most moved rows compared per array, besides the first and the last (chosen at random).
MOVED_SAMPLE = 200
#: Most bytes the readback reads for one store (both snapshots); the number of moved rows
#: compared per array shrinks to fit, never below one besides the first and the last row.
READ_BUDGET_BYTES = 24 * 10**9
#: Rows larger than this (bytes) are compared on their first and last chunk only.
ROW_BYTES_LIMIT = 256 * 2**20


def unsorted_dims(group: zarr.Group) -> list[str]:
    """Every candidate append axis that is a 1-D coordinate and not ascending."""
    return [
        name
        for name in CANDIDATE_DIMS
        if name in group
        and group[name].ndim == 1
        and not _axis_values(group, name).is_monotonic_increasing
    ]


def nested_arrays(group: zarr.Group, dim: str) -> list[str]:
    """Arrays in sub-groups that span ``dim`` (the densify only moves top-level ones)."""
    return [
        path
        for path, node in group.members(max_depth=None)
        if "/" in path
        and isinstance(node, zarr.Array)
        and dim in (node.metadata.dimension_names or ())
    ]


def group_problems(group: zarr.Group, dim: str) -> list[str]:
    """What is still wrong with the axis of an (even uncommitted) store."""
    axis = _axis_values(group, dim)
    problems = []
    if not axis.is_unique:
        problems.append(f"{dim} holds {int(axis.duplicated().sum())} duplicated value(s)")
    if not axis.is_monotonic_increasing:
        problems.append(f"{dim} is not ascending")
    for path, array, position in _axis_arrays(group, dim):
        if array.shape[position] != len(axis):
            problems.append(f"{path} has {array.shape[position]} rows on {len(axis)} steps")
    return problems


def spot_check(old: zarr.Group, new: zarr.Group, dim: str) -> list[str]:
    """Compare the new layout with the old one, row by row where it matters.

    The new axis must equal the old one sorted. For every array spanning ``dim`` (coordinates
    and auxiliary variables included) the first row, the last row and up to
    :data:`MOVED_SAMPLE` rows that changed position are compared with the old row they came
    from. A short array is read as end-aligned, as the densify places it.
    """
    old_axis = _axis_values(old, dim)
    new_axis = _axis_values(new, dim)
    if not new_axis.equals(old_axis.sort_values()):
        return [f"{dim} is not the old axis sorted"]
    forward = new_axis.get_indexer(old_axis)
    total = len(new_axis)
    rng = np.random.default_rng(0)
    problems = []
    arrays = [(p, a, pos) for p, a, pos in _axis_arrays(old, dim) if p != dim]
    moved_sample = _moved_sample(arrays)
    for path, array, position in arrays:
        length = array.shape[position]
        first = total - length
        destination = forward[first : first + length]
        moved = np.flatnonzero(destination != np.arange(length))
        if len(moved) > moved_sample:
            moved = rng.choice(moved, moved_sample, replace=False)
        for src in sorted({0, length - 1, *moved.tolist()}):
            dst = int(destination[src])
            for block in _blocks(array, position):
                index = list(block)
                index[position] = src
                before = np.asarray(array[tuple(index)])
                index[position] = dst
                after = np.asarray(new[path][tuple(index)])
                kind = before.dtype.kind
                same = np.array_equal(before, after, equal_nan=kind in "fcmM")
                if not same:
                    problems.append(f"{path}: old row {src} differs from new row {dst}")
                    break
    return problems


def _row_check_bytes(array: zarr.Array, position: int) -> int:
    """Bytes read to compare one row of ``array`` in both snapshots."""
    total = 0
    for block in _blocks(array, position):
        shape = [
            len(range(*piece.indices(size))) for piece, size in zip(block, array.shape, strict=True)
        ]
        shape[position] = 1
        total += int(np.prod(shape)) * array.dtype.itemsize
    return 2 * total


def _moved_sample(arrays: list[tuple[str, zarr.Array, int]]) -> int:
    """Moved rows to compare per array: :data:`MOVED_SAMPLE`, less if the byte budget needs it."""
    per_row = sum(_row_check_bytes(a, pos) for _, a, pos in arrays) or 1
    return int(max(1, min(MOVED_SAMPLE, READ_BUDGET_BYTES // per_row - 2)))


def _blocks(array: zarr.Array, position: int) -> list[tuple[Any, ...]]:
    """Index tuples that read a row of ``array`` whole, or only its first and last chunk.

    A row of a large array (a model-level field on an unstructured grid) can be many GB, and
    the readback reads many rows. Rows over :data:`ROW_BYTES_LIMIT` are compared on the first
    and last chunk block of the row; the densify moves whole chunks by the same row rule, so a
    wrong row mapping shows in any chunk of it.
    """
    shape = list(array.shape)
    shape[position] = 1
    if int(np.prod(shape)) * array.dtype.itemsize <= ROW_BYTES_LIMIT:
        return [tuple(slice(None) for _ in shape)]
    first = tuple(slice(0, c) for c in array.chunks)
    last = tuple(slice(max(n - c, 0), n) for n, c in zip(array.shape, array.chunks, strict=True))
    return [first, last]


def densify_checked(repo: icechunk.Repository, dim: str, *, apply: bool) -> dict[str, Any]:
    """Densify one store, verify it uncommitted, and commit only if it passes.

    Returns:
        ``status`` (``dense``, ``dry-run``, ``committed``, ``failed`` or ``refused``),
        ``summary`` and ``problems``; ``tip`` and ``corrects`` once committed.
    """
    session, summary = densify_append_axis(repo, dim, commit=False)
    result: dict[str, Any] = {"summary": summary, "problems": []}
    if summary["dense"]:
        return {**result, "status": "dense"}
    corrected = summary["snapshot"]
    old = zarr.open_group(repo.readonly_session(snapshot_id=corrected).store, mode="r")
    new = zarr.open_group(session.store, mode="r")
    problems = group_problems(new, dim) + spot_check(old, new, dim)
    if problems:
        return {**result, "status": "failed", "problems": problems}
    if not apply:
        return {**result, "status": "dry-run"}
    if repo.lookup_branch("main") != corrected:
        return {**result, "status": "refused", "problems": ["main moved since it was read"]}
    try:
        tip = session.commit(f"Densify {dim}: correct snapshot {corrected}")
    except icechunk.ConflictError:
        return {**result, "status": "refused", "problems": ["conflicting commit on main"]}
    final = zarr.open_group(repo.readonly_session(snapshot_id=tip).store, mode="r")
    problems = group_problems(final, dim) + spot_check(old, final, dim)
    return {**result, "status": "committed", "tip": tip, "problems": problems}


def main() -> int:
    """Dry-run or apply the densify to each store given."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("prefixes", nargs="+")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument(
        "--dim", help="append axis (init_time, time or valid_time); needed if several are unsorted"
    )
    args = parser.parse_args()
    failed = 0
    for given in args.prefixes:
        key = given.removeprefix("bkr/").removesuffix(".icechunk")
        try:
            repo = get_config().icechunk_repo_existing(f"bkr/{key}.icechunk")
        except StoreMissing as err:
            print(f"{key}: REFUSED, {err}", flush=True)
            failed += 1
            continue
        group = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
        dims = [args.dim] if args.dim else unsorted_dims(group)
        if not dims:
            print(f"{key}: no unsorted axis, nothing to do", flush=True)
            continue
        if len(dims) > 1:
            print(f"{key}: REFUSED, several unsorted axes {dims}; pass --dim", flush=True)
            failed += 1
            continue
        dim = dims[0]
        if not _axis_values(group, dim).is_unique:
            print(f"{key}: SKIPPED, {dim} has duplicates; resolve them first", flush=True)
            failed += 1
            continue
        if nested := nested_arrays(group, dim):
            print(f"{key}: REFUSED, arrays in sub-groups span {dim}: {nested[:5]}", flush=True)
            failed += 1
            continue
        try:
            result = densify_checked(repo, dim, apply=args.apply)
        except DenseLayoutError as err:
            print(f"{key}: REFUSED {err}", flush=True)
            failed += 1
            continue
        print(f"{key}: dim {dim} {result}", flush=True)
        failed += result["status"] in ("failed", "refused") or bool(result["problems"])
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
