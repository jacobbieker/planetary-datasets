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
import asyncio
import sys
from typing import Any

import icechunk
import numpy as np
import pandas as pd
import zarr

from planetary_datasets.common.densify import (
    DenseLayoutError,
    _axis_values,
    densify_append_axis,
)
from planetary_datasets.common.store import _axis_arrays, _chunk_count
from planetary_datasets.config import StoreMissing, get_config

CANDIDATE_DIMS = ("init_time", "time", "valid_time")
#: Most moved rows compared per array, besides the first and the last (chosen at random).
MOVED_SAMPLE = 1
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


def _first_step(total: int, length: int, alignment: str) -> int:
    """Axis step of the first row of an array of ``length`` rows: end- or start-aligned."""
    if alignment not in ("end", "start"):
        raise DenseLayoutError(f"alignment must be 'end' or 'start', got {alignment!r}")
    return total - length if alignment == "end" else 0


def _forward(old_axis: pd.Index, new_axis: pd.Index) -> np.ndarray | None:
    """New position of each old step, or None when either axis holds duplicates."""
    try:
        return new_axis.get_indexer(old_axis)
    except pd.errors.InvalidIndexError:
        return None


def spot_check(old: zarr.Group, new: zarr.Group, dim: str, alignment: str = "end") -> list[str]:
    """Compare the new layout with the old one, row by row where it matters.

    The new axis must equal the old one sorted. For every array spanning ``dim`` (coordinates
    and auxiliary variables included) the first row, the last row and up to
    :data:`MOVED_SAMPLE` rows that changed position are compared with the old row they came
    from. A short array is read as ``alignment``-aligned, as the densify places it.
    """
    old_axis = _axis_values(old, dim)
    new_axis = _axis_values(new, dim)
    forward = _forward(old_axis, new_axis)
    if forward is None:
        return [f"{dim} holds duplicated values (old or new layout)"]
    if not new_axis.equals(old_axis.sort_values()):
        return [f"{dim} is not the old axis sorted"]
    total = len(new_axis)
    rng = np.random.default_rng(0)
    problems = []
    for path, array, position in _axis_arrays(old, dim):
        if path == dim:
            continue
        length = array.shape[position]
        first = _first_step(total, length, alignment)
        destination = forward[first : first + length]
        moved = np.flatnonzero(destination != np.arange(length))
        if len(moved) > MOVED_SAMPLE:
            moved = rng.choice(moved, MOVED_SAMPLE, replace=False)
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


REF_BATCH = 1_000_000


def _refs(store: Any, path: str) -> pd.DataFrame:
    """Every chunk reference of one array: grid coordinates, kind, location, offset, length.

    Read from the manifests alone, no chunk is fetched. Inline chunks carry their bytes.
    """

    async def collect() -> list[pd.DataFrame]:
        frames = []
        async for coords, kinds, paths, offsets, lengths, inlined in store.array_chunk_iterator(
            path, REF_BATCH
        ):
            locations = list(paths)
            for row, payload in inlined.items():
                locations[row] = "inline:" + bytes(payload).hex()
            frame = pd.DataFrame(np.asarray(coords, dtype="int64"), columns=range(coords.shape[1]))
            frame["kind"] = np.asarray(kinds, dtype="int64")
            frame["location"] = locations
            frame["offset"] = np.asarray(offsets, dtype="int64")
            frame["length"] = np.asarray(lengths, dtype="int64")
            frames.append(frame)
        return frames

    frames = asyncio.run(collect())
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def ref_check(
    old_store: Any, new_store: Any, old: zarr.Group, dim: str, alignment: str = "end"
) -> tuple[list[str], dict[str, int]]:
    """Check every chunk reference moved to the place the new axis puts it.

    For each array spanning ``dim`` the references of the old snapshot, with the position
    along ``dim`` replaced by the row's new position (a short array is ``alignment``-aligned,
    ``"end"`` as the out-of-order backfills leave it), must equal the references of the new
    one exactly: same kind and inline bytes, and for native and virtual references the same
    location, offset and length, with none lost, added or duplicated. Only what the manifests
    expose is compared: a virtual reference's etag or last-modified time is not.

    Returns:
        The problems, and for each array the number of references compared. A store, or an
        array with chunks in its grid, that compares no reference at all is a problem, so the
        check cannot pass by comparing nothing.
    """
    new_axis = _axis_values(new_store_group(new_store), dim)
    old_axis = _axis_values(old, dim)
    forward = _forward(old_axis, new_axis)
    if forward is None:
        return [f"{dim} holds duplicated values (old or new layout)"], {}
    total = len(new_axis)
    problems: list[str] = []
    compared: dict[str, int] = {}
    for path, array, position in _axis_arrays(old, dim):
        if path == dim:
            continue
        length = array.shape[position]
        chunk = array.chunks[position]
        if chunk != 1:
            problems.append(f"{path}: {chunk} steps per chunk, references cannot be compared")
            continue
        first = _first_step(total, length, alignment)
        destination = forward[first : first + length]
        before = _refs(old_store, path)
        after = _refs(new_store, path)
        compared[path] = len(before)
        if len(before) != len(after):
            problems.append(f"{path}: {len(before)} references before, {len(after)} after")
            continue
        if before.empty:
            if _chunk_count(array):
                problems.append(f"{path}: no chunk reference found, nothing compared")
            continue
        expected = before.copy()
        expected[position] = destination[before[position].to_numpy()].astype("int64")
        coords = list(range(before.shape[1] - 4))
        keys = coords + ["kind", "location", "offset", "length"]
        expected = expected[keys].sort_values(coords).reset_index(drop=True)
        after = after[keys].sort_values(coords).reset_index(drop=True)
        if not expected.equals(after):
            differing = int((expected != after).any(axis=1).sum())
            problems.append(f"{path}: {differing} chunk reference(s) differ from the old ones")
    if not sum(compared.values()):
        problems.append("no chunk reference was compared in the whole store")
    return problems, compared


def new_store_group(store: Any) -> zarr.Group:
    """A read-only group over a store."""
    return zarr.open_group(store, mode="r")


def densify_checked(
    repo: icechunk.Repository, dim: str, *, apply: bool, alignment: str = "end"
) -> dict[str, Any]:
    """Densify one store, verify it uncommitted, and commit only if it passes.

    Returns:
        ``status`` (``dense``, ``dry-run``, ``committed``, ``failed`` or ``refused``),
        ``summary`` and ``problems``; ``tip`` and ``corrects`` once committed.
    """
    session, summary = densify_append_axis(repo, dim, commit=False, alignment=alignment)
    result: dict[str, Any] = {"summary": summary, "problems": []}
    if summary["dense"]:
        return {**result, "status": "dense"}
    corrected = summary["snapshot"]
    old = zarr.open_group(repo.readonly_session(snapshot_id=corrected).store, mode="r")
    new = zarr.open_group(session.store, mode="r")
    old_store = repo.readonly_session(snapshot_id=corrected).store
    ref_problems, compared = ref_check(old_store, session.store, old, dim, alignment)
    result["refs_compared"] = sum(compared.values())
    problems = group_problems(new, dim) + ref_problems + spot_check(old, new, dim, alignment)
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
    final_store = repo.readonly_session(snapshot_id=tip).store
    ref_problems, compared = ref_check(old_store, final_store, old, dim, alignment)
    result["refs_compared"] = sum(compared.values())
    problems = group_problems(final, dim) + ref_problems + spot_check(old, final, dim, alignment)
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
