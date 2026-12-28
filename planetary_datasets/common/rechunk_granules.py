"""Copy a granule store into a new one in time order with a finer chunking.

The padded EUMETSAT swath stores (MHS, AMSU-A, ...) hold one orbit per step of ``time``, 100
steps per chunk, in the order the backfills ran. A read of a few orbits then decodes whole
100-orbit chunks, several of them for one 6 h window. This copies every array that has the
granule axis (found by dimension name) into a NEW repository sorted by that axis, with
``granules_per_chunk`` orbits per chunk (and optionally zarr v3 shards of ``shard_granules``
orbits). Arrays without the axis, including 0-d ones, are copied unchanged. The source's
``granule_index`` group is rebuilt in the copy; any other subgroup is refused rather than
dropped. The source is only read.

Three resumable steps, each recorded in the root attribute ``rechunk``:

1. copy, committing every ``commit_every`` batches;
2. verify, comparing EVERY array bit for bit against the source in sorted order (NaN equals
   NaN) in bounded batches, plus dtype, fill value, attributes, dimension names and chunking;
3. finish, one commit holding the rebuilt ``granule_index``, the ``revisions`` entry and
   ``complete``. A finished copy is never touched again: a rerun returns at once.

The source snapshot is pinned: the run refuses when the source tip is not that snapshot at
the start or at the end.
"""

from __future__ import annotations

import concurrent.futures as cf
import time
from dataclasses import dataclass

import numpy as np
import zarr
from loguru import logger

from planetary_datasets.common import granule_index as gi
from planetary_datasets.common.store import add_revision

PROGRESS_ATTR = "rechunk"

#: Destination stores must live under one of these top-level bucket folders.
ALLOWED_PREFIXES = ("bkr/polar/",)

#: Bytes one array's rows may take in memory per batch.
MAX_BATCH_BYTES = 3 << 30

_INT64_MIN = np.iinfo("int64").min


class RechunkRefused(ValueError):
    """The copy would be unsafe or inconsistent, so nothing was changed."""


@dataclass(frozen=True)
class Layout:
    """Chunking of the destination along the granule axis.

    Attributes:
        granules_per_chunk: Granules in one (inner) chunk.
        shard_granules: Granules in one shard, a multiple of ``granules_per_chunk``; None
            for no sharding.
    """

    granules_per_chunk: int = 1
    shard_granules: int | None = None

    def __post_init__(self):
        if self.granules_per_chunk < 1:
            raise ValueError("granules_per_chunk must be >= 1")
        if self.shard_granules is not None and self.shard_granules % self.granules_per_chunk:
            raise ValueError("shard_granules must be a multiple of granules_per_chunk")

    @property
    def step(self) -> int:
        """Granules per stored object (the shard when sharded, else the chunk)."""
        return self.shard_granules or self.granules_per_chunk


def _as_int64(values: np.ndarray) -> np.ndarray:
    if values.dtype.kind in "mM":
        return values.view("int64")
    if values.dtype.kind not in "iu":
        raise RechunkRefused(f"the granule axis has dtype {values.dtype}, not a time")
    return values.astype("int64")


def granule_order(root, dim: str = "time") -> np.ndarray:
    """Source positions in destination order: ascending ``dim``, ties by position.

    Raises:
        RechunkRefused: A time is NaT or the minimum integer.
    """
    values = _as_int64(root[dim][:])
    if (values == _INT64_MIN).any():
        raise RechunkRefused(f"{dim} holds NaT or int-min times; refusing to order them")
    return np.lexsort((np.arange(values.shape[0]), values)).astype("int64")


def duplicate_times(root, dim: str = "time") -> dict:
    """Repeated ``dim`` values: ``{"count": rows involved, "values": [first few]}``."""
    values, counts = np.unique(_as_int64(root[dim][:]), return_counts=True)
    repeated = counts > 1
    return {
        "count": int(counts[repeated].sum()),
        "values": [int(v) for v in values[repeated][:10]],
    }


def _plan(src, dim: str) -> tuple[list[str], list[str]]:
    """Names of the arrays on the granule axis and of those without it.

    Raises:
        RechunkRefused: A subgroup other than the index, an array with no dimension names, or
            the axis anywhere but first.
    """
    length = src[dim].shape[0]
    on_axis, other = [], []
    for name, array in src.arrays():
        names = array.metadata.dimension_names
        if names is None and array.ndim:
            raise RechunkRefused(f"{name} has no dimension names")
        names = names or ()
        if dim in names[1:]:
            raise RechunkRefused(f"{name} has {dim} as other than its first dimension")
        if array.dtype.hasobject:
            raise RechunkRefused(f"{name} has an object dtype; only fixed-width types are copied")
        if names and names[0] == dim:
            if array.shape[0] != length:
                raise RechunkRefused(f"{name} is {array.shape[0]} long on {dim}, not {length}")
            on_axis.append(name)
        else:
            other.append(name)
    groups = [name for name, _ in src.groups() if name != gi.GROUP]
    if groups:
        raise RechunkRefused(f"subgroups {groups} would be dropped; not handled")
    return on_axis, other


def _create_like(dst_root, name: str, src, layout: Layout | None, length: int):
    """Create the copy of ``src``; on the granule axis when ``layout`` is given."""
    shape, chunks, shards = src.shape, src.chunks, None
    if layout is not None:
        shape = (length, *src.shape[1:])
        chunks = (layout.granules_per_chunk, *src.chunks[1:])
        if layout.shard_granules:
            shards = (layout.shard_granules, *src.chunks[1:])
    return dst_root.create_array(
        name,
        shape=shape,
        dtype=src.dtype,
        chunks=chunks,
        shards=shards,
        filters=src.filters or None,
        serializer=src.serializer,
        compressors=src.compressors or None,
        fill_value=src.fill_value,
        attributes=dict(src.attrs),
        dimension_names=src.metadata.dimension_names,
        overwrite=False,
    )


def _read_rows(src, positions: np.ndarray, workers: int) -> np.ndarray:
    """Rows ``positions`` of ``src`` along axis 0, decoding each source chunk once."""
    out = np.empty((len(positions), *src.shape[1:]), dtype=src.dtype)
    step = src.chunks[0]
    chunk_of = positions // step
    groups = [np.flatnonzero(chunk_of == c) for c in np.unique(chunk_of)]

    def load(rows: np.ndarray) -> None:
        wanted = positions[rows]
        low, high = int(wanted.min()), int(wanted.max()) + 1
        out[rows] = src[low:high][wanted - low]

    with cf.ThreadPoolExecutor(workers) as pool:
        list(pool.map(load, groups))
    return out


def _same_attrs(left, right) -> bool:
    """Equality of attribute values, with NaN equal to NaN at any depth."""
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(_same_attrs(left[k], right[k]) for k in left)
    if isinstance(left, (list, tuple)) and isinstance(right, (list, tuple)):
        return len(left) == len(right) and all(_same_attrs(a, b) for a, b in zip(left, right))
    if isinstance(left, float) and isinstance(right, float) and left != left:
        return right != right
    return left == right


def _same_bits(left: np.ndarray, right: np.ndarray) -> bool:
    """Bit-for-bit equality (so NaN equals NaN and -0.0 differs from 0.0).

    Raises:
        RechunkRefused: An object-dtype array, whose bytes are pointers, not values.
    """
    if left.dtype.hasobject or right.dtype.hasobject:
        raise RechunkRefused("object-dtype arrays cannot be compared bit for bit")
    if left.shape != right.shape or left.dtype != right.dtype:
        return False
    return np.array_equal(
        np.ascontiguousarray(left).view(np.uint8), np.ascontiguousarray(right).view(np.uint8)
    )


def _batch_granules(src, names: list[str], layout: Layout, requested: int | None) -> int:
    """Granules per round: ``requested``, or what fits :data:`MAX_BATCH_BYTES`; whole steps."""
    per_granule = max(
        (src[n].dtype.itemsize * int(np.prod(src[n].shape[1:], dtype="int64")) for n in names),
        default=1,
    )
    batch = requested or max(MAX_BATCH_BYTES // max(per_granule, 1), 1)
    return max(layout.step, batch // layout.step * layout.step)


def _fresh_session(dst_repo):
    session = dst_repo.writable_session("main")
    return session, zarr.open_group(session.store, mode="a")


def _commit_state(session, dst_root, state: dict, message: str) -> str:
    dst_root.attrs.update({PROGRESS_ATTR: state})
    return session.commit(message)


def _check_source_unmoved(src_repo, snapshot: str, when: str) -> None:
    tip = src_repo.lookup_branch("main")
    if tip != snapshot:
        raise RechunkRefused(f"source tip {tip} is not the pinned snapshot {snapshot} {when}")


def _verify_metadata(src, dst, name: str, layout: Layout | None) -> None:
    left, right = src[name], dst[name]
    problems = []
    if left.dtype != right.dtype:
        problems.append("dtype")
    if not _same_bits(np.asarray(left.fill_value), np.asarray(right.fill_value)):
        problems.append("fill value")
    if not _same_attrs(dict(left.attrs), dict(right.attrs)):
        problems.append("attributes")
    if left.metadata.dimension_names != right.metadata.dimension_names:
        problems.append("dimension names")
    if layout is None:
        if left.shape != right.shape or left.chunks != right.chunks:
            problems.append("shape or chunks")
    else:
        rest = left.chunks[1:]
        shards = (layout.shard_granules, *rest) if layout.shard_granules else None
        if right.chunks != (layout.granules_per_chunk, *rest) or right.shards != shards:
            problems.append("chunks")
    if problems:
        raise RechunkRefused(f"{name} differs from the source in {', '.join(problems)}")


def rechunk(
    src_repo,
    dst_repo,
    layout: Layout,
    *,
    code_sha: str,
    dim: str = "time",
    source_snapshot: str | None = None,
    allow_subset: bool = False,
    limit: int | None = None,
    offset: int = 0,
    batch: int | None = None,
    commit_every: int = 4,
    workers: int = 6,
) -> str:
    """Copy ``src_repo`` into ``dst_repo`` in time order, verify it and rebuild the index.

    Args:
        src_repo: Repository to read; opened read-only at ``source_snapshot``.
        dst_repo: Repository to write: empty, or started by an earlier run of this function
            with the same arguments.
        layout: Chunking along the granule axis.
        code_sha: Git SHA of this code, recorded in commits and attributes.
        dim: The granule axis.
        source_snapshot: Snapshot to copy (default: the tip now). The source tip must still be
            it at the start and the end.
        allow_subset: Permit ``limit`` and ``offset`` (benchmarks into a non-production store).
        limit: Copy only this many granules in time order.
        offset: Time rank of the first granule copied.
        batch: Granules per round; default what fits :data:`MAX_BATCH_BYTES`.
        commit_every: Rounds per progress commit.
        workers: Source chunks decoded in parallel.

    Returns:
        The tip snapshot id of the finished destination. A destination already finished is
        returned as it is, with no commit.

    Raises:
        RechunkRefused: Anything unsafe: the source moved, a destination that is not ours or
            was started with other arguments, NaT times, subgroups, a verification failure.
    """
    if (limit is not None or offset) and not allow_subset:
        raise RechunkRefused("limit and offset are only for a non-production destination")
    session, dst = _fresh_session(dst_repo)
    state = dict(dst.attrs).get(PROGRESS_ATTR)
    if state is not None and state.get("complete"):
        asked = {
            "granules_per_chunk": layout.granules_per_chunk,
            "shard_granules": layout.shard_granules,
            "offset": int(offset),
            "limit": limit,
        }
        if source_snapshot is not None:
            asked["source_snapshot"] = source_snapshot
        mismatched = {k: (state.get(k), v) for k, v in asked.items() if state.get(k) != v}
        if mismatched:
            raise RechunkRefused(f"the destination was started with other arguments: {mismatched}")
        logger.info("rechunk already complete; nothing to do")
        return dst_repo.lookup_branch("main")
    snapshot = source_snapshot or (state or {}).get("source_snapshot")
    snapshot = snapshot or src_repo.lookup_branch("main")
    _check_source_unmoved(src_repo, snapshot, "at the start")
    src = zarr.open_group(src_repo.readonly_session(snapshot_id=snapshot).store, mode="r")
    on_axis, other = _plan(src, dim)
    order = granule_order(src, dim)
    total = len(order) - offset if limit is None else min(limit, len(order) - offset)
    if total <= 0:
        raise RechunkRefused("nothing to copy")
    order = order[offset : offset + total]
    duplicates = duplicate_times(src, dim)

    wanted = {
        "source_snapshot": snapshot,
        "granules_per_chunk": layout.granules_per_chunk,
        "shard_granules": layout.shard_granules,
        "offset": int(offset),
        "limit": limit,
        "rows_total": int(total),
    }
    if state is None:
        if any(True for _ in dst.members()):
            raise RechunkRefused("the destination holds data this tool did not write")
        for name in on_axis:
            _create_like(dst, name, src[name], layout, total)
        for name in other:
            array = _create_like(dst, name, src[name], None, 0)
            array[...] = src[name][...]
        dst.attrs.update(dict(src.attrs))
        state = {
            **wanted,
            "code_sha": code_sha,
            "rows_written": 0,
            "verified_rows": 0,
            "complete": False,
            "duplicate_times": duplicates,
        }
        _commit_state(session, dst, state, f"rechunk: layout of {total} granules from {snapshot}")
    else:
        state = dict(state)
        mismatched = {k: (state.get(k), v) for k, v in wanted.items() if state.get(k) != v}
        if mismatched:
            raise RechunkRefused(f"the destination was started with other arguments: {mismatched}")

    step = _batch_granules(src, on_axis, layout, batch)
    started = time.time()

    rounds = 0
    session, dst = _fresh_session(dst_repo)
    for low in range(state["rows_written"], total, step):
        positions = order[low : low + step]
        for name in on_axis:
            dst[name][low : low + len(positions)] = _read_rows(src[name], positions, workers)
        rounds += 1
        written = low + len(positions)
        if rounds % commit_every == 0 or written == total:
            state["rows_written"] = int(written)
            _commit_state(session, dst, state, f"rechunk: copied {written}/{total}")
            session, dst = _fresh_session(dst_repo)
            logger.info(f"copied {written}/{total} granules, {time.time() - started:.0f} s")

    for name in on_axis:
        _verify_metadata(src, dst, name, layout)
    for name in other:
        _verify_metadata(src, dst, name, None)
        if not _same_bits(src[name][...], dst[name][...]):
            raise RechunkRefused(f"{name} differs from the source")
    rounds = 0
    for low in range(state["verified_rows"], total, step):
        positions = order[low : low + step]
        for name in on_axis:
            expected = _read_rows(src[name], positions, workers)
            if not _same_bits(expected, dst[name][low : low + len(positions)]):
                raise RechunkRefused(f"{name} differs from the source in rows {low}..")
        rounds += 1
        done = low + len(positions)
        if rounds % commit_every == 0 or done == total:
            state["verified_rows"] = int(done)
            _commit_state(session, dst, state, f"rechunk: verified {done}/{total}")
            session, dst = _fresh_session(dst_repo)
            logger.info(f"verified {done}/{total} granules, {time.time() - started:.0f} s")

    _check_source_unmoved(src_repo, snapshot, "at the end")
    return _finish(dst_repo, state, layout, code_sha, dim, offset, duplicates)


def _finish(dst_repo, state: dict, layout: Layout, code_sha: str, dim: str, offset: int, dup):
    """Rebuild the index, check it, and commit it with the revision and ``complete``."""
    total = state["rows_total"]
    note = (
        f"rechunked from snapshot {state['source_snapshot']}: {total} granules"
        f"{f' from time rank {offset}' if offset else ''} in ascending {dim}, "
        f"{layout.granules_per_chunk} per chunk"
        f"{f', shards of {layout.shard_granules}' if layout.shard_granules else ''}; "
        f"granule_index rebuilt; verified bit for bit against the source; code {code_sha}"
    )
    if dup["count"]:
        note += (
            f"; WARNING {dup['count']} rows share a {dim} value with another "
            f"(first values {dup['values']}); all kept"
        )

    def finish(root) -> None:
        index = root[gi.GROUP]
        position = index["position"][:]
        if not np.array_equal(np.sort(position), np.arange(total)):
            raise RechunkRefused("granule_index positions are not a permutation of the rows")
        times = index["time"][:]
        if (np.diff(times) < 0).any():
            raise RechunkRefused("granule_index time is not ascending")
        key = "start_time" if "start_time" in root else dim
        if not np.array_equal(root[key][:][position], times):
            raise RechunkRefused("granule_index does not match the stored times")
        if index.attrs["out_of_order_blocks"] != 0:
            raise RechunkRefused(f"{dim} of the copy is not in ascending order")
        add_revision(
            root,
            note,
            dst_repo.lookup_branch("main"),
            {PROGRESS_ATTR: {**state, "complete": True}},
        )

    return gi.write_index(dst_repo, code_sha=code_sha, dim=dim, root_update=finish)


def _nested(first, second) -> bool:
    """True when path ``first`` is ``second`` or inside it, or the other way round."""
    short, long = sorted((first.parts, second.parts), key=len)
    return long[: len(short)] == short


def check_destination(source: str, destination: str, local_destination=None, config=None) -> None:
    """Refuse a destination that is, contains or sits inside the source, or is out of bounds.

    Args:
        source: Source store prefix.
        destination: Destination store prefix (ignored for the folder check when
            ``local_destination`` is given, which is not a bucket store).
        local_destination: Local directory the copy would be written to, or None.
        config: A config whose local store path, when set, is where source prefixes live.

    Raises:
        RechunkRefused: The prefixes or the paths are equal or nested, or a bucket destination
            is not under :data:`ALLOWED_PREFIXES`.
    """
    import pathlib

    if local_destination is not None:
        target = pathlib.Path(local_destination).expanduser().resolve()
        if config is not None and config.use_local_store:
            if _nested(target, config.local_store_path(source).resolve()):
                raise RechunkRefused("the local destination is, contains or is inside the source")
        return
    first = pathlib.PurePosixPath(source.strip("/"))
    second = pathlib.PurePosixPath(destination.strip("/"))
    if _nested(first, second):
        raise RechunkRefused("the destination is, contains or is inside the source")
    if not destination.startswith(ALLOWED_PREFIXES):
        raise RechunkRefused(f"the destination must be under {ALLOWED_PREFIXES}")


def main(argv=None) -> int:
    """Command line; see ``--help``."""
    import argparse

    import icechunk

    from planetary_datasets.config import get_config

    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("source", help="source store prefix, e.g. bkr/polar/metop_mhs.icechunk")
    parser.add_argument(
        "destination", help="new store prefix, e.g. bkr/polar/metop_mhs_v2.icechunk"
    )
    parser.add_argument("--code-sha", required=True)
    parser.add_argument("--granules-per-chunk", type=int, default=4)
    parser.add_argument("--shard-granules", type=int)
    parser.add_argument("--dim", default="time")
    parser.add_argument("--source-snapshot", help="pin this snapshot (default: the tip now)")
    parser.add_argument("--batch", type=int, help="granules per round (default: by memory)")
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--limit", type=int, help="copy only N (needs --destination-local)")
    parser.add_argument("--offset", type=int, default=0, help="as --limit")
    parser.add_argument("--destination-local", help="write to this local directory instead")
    args = parser.parse_args(argv)
    config = get_config()
    if args.destination_local:
        check_destination(args.source, args.destination, args.destination_local, config)
        storage = icechunk.local_filesystem_storage(args.destination_local)
    else:
        if args.limit is not None or args.offset:
            raise RechunkRefused("--limit and --offset need --destination-local")
        check_destination(args.source, args.destination)
        storage = config.icechunk_storage(args.destination)
    src_repo = icechunk.Repository.open(config.icechunk_storage(args.source))
    if icechunk.Repository.exists(storage):
        dst_repo = icechunk.Repository.open(storage)
    else:
        dst_repo = icechunk.Repository.create(storage)
    snapshot = rechunk(
        src_repo,
        dst_repo,
        Layout(args.granules_per_chunk, args.shard_granules),
        code_sha=args.code_sha,
        dim=args.dim,
        source_snapshot=args.source_snapshot,
        allow_subset=bool(args.destination_local),
        limit=args.limit,
        offset=args.offset,
        batch=args.batch,
        workers=args.workers,
    )
    print(snapshot)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
