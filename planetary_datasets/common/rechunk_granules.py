"""Copy a granule store into a new one in time order with a finer chunking.

The padded EUMETSAT swath stores (MHS, AMSU-A, ...) hold one orbit per step of ``time``, 100
steps per chunk, in the order the backfills ran. A read of a few orbits then decodes whole
100-orbit chunks, several of them for one 6 h window. This copies every array that has the
granule axis into a NEW repository sorted by that axis, with ``granules_per_chunk`` orbits per
chunk (and optionally zarr v3 shards of ``shard_granules`` orbits), then rebuilds the
``granule_index`` group there. The source is only read.

Values, dtypes, fill values, attributes, dimension names and codecs are copied as they are; no
variable is dropped. The copy commits every ``commit_every`` rows and records how far it got in
the root attribute ``rechunk``, so a rerun resumes where the last commit stopped.
"""

from __future__ import annotations

import concurrent.futures as cf
import time
from dataclasses import dataclass

import numpy as np
import zarr
from loguru import logger

from planetary_datasets.common import granule_index as gi

PROGRESS_ATTR = "rechunk"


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


def granule_order(root, dim: str = "time") -> np.ndarray:
    """Source positions in destination order: ascending ``dim``, ties by position."""
    values = root[dim][:]
    return np.lexsort((np.arange(values.shape[0]), values)).astype("int64")


def _create_like(dst_root, name: str, src, layout: Layout, length: int):
    chunks = (layout.granules_per_chunk, *src.chunks[1:])
    shards = None
    if layout.shard_granules:
        shards = (layout.shard_granules, *src.chunks[1:])
    return dst_root.create_array(
        name,
        shape=(length, *src.shape[1:]),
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
    """Rows ``positions`` of ``src`` along axis 0, reading each source chunk once."""
    out = np.empty((len(positions), *src.shape[1:]), dtype=src.dtype)
    step = src.chunks[0]
    chunk_of = positions // step
    groups = [np.flatnonzero(chunk_of == c) for c in np.unique(chunk_of)]

    def load(rows: np.ndarray) -> None:
        wanted = positions[rows]
        low, high = int(wanted.min()), int(wanted.max()) + 1
        block = src[low:high]
        out[rows] = block[wanted - low]

    with cf.ThreadPoolExecutor(workers) as pool:
        list(pool.map(load, groups))
    return out


def rechunk(
    src_repo,
    dst_repo,
    layout: Layout,
    *,
    code_sha: str,
    dim: str = "time",
    limit: int | None = None,
    offset: int = 0,
    batch: int = 480,
    commit_every: int = 4,
    workers: int = 6,
    source_snapshot: str | None = None,
) -> str:
    """Copy ``src_repo`` into ``dst_repo`` in time order and rebuild the granule index.

    Args:
        src_repo: Repository to read; opened read-only at ``source_snapshot`` (default: tip).
        dst_repo: Repository to write, created empty or half-copied by an earlier run of this.
        layout: Chunking along the granule axis.
        code_sha: Git SHA of this code, recorded in commit messages and attributes.
        dim: The granule axis.
        limit: Copy only ``limit`` granules in time order (benchmarks).
        offset: Rank of the first granule copied in time order (benchmarks).
        batch: Granules read per round; rounded to a multiple of ``layout.step``.
        commit_every: Rounds per commit.
        workers: Source chunks read in parallel.
        source_snapshot: Snapshot to copy; recorded so the copy is reproducible.

    Returns:
        The snapshot id of the final commit.
    """
    snapshot = source_snapshot or src_repo.lookup_branch("main")
    src = zarr.open_group(src_repo.readonly_session(snapshot_id=snapshot).store, mode="r")
    order = granule_order(src, dim)
    total = len(order) - offset if limit is None else min(limit, len(order) - offset)
    order = order[offset : offset + total]
    total = len(order)
    batch = max(layout.step, batch // layout.step * layout.step)

    session = dst_repo.writable_session("main")
    dst = zarr.open_group(session.store, mode="a")
    done = int(dict(dst.attrs).get(PROGRESS_ATTR, {}).get("rows_written", 0))
    names = [n for n, a in src.arrays() if a.ndim and a.shape[0] == src[dim].shape[0]]
    others = [n for n, _ in src.arrays() if n not in names]
    if others:
        raise ValueError(f"arrays without the {dim} axis are not handled: {others}")
    if done == 0 and not any(n in dst for n in names):
        for name in names:
            _create_like(dst, name, src[name], layout, total)
        dst.attrs.update(
            {
                **{k: v for k, v in dict(src.attrs).items()},
                PROGRESS_ATTR: {
                    "source_snapshot": snapshot,
                    "granules_per_chunk": layout.granules_per_chunk,
                    "shard_granules": layout.shard_granules,
                    "code_sha": code_sha,
                    "rows_written": 0,
                    "rows_total": int(total),
                },
            }
        )
        session.commit(f"rechunk: layout of {total} granules from {snapshot}, code {code_sha}")
        session = dst_repo.writable_session("main")
        dst = zarr.open_group(session.store, mode="a")
    else:
        recorded = dict(dst.attrs)[PROGRESS_ATTR]
        if recorded["source_snapshot"] != snapshot:
            raise ValueError(f"destination was started from {recorded['source_snapshot']}")

    rounds = 0
    last = ""
    started = time.time()
    for low in range(done, total, batch):
        positions = order[low : low + batch]
        for name in names:
            rows = _read_rows(src[name], positions, workers)
            dst[name][low : low + len(positions)] = rows
        rounds += 1
        written = low + len(positions)
        if rounds % commit_every == 0 or written == total:
            attrs = dict(dst.attrs)
            attrs[PROGRESS_ATTR] = {**attrs[PROGRESS_ATTR], "rows_written": int(written)}
            dst.attrs.update(attrs)
            last = session.commit(f"rechunk: granules {written}/{total}, code {code_sha}")
            session = dst_repo.writable_session("main")
            dst = zarr.open_group(session.store, mode="a")
            logger.info(f"{written}/{total} granules, {time.time() - started:.0f} s")
    if not last:
        last = dst_repo.lookup_branch("main")
    has_index = gi.GROUP in zarr.open_group(dst_repo.readonly_session("main").store, mode="r")
    index_snapshot = gi.write_index(
        dst_repo,
        code_sha=code_sha,
        dim=dim,
        overwrite=has_index,
        revision_note="rebuilt after rechunk" if has_index else None,
    )
    return index_snapshot or last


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
    parser.add_argument("--granules-per-chunk", type=int, default=1)
    parser.add_argument("--shard-granules", type=int)
    parser.add_argument("--dim", default="time")
    parser.add_argument("--limit", type=int, help="copy only N granules")
    parser.add_argument("--offset", type=int, default=0, help="time rank of the first granule")
    parser.add_argument("--batch", type=int, default=480)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--source-snapshot")
    parser.add_argument("--source-local", help="read the source from this local directory")
    parser.add_argument("--destination-local", help="write to this local directory instead")
    args = parser.parse_args(argv)
    config = get_config()
    if args.source_local:
        src_repo = icechunk.Repository.open(icechunk.local_filesystem_storage(args.source_local))
    else:
        src_repo = config.icechunk_repo(args.source)
    if args.destination_local:
        storage = icechunk.local_filesystem_storage(args.destination_local)
        if not icechunk.Repository.exists(storage):
            icechunk.Repository.create(storage)
        dst_repo = icechunk.Repository.open(storage)
    else:
        dst_repo = config.icechunk_repo(args.destination)
    snapshot = rechunk(
        src_repo,
        dst_repo,
        Layout(args.granules_per_chunk, args.shard_granules),
        code_sha=args.code_sha,
        dim=args.dim,
        limit=args.limit,
        offset=args.offset,
        batch=args.batch,
        workers=args.workers,
        source_snapshot=args.source_snapshot,
    )
    print(snapshot)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
