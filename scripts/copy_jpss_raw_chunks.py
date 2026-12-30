r"""Copy JPSS granules from an old per-product store into its group as stored chunk bytes.

:mod:`copy_jpss_history` decodes every old row and re-encodes it through the provider's
writer. For VIIRS M-band that is ~340 MB decoded and 55 blosc re-compressions per granule,
tens of terabytes for a few weeks of three spacecraft. Where the old and new arrays are
stored identically, re-encoding changes nothing, so this copies the compressed chunk
objects as they are instead.

**When an array is copied as bytes.** Each granule must be its own chunk in both stores
(chunk length 1 along the granule axis, the whole extent along every other axis), with
the same dtype, fill value, chunk key encoding, codec chain and attributes. The codec
chains may differ only in the compression level, which the decompressor does not need:
the old rolling stores were written at zstd level 9, the group at 7. Anything else on the
granule axis is small and goes through zarr by value:

- ``granule``, ``time``, ``start_time``, ``end_time`` and ``platform_name`` are rebuilt
  exactly as :mod:`copy_jpss_history` builds them (ids, midpoint time, canonical names),
  and the times are encoded with the group's stored units;
- any other array (``orbit_number``, per-scan times) is read from the old store and
  written as the same raw values, which needs the same dtype, fill and attributes.

Any array that fits neither stops the run before anything is written. So does an old row
whose sensing start or end is missing, which this script does not rebuild.

**One commit per slice.** The old ``time`` axis is walked forward in slices of
``--slice-hours``. Each slice takes the rows of every old store that are not in the group
yet, sorts them by id, grows every granule-axis array of the group by that many rows,
writes them, and commits with a :class:`icechunk.ConflictDetector` rebase, so lanes
writing other groups of the store do not conflict. Nothing else may write this group.
Re-running skips every id already present, so a killed run loses at most its open slice.
That slice's chunk objects stay in the repository unreferenced, and this script never
runs expiry or garbage collection.

Slices default to three days. A commit rewrites the manifest of every array it touches,
which on the VIIRS group (~20M chunk references) is ~20+ minutes of single-core zstd on a
busy host, while the chunk copy of six hours of three spacecraft (~65 GB) takes ~6
minutes; so the run's time is set by the number of commits, not the bytes.

Like :mod:`copy_jpss_history`, this appends older rows after the lane's. The group's
``granule`` axis is left unsorted and is not sorted here.

The old stores are opened read only.

Usage::

    python scripts/copy_jpss_raw_chunks.py --product viirs_mband --dry-run
    python scripts/copy_jpss_raw_chunks.py --product viirs_mband --start 2026-07-19 \\
        --end 2026-08-12 --concurrency 64
"""

from __future__ import annotations

import argparse
import asyncio
import pathlib
import sys
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger
from zarr.core.buffer import default_buffer_prototype
from zarr.core.sync import sync

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

from copy_jpss_history import PRODUCTS, MigrationError, OldStore  # noqa: E402

from planetary_datasets.common import naming  # noqa: E402
from planetary_datasets.config import get_config  # noqa: E402
from planetary_datasets.providers.polar._jpss import PLATFORM_NAMES  # noqa: E402

#: Granule-axis arrays rebuilt from the old rows rather than copied.
REBUILT = ("granule", "time", "start_time", "end_time", "platform_name")

#: Rebuilt times, and the units the group must store them in.
TIME_ARRAYS = ("time", "start_time", "end_time")
TIME_UNITS = "microseconds since 1970-01-01"

#: Codec settings the decompressor does not read.
LEVEL_KEYS = ("clevel", "level")


def _without_levels(codecs: Any) -> Any:
    """``codecs`` (a metadata codec list) with compression levels removed."""
    out = []
    for codec in codecs or ():
        codec = dict(codec)
        config = {k: v for k, v in (codec.get("configuration") or {}).items()}
        for key in LEVEL_KEYS:
            config.pop(key, None)
        codec["configuration"] = config
        out.append(codec)
    return out


def _attrs(array: zarr.Array) -> dict:
    out = dict(array.attrs)
    out.pop(naming.SOURCE_NAME_ATTR, None)
    return out


def _fill(array: zarr.Array) -> Any:
    return array.metadata.to_dict().get("fill_value")


@dataclass
class Plan:
    """How every granule-axis array of the group is filled from one old store."""

    raw: Dict[str, str] = field(default_factory=dict)
    values: Dict[str, str] = field(default_factory=dict)


def plan_arrays(group: zarr.Group, old: zarr.Group, prefix: str) -> Plan:
    """Decide, per group array on the granule axis, how it is copied from ``old``.

    Raises:
        MigrationError: An array cannot be copied either way, or the old store lacks it.
    """
    plan = Plan()
    old_arrays = dict(old.arrays())
    by_source = {
        a.attrs.get(naming.SOURCE_NAME_ATTR): n
        for n, a in old_arrays.items()
        if a.attrs.get(naming.SOURCE_NAME_ATTR)
    }
    for name, new in group.arrays():
        dims = new.metadata.dimension_names or ()
        if not dims or dims[0] != "granule":
            continue
        if name in REBUILT:
            if name in TIME_ARRAYS:
                units = new.attrs.get("units")
                if units != TIME_UNITS or new.dtype != np.dtype("int64"):
                    raise MigrationError(f"group {name} is {new.dtype} in {units!r}")
            continue
        source = new.attrs.get(naming.SOURCE_NAME_ATTR)
        old_name = name if name in old_arrays else by_source.get(name) or source
        if old_name not in old_arrays:
            raise MigrationError(f"{prefix} has no array for {name}")
        src = old_arrays[old_name]
        differ = {
            what: (b, a)
            for what, a, b in (
                ("dtype", src.dtype, new.dtype),
                ("fill_value", _fill(src), _fill(new)),
                ("attrs", _attrs(src), _attrs(new)),
            )
            if a != b
        }
        if differ:
            raise MigrationError(f"{prefix}:{old_name} differs from {name} (group, old): {differ}")
        if src.shape[1:] != new.shape[1:]:
            raise MigrationError(f"{prefix}:{old_name} is {src.shape}, {name} {new.shape}")
        new_md, old_md = new.metadata.to_dict(), src.metadata.to_dict()
        whole = tuple(new.chunks[1:]) == tuple(new.shape[1:])
        same_layout = (
            new.chunks == src.chunks
            and new.chunks[0] == 1
            and whole
            and new_md.get("chunk_key_encoding") == old_md.get("chunk_key_encoding")
            and _without_levels(new_md.get("codecs")) == _without_levels(old_md.get("codecs"))
        )
        if same_layout:
            plan.raw[name] = old_name
        elif new.size // max(new.shape[0], 1) <= 4096:
            # Small per-granule metadata: cheap to copy by value whatever its chunking.
            plan.values[name] = old_name
        else:
            raise MigrationError(
                f"{name} is chunked {new.chunks} ({new_md.get('codecs')}) in the group and "
                f"{src.chunks} ({old_md.get('codecs')}) in {prefix}; use copy_jpss_history.py"
            )
    return plan


def chunk_key(array_path: str, row: int, ndim: int) -> str:
    """Key of the chunk holding granule ``row`` of a one-granule-per-chunk array."""
    return "/".join([array_path, "c", str(row), *(["0"] * (ndim - 1))])


@dataclass
class Source:
    """One old store with its zarr view and copy plan."""

    old: OldStore
    zgroup: zarr.Group
    store: Any
    plan: Plan


@dataclass
class Totals:
    """Counts over a run."""

    rows: int = 0
    present: int = 0
    copied: int = 0
    chunks: int = 0
    empty_chunks: int = 0
    bytes: int = 0
    slices: int = 0


class RawCopier:
    """Copies one product's missing granules into its group, chunk bytes where possible."""

    def __init__(
        self,
        product: str,
        start: pd.Timestamp,
        end: pd.Timestamp,
        slice_hours: float = 72.0,
        concurrency: int = 64,
    ):
        """Open the group and every old store, and plan each array's copy.

        Raises:
            MigrationError: No old store exists, or an array cannot be copied.
        """
        self.spec = PRODUCTS[product]
        self.product = product
        self.provider = self.spec.provider()
        self.group_path = self.provider.group
        self.repo = self.provider.get_icechunk_repo()
        self.start, self.end = pd.Timestamp(start), pd.Timestamp(end)
        self.slice = pd.Timedelta(slice_hours, "h")
        self.concurrency = concurrency
        config = get_config()
        group = zarr.open_group(
            self.repo.readonly_session("main").store, path=self.group_path, mode="r"
        )
        self.sources: List[Source] = []
        for prefix, satellite in self.spec.sources:
            try:
                old = OldStore(prefix, satellite)
            except FileNotFoundError as exc:
                logger.warning(f"{product}: skipping {prefix}: {exc}")
                continue
            store = icechunk.Repository.open(config.icechunk_storage(prefix))
            ostore = store.readonly_session("main").store
            zgroup = zarr.open_group(ostore, mode="r")
            plan = plan_arrays(group, zgroup, prefix)
            self.sources.append(Source(old, zgroup, ostore, plan))
            logger.info(
                f"{prefix}: {len(plan.raw)} array(s) as chunk bytes, "
                f"{len(plan.values)} by value ({sorted(plan.values)})"
            )
        if not self.sources:
            raise MigrationError(f"{product}: none of the old stores exist")
        ds = xr.open_zarr(
            self.repo.readonly_session("main").store,
            group=self.group_path,
            consolidated=False,
            decode_timedelta=True,
        )
        self.existing = {str(v) for v in ds["granule"].values}

    def slices(self):
        """``[start, end)`` of every slice, oldest first."""
        cursor = self.start
        while cursor < self.end:
            yield cursor, min(cursor + self.slice, self.end)
            cursor += self.slice

    def plan_slice(
        self, start: pd.Timestamp, end: pd.Timestamp, totals: Totals
    ) -> List[Tuple[Source, pd.DataFrame]]:
        """Rows of every old store in the slice that are not in the group yet."""
        planned = []
        seen: set = set()
        for source in self.sources:
            rows = source.old.rows(start, end)
            if rows.size == 0:
                continue
            info = source.old.granule_info(rows, self.spec.nominal_seconds)
            totals.rows += len(info)
            present = info["granule"].isin(self.existing) | info["granule"].isin(seen)
            totals.present += int(present.sum())
            info = info[~present & ~info["granule"].duplicated()]
            if info.empty:
                continue
            if info[["start_time", "end_time"]].isna().any().any():
                raise MigrationError(
                    f"{source.old.prefix}: rows in {start} - {end} lack a sensing start or "
                    "end; copy them with copy_jpss_history.py"
                )
            seen.update(info["granule"])
            planned.append((source, info))
        return planned

    def write_slice(self, planned: List[Tuple[Source, pd.DataFrame]], totals: Totals) -> int:
        """Append the planned rows, sorted by id, in one commit. Returns the rows written."""
        rows = pd.concat(
            [info.assign(source=i) for i, (_, info) in enumerate(planned)], ignore_index=True
        ).sort_values("granule", ignore_index=True)
        count = len(rows)
        session = self.repo.writable_session("main")
        group = zarr.open_group(session.store, path=self.group_path, mode="r+")
        arrays = {
            name: a
            for name, a in group.arrays()
            if (a.metadata.dimension_names or ())[:1] == ("granule",)
        }
        base = arrays["granule"].shape[0]
        lengths = {a.shape[0] for a in arrays.values()}
        if lengths != {base}:
            raise MigrationError(f"granule-axis arrays have ragged lengths {sorted(lengths)}")
        for a in arrays.values():
            a.resize((base + count, *a.shape[1:]))
        new = slice(base, base + count)

        arrays["granule"][new] = np.array(rows["granule"].tolist(), dtype=object)
        arrays["platform_name"][new] = np.array(
            [PLATFORM_NAMES[s] for s in rows["satellite"]], dtype=object
        )
        for name in TIME_ARRAYS:
            values = rows[name].to_numpy().astype("datetime64[us]").astype("int64")
            arrays[name][new] = values

        # Per-granule metadata by value, then the big arrays as chunk bytes.
        jobs: List[Tuple[Any, str, str]] = []
        for index, (source, info) in enumerate(planned):
            positions = np.flatnonzero(rows["source"].to_numpy() == index)
            old_rows = rows["row"].to_numpy()[positions]
            for name, old_name in source.plan.values.items():
                arrays[name].set_orthogonal_selection(
                    (base + positions,),
                    source.zgroup[old_name].get_orthogonal_selection((old_rows,)),
                )
            for name, old_name in source.plan.raw.items():
                ndim = arrays[name].ndim
                for pos, row in zip(positions, old_rows):
                    jobs.append(
                        (
                            source.store,
                            chunk_key(old_name, int(row), ndim),
                            chunk_key(f"{self.group_path}/{name}", int(base + pos), ndim),
                        )
                    )
        sync(self._copy_chunks(jobs, session.store, totals))
        session.commit(
            f"copy_jpss_raw_chunks: {count} granule(s) {rows['granule'].iloc[0]} - "
            f"{rows['granule'].iloc[-1]} from the old per-product stores",
            rebase_with=icechunk.ConflictDetector(),
        )
        self.existing.update(rows["granule"])
        return count

    async def _copy_chunks(self, jobs: List[Tuple[Any, str, str]], target, totals: Totals):
        semaphore = asyncio.Semaphore(self.concurrency)
        prototype = default_buffer_prototype()

        async def one(src, src_key: str, dst_key: str) -> None:
            async with semaphore:
                buffer = await src.get(src_key, prototype=prototype)
                if buffer is None:
                    # All fill in the old store; the grown array reads fill there too.
                    totals.empty_chunks += 1
                    if await target.exists(dst_key):
                        await target.delete(dst_key)
                    return
                totals.bytes += len(buffer)
                await target.set(dst_key, buffer)
                totals.chunks += 1

        # In batches, so a long slice does not hold hundreds of thousands of coroutines.
        batch = self.concurrency * 64
        for begin in range(0, len(jobs), batch):
            await asyncio.gather(*(one(*job) for job in jobs[begin : begin + batch]))

    def run(self, dry_run: bool = False, deadline: Optional[float] = None) -> Totals:
        """Copy (or count) every slice; stop between commits after ``deadline``."""
        totals = Totals()
        began = time.monotonic()
        for start, end in self.slices():
            if deadline is not None and time.monotonic() > deadline:
                logger.info(f"{self.product}: time budget reached before {start}; stopping")
                break
            planned = self.plan_slice(start, end, totals)
            count = sum(len(info) for _, info in planned)
            if not count:
                continue
            if dry_run:
                totals.copied += count
                continue
            started = time.monotonic()
            totals.copied += self.write_slice(planned, totals)
            totals.slices += 1
            took = time.monotonic() - started
            logger.info(
                f"{self.product}: {start} - {end}: {count} granule(s) in {took:.0f} s; "
                f"{totals.copied} copied, {totals.present} already there, "
                f"{totals.bytes / 1e9:.1f} GB of chunks"
            )
        verb = "would copy" if dry_run else "copied"
        logger.info(
            f"{self.product}: {verb} {totals.copied} of {totals.rows} granule(s) "
            f"({totals.present} already in the group; {totals.chunks} chunks, "
            f"{totals.empty_chunks} empty, {totals.bytes / 1e9:.1f} GB) in "
            f"{time.monotonic() - began:.0f} s"
        )
        return totals


def main(argv: Optional[List[str]] = None) -> int:
    """Command-line entry point. Returns the exit code."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--product", required=True, choices=sorted(PRODUCTS))
    parser.add_argument("--start", required=True, help="first old time copied")
    parser.add_argument("--end", required=True, help="end, exclusive")
    parser.add_argument("--slice-hours", type=float, default=72.0, help="hours per commit")
    parser.add_argument("--concurrency", type=int, default=64, help="chunk copies in flight")
    parser.add_argument("--max-hours", type=float, help="stop between commits after this")
    parser.add_argument("--dry-run", action="store_true", help="count the work; write nothing")
    args = parser.parse_args(argv)
    deadline = None if args.max_hours is None else time.monotonic() + args.max_hours * 3600
    copier = RawCopier(
        args.product,
        pd.Timestamp(args.start),
        pd.Timestamp(args.end),
        slice_hours=args.slice_hours,
        concurrency=args.concurrency,
    )
    copier.run(dry_run=args.dry_run, deadline=deadline)
    return 0


if __name__ == "__main__":
    sys.exit(main())
