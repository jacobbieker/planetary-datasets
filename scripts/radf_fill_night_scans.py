"""Append the night-time C01/C06 scans the RadF stores skipped, then sort each store.

Until PR #352 the RadF listing dropped every file smaller than 25% of its channel-day's
median as metadata-only. A mostly dark disk compresses far below that on the visible
channels (10% of the median on C01, 18% on C06), so every GOES RadF store is missing
about a fifth of its C01 and C06 scans, and a few of the others'. The listing now cuts
at 5%; this script puts back what the old cutoff dropped.

**What is filled.** For each store, the archive files of its channel that are at least
5% and below 25% of their channel-day's median size, whose scan start lies inside the
store's time range, and whose scan interval ``[start, end]`` holds no stored time
(stored times are mid-scan). The archive product follows the satellite's reprocessed
date range, as the ingest's did; a store whose commits name another product is refused.

**How it is written.** Each file is opened on its own and checked against the store
before it is used: every array along the time axis must be present with the store's
dimensions, and every virtual array must match the store's dtype, chunk shape, codecs,
fill value and packing (``scale_factor``/``add_offset``), because the virtual references
are decoded with the store's metadata. Files that fail are skipped and logged. Stores
renamed in place are handled through each array's ``source_name`` attribute, which also
gives the dimension renames. Variables without the time axis are not rewritten, and the
array and group attributes are restored before each commit, so only the time axis grows.

**Then each store is sorted.** The appended scans land after the existing ones, so once a
store's fill is done its time axis is sorted with
:func:`~planetary_datasets.common.store.sort_append_axis`, and the store is checked:
the time axis strictly increasing, one step more per scan appended, every time-axis array
the same length, the attributes unchanged, and one filled scan's radiances equal to the
archive file's. If a check fails the store's ``main`` is reset to the snapshot before the
fill.

**One writer per store.** The frozen era stores have none. A live store's lane must be
stopped first; ``--include-live`` is required to touch them.

Re-running is safe: the candidates are recomputed against the store each time. Archive
listings are cached under :data:`CACHE_DIR`.

Usage::

    python scripts/radf_fill_night_scans.py --satellite goes18 --channels 1 --dry-run
    python scripts/radf_fill_night_scans.py --satellite goes16 --channels 1,6
    python scripts/radf_fill_night_scans.py --satellite goes19 --channels 1 \
        --include-live --stores goes19_radf_C01.icechunk
"""

from __future__ import annotations

import argparse
import contextlib
import datetime
import json
import pathlib
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Tuple

import icechunk
import numpy as np
import obstore as obs
import pandas as pd
import virtualizarr as vz
import xarray as xr
import zarr
from loguru import logger
from obspec_utils.registry import ObjectStoreRegistry
from virtualizarr.manifests import ManifestArray

from planetary_datasets.common.store import sort_append_axis
from planetary_datasets.config import get_config
from planetary_datasets.providers.virtualized import goes_radf_common as common

#: The cutoff the listing used before PR #352, as a fraction of the channel-day median.
OLD_CUTOFF = 0.25

#: Per-day archive listings, and one jsonl ledger per filled store.
CACHE_DIR = pathlib.Path.home() / "radf_fill_cache"
LOG_DIR = pathlib.Path.home() / "radf_fill_logs"

#: The cutoff it uses now; anything below is still treated as metadata-only.
NEW_CUTOFF = common._METADATA_ONLY_SIZE_FRACTION

#: Store attributes that describe how a virtual array's bytes are decoded.
PACKING_ATTRS = ("scale_factor", "add_offset")


@dataclass(frozen=True)
class Candidate:
    """One archive file the old cutoff dropped."""

    url: str
    start: np.datetime64
    end: np.datetime64


@dataclass
class StoreSpec:
    """What a file has to look like to be appended to one store."""

    tdim: str
    #: Source (archive) variable name -> store array name, for the time-axis arrays.
    variables: Dict[str, str]
    #: Source dimension name -> store dimension name.
    dims: Dict[str, str]
    #: Store array name -> (dimension names, dtype, chunk shape, codecs, fill, packing).
    arrays: Dict[str, Tuple[Tuple[str, ...], np.dtype, Tuple[int, ...], list, Any, dict]]
    attrs: Dict[str, dict] = field(default_factory=dict)
    group_attrs: dict = field(default_factory=dict)


def _token_time(fname: str, marker: str) -> np.datetime64:
    """Parse the ``_s``/``_e`` YYYYDDDHHMMSST token of a GOES file name."""
    token = fname.split(marker)[1].split("_")[0]
    day = datetime.datetime.strptime(token[:7], "%Y%j")
    return np.datetime64(
        day
        + datetime.timedelta(
            hours=int(token[7:9]),
            minutes=int(token[9:11]),
            seconds=int(token[11:13]),
            milliseconds=100 * int(token[13]),
        ),
        "ns",
    )


def night_candidates(objects: Iterable[Tuple[str, int]], bucket: str) -> Dict[int, List[Candidate]]:
    """The files of one archive day, per channel, that only the old cutoff dropped.

    Args:
        objects: ``(key, size)`` for every object listed under the day's prefix.
        bucket: Bucket URL the keys are relative to.

    Returns:
        Channel -> candidates, in scan-start order, one per scan-start token.
    """
    by_channel: Dict[int, Dict[str, Tuple[str, int]]] = {}
    for key, size in objects:
        fname = key.rsplit("/", 1)[-1]
        if not fname.endswith(".nc") or "RadF-M" not in fname:
            continue
        if common._is_aborted_scan(key):
            continue
        channel = common._channel_from_filename(key)
        by_channel.setdefault(channel, {}).setdefault(common._scan_start_token(key), (key, size))
    out: Dict[int, List[Candidate]] = {}
    for channel, files in by_channel.items():
        # The listing judged each file against the median of its whole day.
        sizes = sorted(size for _, size in files.values())
        if len(sizes) < 3:
            continue
        median = sizes[len(sizes) // 2]
        low, high = int(median * NEW_CUTOFF), int(median * OLD_CUTOFF)
        picked = [
            Candidate(
                url=f"{bucket}/{key}",
                start=_token_time(key.rsplit("/", 1)[-1], "_s"),
                end=_token_time(key.rsplit("/", 1)[-1], "_e"),
            )
            for _, (key, size) in sorted(files.items())
            if low <= size < high
        ]
        if picked:
            out[channel] = picked
    return out


def missing_from(candidates: List[Candidate], stored: np.ndarray) -> List[Candidate]:
    """The candidates inside the store's time range with no stored time in their scan.

    Args:
        candidates: Candidates for the store's channel.
        stored: The store's times (mid-scan), datetime64[ns], any order.

    Returns:
        The candidates to append, in scan-start order.
    """
    if not len(stored):
        return []
    times = np.sort(stored.astype("datetime64[ns]"))
    first, last = times[0], times[-1]
    out = []
    for c in candidates:
        if c.start <= first or c.start >= last:
            continue
        lo = np.searchsorted(times, c.start, side="left")
        hi = np.searchsorted(times, c.end, side="right")
        if hi == lo:
            out.append(c)
    return sorted(out, key=lambda c: c.start)


class ArchiveListing:
    """Per-day candidates for one satellite, cached on disk."""

    def __init__(self, satellite: str, cache_dir: pathlib.Path, workers: int = 16):
        """List ``satellite``'s archive with ``workers`` threads, caching under ``cache_dir``."""
        self.archive = common.SATELLITES[satellite]
        self.bucket = self.archive.bucket
        self.store = common.make_store(self.bucket)
        self.cache = cache_dir / satellite
        self.workers = workers

    def product_for(self, day: datetime.date) -> str:
        """The archive product the ingest read for ``day``."""
        a = self.archive
        if (
            a.product_reproc
            and a.reproc_start_date is not None
            and a.reproc_end_date is not None
            and a.reproc_start_date <= day <= a.reproc_end_date
        ):
            return a.product_reproc
        return a.product

    def _day(self, day: datetime.date) -> Dict[int, List[Candidate]]:
        product = self.product_for(day)
        path = self.cache / product.strip("/") / f"{day:%Y%j}.json"
        if path.exists():
            raw = json.loads(path.read_text())
        else:
            prefix = f"{product}{day:%Y}/{day:%j}/"
            objects = [
                (o["path"], o["size"]) for page in obs.list(self.store, prefix=prefix) for o in page
            ]
            found = night_candidates(objects, self.bucket)
            raw = {
                str(ch): [[c.url, str(c.start), str(c.end)] for c in cands]
                for ch, cands in found.items()
            }
            # Only a day the archive has finished publishing is worth keeping.
            if day < datetime.date.today() - datetime.timedelta(days=2):
                path.parent.mkdir(parents=True, exist_ok=True)
                tmp = path.with_suffix(".tmp")
                tmp.write_text(json.dumps(raw))
                tmp.replace(path)
        return {
            int(ch): [
                Candidate(u, np.datetime64(s, "ns"), np.datetime64(e, "ns")) for u, s, e in cands
            ]
            for ch, cands in raw.items()
        }

    def candidates(
        self, channel: int, first: datetime.date, last: datetime.date
    ) -> List[Candidate]:
        """Every candidate of ``channel`` from ``first`` to ``last``, inclusive."""
        days = [first + datetime.timedelta(days=i) for i in range((last - first).days + 1)]
        with ThreadPoolExecutor(self.workers) as pool:
            per_day = list(pool.map(self._day, days))
        return [c for found in per_day for c in found.get(channel, [])]


def _codecs(codecs) -> list:
    return [c.to_dict() for c in codecs]


def store_spec(group: zarr.Group) -> StoreSpec:
    """Read what an appended file has to match from the store's root group."""
    arrays = dict(group.arrays())
    tdim = "time" if "time" in arrays else "t"
    variables: Dict[str, str] = {}
    dims: Dict[str, str] = {}
    spec: Dict[str, Any] = {}
    for name, array in arrays.items():
        dim_names = tuple(array.metadata.dimension_names or ())
        source = array.attrs.get("source_name", name)
        if dim_names == (name,) and source != name:
            dims[source] = name
        if not dim_names or dim_names[0] != tdim:
            continue
        variables[source] = name
        spec[name] = (
            dim_names,
            array.dtype,
            tuple(array.chunks),
            _codecs(array.metadata.codecs),
            array.metadata.fill_value,
            {k: array.attrs[k] for k in PACKING_ATTRS if k in array.attrs},
        )
    return StoreSpec(
        tdim=tdim,
        variables=variables,
        dims=dims,
        arrays=spec,
        attrs={name: dict(a.attrs) for name, a in arrays.items()},
        group_attrs=dict(group.attrs),
    )


def mismatch(ds: xr.Dataset, spec: StoreSpec) -> Optional[str]:
    """Why one preprocessed file cannot be appended to the store, or None."""
    for source, name in spec.variables.items():
        if source not in ds.variables:
            return f"no {source}"
        var = ds[source]
        dim_names, dtype, chunks, codecs, fill, packing = spec.arrays[name]
        renamed = tuple(spec.dims.get(d, d) for d in var.dims)
        if source == "t":
            renamed = (spec.tdim,)
        if renamed != dim_names:
            return f"{source} has dims {var.dims}, the store {dim_names}"
        if not isinstance(var.data, ManifestArray):
            continue
        meta = var.data.metadata
        if np.dtype(meta.data_type.to_native_dtype()) != dtype:
            return f"{source} is {meta.data_type}, the store {dtype}"
        chunk_shape = tuple(meta.chunk_grid.chunk_shape)
        if chunk_shape != chunks:
            return f"{source} chunks {chunk_shape}, the store {chunks}"
        if _codecs(meta.codecs) != codecs:
            return f"{source} codecs differ from the store's"
        if meta.fill_value != fill:
            return f"{source} fill {meta.fill_value}, the store {fill}"
        for key in PACKING_ATTRS:
            ours = var.attrs.get(key, var.encoding.get(key))
            theirs = packing.get(key)
            if (ours is None) != (theirs is None) or (
                ours is not None and not np.isclose(float(ours), float(theirs), rtol=1e-6)
            ):
                return f"{source} {key} {ours}, the store {theirs}"
    return None


def log_path(log_dir: pathlib.Path, prefix: str) -> pathlib.Path:
    """The ledger of the store at ``prefix``, refusing a name that would leave ``log_dir``."""
    store = prefix.rsplit("/", 1)[-1]
    if not re.fullmatch(r"goes\d{2}_radf_C\d{2}[\w.-]*\.icechunk", store):
        raise ValueError(f"not a RadF store name: {prefix!r}")
    return log_dir / f"{store}.jsonl"


def to_store_names(ds: xr.Dataset, spec: StoreSpec) -> xr.Dataset:
    """Keep the store's time-axis variables, under the store's names."""
    keep = [v for v in spec.variables if v in ds.variables]
    ds = ds.drop_vars([v for v in ds.variables if v not in keep])
    names = {s: n for s, n in spec.variables.items() if s != n and s in ds.variables}
    ds = ds.rename(names)
    dims = {d: spec.dims[d] for d in ds.dims if d in spec.dims and spec.dims[d] != d}
    if "t" in ds.dims and spec.tdim != "t":
        dims["t"] = spec.tdim
    return ds.rename_dims(dims) if dims else ds


class StoreFill:
    """Fill and sort one store."""

    def __init__(
        self,
        prefix: str,
        channel: int,
        listing: ArchiveListing,
        log_dir: pathlib.Path,
        *,
        batch_size: int = 144,
        workers: int = 16,
        dry_run: bool = False,
    ):
        """Open the store at ``prefix``, the RadF store of ``channel``."""
        self.prefix = prefix
        self.channel = channel
        self.listing = listing
        self.batch_size = batch_size
        self.workers = workers
        self.dry_run = dry_run
        self.log_path = log_path(log_dir, prefix)
        log_dir.mkdir(parents=True, exist_ok=True)
        buckets = common.virtual_chunk_buckets()
        self.repo = icechunk.Repository.open(
            get_config().icechunk_storage(prefix),
            authorize_virtual_chunk_access=icechunk.containers_credentials(
                {f"s3://{b}/": icechunk.s3_anonymous_credentials() for b in buckets}
            ),
        )
        self.registry = ObjectStoreRegistry({listing.bucket: listing.store})
        self.parser = vz.parsers.HDFParser()
        self.preprocess = common.make_preprocess_no_codec_check(listing.archive.epoch_threshold)
        self.loadable = list(listing.archive.loadable_variables)

    def _log(self, **event) -> None:
        event["at"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
        with self.log_path.open("a") as f:
            f.write(json.dumps(event, default=str) + "\n")

    def _times(self, session) -> np.ndarray:
        group = zarr.open_group(session.store, mode="r", zarr_format=3)
        tdim = "time" if "time" in dict(group.arrays()) else "t"
        ds = xr.open_zarr(session.store, consolidated=False, decode_timedelta=True)
        return ds[tdim].values.astype("datetime64[ns]")

    def _products(self) -> set:
        found = set()
        for snap in self.repo.ancestry(branch="main"):
            words = snap.message.split()
            if snap.message.startswith("Ingested") and len(words) > 2:
                found.add(words[2])
        return found

    def _open(self, c: Candidate, spec: StoreSpec) -> Tuple[Candidate, Any]:
        try:
            ds = vz.open_virtual_dataset(
                c.url,
                registry=self.registry,
                parser=self.parser,
                loadable_variables=self.loadable,
            )
            ds = self.preprocess(ds)
        except Exception as e:  # noqa: BLE001 - an unreadable file is skipped, not fatal
            return c, f"unreadable: {type(e).__name__}: {e}"[:300]
        reason = mismatch(ds, spec)
        return (c, reason) if reason else (c, ds)

    def _write(self, batch: List[xr.Dataset], spec: StoreSpec, note: str) -> None:
        vds = xr.concat(batch, dim="t", **common._CONCAT_KWARGS)
        vds = to_store_names(vds, spec)
        session = self.repo.writable_session("main")
        vds.vz.to_icechunk(session.store, append_dim=spec.tdim)
        group = zarr.open_group(session.store, mode="r+", zarr_format=3)
        for name, array in group.arrays():
            if name in spec.attrs and dict(array.attrs) != spec.attrs[name]:
                array.attrs.put(spec.attrs[name])
        if dict(group.attrs) != spec.group_attrs:
            group.attrs.put(spec.group_attrs)
        session.commit(note)

    def _check(self, spec: StoreSpec, before: np.ndarray, appended: int) -> Optional[str]:
        session = self.repo.readonly_session(branch="main")
        times = self._times(session)
        if len(times) != len(before) + appended:
            return f"{len(times)} steps, expected {len(before)} + {appended}"
        index = pd.Index(times)
        if not (index.is_monotonic_increasing and index.is_unique):
            return "time axis is not strictly increasing"
        group = zarr.open_group(session.store, mode="r", zarr_format=3)
        for name, array in group.arrays():
            if name in spec.arrays and array.shape[0] != len(times):
                return f"{name} has {array.shape[0]} steps, the time axis {len(times)}"
            if name in spec.attrs and dict(array.attrs) != spec.attrs[name]:
                return f"{name} attributes changed"
        if dict(group.attrs) != spec.group_attrs:
            return "group attributes changed"
        return None

    @staticmethod
    def _row(group: zarr.Group, spec: StoreSpec, i: int) -> Dict[str, np.ndarray]:
        """Step ``i`` of every time-axis array; a central window of the imagery."""
        out = {}
        for name, (dims, *_rest) in spec.arrays.items():
            array = group[name]
            if len(dims) == 3:
                n = array.shape[1]
                out[name] = array[i, n // 2 : n // 2 + 512, n // 2 : n // 2 + 512]
            else:
                out[name] = array[i]
        return out

    def _check_moved(
        self, spec: StoreSpec, before: np.ndarray, rows: Dict[int, Dict[str, np.ndarray]]
    ) -> Optional[str]:
        """Check that steps already in the store hold the same values after the sort."""
        session = self.repo.readonly_session(branch="main")
        times = self._times(session)
        group = zarr.open_group(session.store, mode="r", zarr_format=3)
        for i, row in rows.items():
            j = int(np.searchsorted(times, before[i]))
            if j >= len(times) or times[j] != before[i]:
                return f"step {before[i]} is gone"
            for name, value in self._row(group, spec, j).items():
                if not np.array_equal(value, row[name], equal_nan=value.dtype.kind == "f"):
                    return f"{name} at {before[i]} changed"
        return None

    def _check_values(self, spec: StoreSpec, c: Candidate) -> Optional[str]:
        """Compare one filled scan's radiances in the store with the archive file."""
        import io

        rad = spec.variables["Rad"]
        session = self.repo.readonly_session(branch="main")
        times = self._times(session)
        lo = np.searchsorted(times, c.start, side="left")
        hi = np.searchsorted(times, c.end, side="right")
        if hi - lo != 1:
            return f"{hi - lo} steps for {c.url}"
        group = zarr.open_group(session.store, mode="r", zarr_format=3)
        n = group[rad].shape[1]
        window = (slice(n // 2, n // 2 + 512), slice(n // 2, n // 2 + 512))
        ours = group[rad][(int(lo), *window)]
        key = c.url.removeprefix(self.listing.bucket).lstrip("/")
        raw = obs.get(self.listing.store, key).bytes()
        with xr.open_dataset(
            io.BytesIO(bytes(raw)), engine="h5netcdf", mask_and_scale=False
        ) as src:
            theirs = src["Rad"].values[window]
        if not np.array_equal(ours, theirs):
            return f"radiances differ from {c.url}"
        return None

    def run(self) -> dict:
        """Fill, sort and check the store. Returns a summary."""
        snapshot = self.repo.lookup_branch("main")
        session = self.repo.readonly_session(snapshot_id=snapshot)
        spec = store_spec(zarr.open_group(session.store, mode="r", zarr_format=3))
        stored = self._times(session)
        summary: Dict[str, Any] = {"store": self.prefix, "steps": len(stored)}
        if not len(stored):
            return {**summary, "skipped": "empty store"}
        group = zarr.open_group(session.store, mode="r", zarr_format=3)

        first = pd.Timestamp(stored.min()).date()
        last = pd.Timestamp(stored.max()).date()
        expected = {
            self.listing.product_for(first).strip("/"),
            self.listing.product_for(last).strip("/"),
        }
        products = self._products()
        if not products <= expected:
            return {
                **summary,
                "skipped": f"store ingested {sorted(products)}, not {sorted(expected)}",
            }

        todo = missing_from(self.listing.candidates(self.channel, first, last), stored)
        summary["candidates"] = len(todo)
        if self.dry_run:
            return summary
        if not todo:
            # Filled by an earlier run whose sort did not finish.
            if pd.Index(stored).is_monotonic_increasing:
                return summary
            logger.info(f"{self.prefix}: nothing to append, but {len(stored)} steps unsorted")
            samples = {i: self._row(group, spec, i) for i in (0, len(stored) // 2, len(stored) - 1)}
            return self._sort_and_check(summary, spec, snapshot, stored, 0, samples, None)

        logger.info(f"{self.prefix}: {len(todo)} scan(s) to append to {len(stored)}")
        # Steps the sort will move, to compare afterwards.
        samples = {i: self._row(group, spec, i) for i in (0, len(stored) // 2, len(stored) - 1)}
        self._log(event="start", snapshot=snapshot, steps=len(stored), candidates=len(todo))
        appended, skipped, written = 0, 0, []
        error = None
        try:
            for i in range(0, len(todo), self.batch_size):
                chunk = todo[i : i + self.batch_size]
                with ThreadPoolExecutor(self.workers) as pool:
                    opened = list(pool.map(lambda c: self._open(c, spec), chunk))
                good = [(c, ds) for c, ds in opened if isinstance(ds, xr.Dataset)]
                for c, reason in opened:
                    if not isinstance(reason, xr.Dataset):
                        skipped += 1
                        self._log(event="skip", url=c.url, reason=reason)
                if not good:
                    continue
                self._write(
                    [ds for _, ds in good],
                    spec,
                    f"Fill {len(good)} night-time {common._ch(self.channel)} scan(s) "
                    f"{good[0][0].start} .. {good[-1][0].start} the 25% size cutoff skipped",
                )
                appended += len(good)
                written.append(good[len(good) // 2][0])
                logger.info(f"{self.prefix}: appended {appended}/{len(todo)} (skipped {skipped})")
        except Exception as e:  # noqa: BLE001 - what was committed is still checked and sorted
            error = f"{type(e).__name__}: {e}"[:500]
            logger.exception(f"{self.prefix}: fill stopped")
            self._log(event="error", error=error)

        summary.update(appended=appended, skipped=skipped)
        if error:
            summary["error"] = error
        if not appended:
            return summary

        return self._sort_and_check(
            summary, spec, snapshot, stored, appended, samples, written[len(written) // 2]
        )

    def _sort_and_check(
        self,
        summary: Dict[str, Any],
        spec: StoreSpec,
        snapshot: str,
        stored: np.ndarray,
        appended: int,
        samples: Dict[int, Dict[str, np.ndarray]],
        written: Optional[Candidate],
    ) -> dict:
        """Sort the store, check it, and put ``main`` back to ``snapshot`` if that fails."""
        t0 = time.monotonic()
        try:
            with sort_lock():
                summary["sort_wait_seconds"] = round(time.monotonic() - t0)
                sort_append_axis(self.repo, append_dim=spec.tdim)
        except (KeyboardInterrupt, SystemExit):
            raise
        except BaseException as e:  # noqa: BLE001 - Icechunk's panics are BaseExceptions
            # A sort publishes nothing unless it completes, so what was filled is intact
            # and kept; the next run finds the store unsorted and sorts it.
            problem = f"{type(e).__name__}: {e}"[:500]
            logger.error(f"{self.prefix}: sort failed, the fill is kept unsorted: {problem}")
            self._log(event="sort_failed", problem=problem)
            return {**summary, "sort_failed": problem}
        try:
            problem = (
                self._check(spec, stored, appended)
                or self._check_moved(spec, stored, samples)
                or (self._check_values(spec, written) if written else None)
            )
        except (KeyboardInterrupt, SystemExit):
            raise
        except BaseException as e:  # noqa: BLE001 - Icechunk's panics are BaseExceptions
            problem = f"{type(e).__name__}: {e}"[:500]
        summary["sort_seconds"] = round(time.monotonic() - t0)
        if problem:
            logger.error(f"{self.prefix}: {problem}; resetting main to {snapshot}")
            self.repo.reset_branch("main", snapshot)
            self._log(event="reset", problem=problem, snapshot=snapshot)
            return {**summary, "reset": problem}
        self._log(event="done", appended=appended)
        return summary


@contextlib.contextmanager
def sort_lock():
    """One sort at a time across every fill process on the machine.

    Sorting a large store holds tens of GB; four at once ran the box out of memory.
    """
    import fcntl

    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with (LOG_DIR / "sort.lock").open("w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def store_prefixes(satellite: str, channel: int, include_live: bool) -> List[str]:
    """Every RadF store of one channel: the era stores, and the live one if asked."""
    import s3fs

    config = get_config()
    base = common.default_store_prefix(satellite).removesuffix(".icechunk")
    root, name = base.rsplit("/", 1)
    name = f"{name}_{common._ch(channel)}"
    fs = s3fs.S3FileSystem(**config.fsspec_storage_options())
    out = []
    for path in sorted(fs.ls(config.store_path(root), detail=False)):
        stem = path.rstrip("/").rsplit("/", 1)[-1]
        if not stem.endswith(".icechunk"):
            continue
        stem = stem.removesuffix(".icechunk")
        if (stem == name and include_live) or stem.startswith(name + "_"):
            out.append(f"{root}/{stem}.icechunk")
    return out


def main(argv: Optional[List[str]] = None) -> int:
    """Fill and sort every store of the given satellite and channels."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--satellite", required=True, choices=sorted(common.SATELLITES))
    parser.add_argument("--channels", default="all", help="e.g. 1,6 (default all)")
    parser.add_argument("--stores", default=None, help="only stores whose name contains this")
    parser.add_argument("--include-live", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--batch-size", type=int, default=144)
    parser.add_argument("--workers", type=int, default=16)
    args = parser.parse_args(argv)

    channels = (
        range(1, 17) if args.channels == "all" else [int(c) for c in args.channels.split(",")]
    )
    listing = ArchiveListing(args.satellite, CACHE_DIR, args.workers)
    failed = 0
    for channel in channels:
        for prefix in store_prefixes(args.satellite, channel, args.include_live):
            if args.stores and args.stores not in prefix:
                continue
            try:
                summary = StoreFill(
                    prefix,
                    channel,
                    listing,
                    LOG_DIR,
                    batch_size=args.batch_size,
                    workers=args.workers,
                    dry_run=args.dry_run,
                ).run()
            except Exception as e:  # noqa: BLE001 - one store's failure must not stop the rest
                logger.exception(f"{prefix}: failed")
                summary = {"store": prefix, "failed": f"{type(e).__name__}: {e}"}
            failed += bool(summary.get("failed") or summary.get("reset") or summary.get("error"))
            print(json.dumps(summary, default=str), flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
