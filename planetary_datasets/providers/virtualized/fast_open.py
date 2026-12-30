"""Faster opening of HDF5/netCDF4 source files as virtual datasets.

Measured on GOES-19 ABI RadF C13 from plive (us-west-2 against the us-east-1 bucket),
the stock path, ``open_virtual_mfdataset(..., parallel="dask")`` with the default
:class:`~virtualizarr.parsers.HDFParser`, managed 0.48 files/s. Two things held it there:

* **Loadable variables were read one tiny request at a time.** A RadF file costs 12
  requests to parse and then 52 more, each 4-192 bytes and made one after another, to load
  its ~45 scalar and 1-D metadata variables through the manifest store. All 52 fall in the
  file's first megabyte, which the parser has already fetched. :class:`HeadCacheStore`
  serves every read inside an object's first ``head_bytes`` from one GET, so the parser and
  the loadable variables share it: 64 requests a file become 12, and 0.16 sequential
  files/s become 0.57.
* **Threads do not parallelise h5py.** h5py serialises every call behind one global lock,
  so 16 or 32 dask/thread workers ran no faster than one (0.60 files/s). Separate processes
  do: :class:`ProcessOpener` opens files in a small spawn pool, 1.5-1.6 files/s with 4-8
  workers on the same (heavily loaded) host.

A smaller parser block (256 KiB instead of 1 MiB) also cuts the bytes read per file from
11.2 MB to 3.8 MB at no cost in time.

Workers return the opened dataset with its loadable variables already loaded; the caller's
``preprocess`` runs in the parent, so it can be any closure.
"""

from __future__ import annotations

import asyncio
import atexit
import functools
import multiprocessing
import os
import threading
from collections import OrderedDict
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from typing import Any

import xarray as xr
from loguru import logger

#: Reads that end within this many bytes of an object's start are served from one GET.
#: HDF5 keeps its superblock and, for netCDF4 files written in one pass, most object
#: headers and small datasets near the start. GOES RadF metadata sits at 74-97 KB.
DEFAULT_HEAD_BYTES = 1 << 20

#: Block size of the parser's reader. 256 KiB read 3.8 MB a GOES RadF file against
#: 11.2 MB at the 1 MiB default, in the same time.
DEFAULT_PARSER_BLOCK_BYTES = 256 << 10

#: Worker processes for :class:`ProcessOpener`, unless ``GEO_VIRTUAL_OPEN_PROCESSES`` says
#: otherwise. Each spawned worker costs ~250 MB resident once its imports are loaded.
DEFAULT_OPEN_PROCESSES = 4

#: Keyword arguments matching ``open_virtual_mfdataset(combine="nested", concat_dim="t")``
#: with the GOES ingest's options, so a batch combined here is the one virtualizarr builds.
_NESTED_COMBINE_KWARGS: dict[str, Any] = {
    "concat_dim": "t",
    "compat": "override",
    "data_vars": "all",
    "coords": "minimal",
    "join": "outer",
    "combine_attrs": "drop_conflicts",
}


class HeadCacheStore:
    """Wraps an obspec store; reads within an object's first ``head_bytes`` share one GET.

    Every other read passes straight through. The head of each object is fetched once,
    by whichever thread asks first, and kept for the ``max_objects`` most recent objects.

    Args:
        store: Any store with ``get``, ``get_range`` and ``get_ranges`` (sync and async),
            e.g. an ``obstore`` ``S3Store``.
        head_bytes: How much of each object to fetch and keep.
        max_objects: How many heads to keep.
    """

    def __init__(
        self, store: Any, head_bytes: int = DEFAULT_HEAD_BYTES, max_objects: int = 16
    ) -> None:
        """See the class docstring."""
        self._store = store
        self._head_bytes = head_bytes
        self._max_objects = max_objects
        self._heads: OrderedDict[str, bytes] = OrderedDict()
        self._lock = threading.Lock()
        self._inflight: dict[str, threading.Event] = {}

    def __getattr__(self, name: str) -> Any:
        if name.startswith("_"):
            raise AttributeError(name)
        return getattr(self._store, name)

    def __reduce__(self):
        return (type(self), (self._store, self._head_bytes, self._max_objects))

    def discard(self, path: str) -> None:
        """Forget an object's head, e.g. once its file is parsed."""
        with self._lock:
            self._heads.pop(path, None)

    def _head(self, path: str) -> bytes:
        while True:
            with self._lock:
                head = self._heads.get(path)
                if head is not None:
                    self._heads.move_to_end(path)
                    return head
                event = self._inflight.get(path)
                owner = event is None
                if owner:
                    event = self._inflight[path] = threading.Event()
            if not owner:
                event.wait()
                continue
            try:
                try:
                    head = bytes(self._store.get_range(path, start=0, end=self._head_bytes))
                except Exception:  # noqa: BLE001 - an object shorter than the head
                    head = bytes(self._store.get(path).bytes())
                with self._lock:
                    self._heads[path] = head
                    while len(self._heads) > self._max_objects:
                        self._heads.popitem(last=False)
                return head
            finally:
                with self._lock:
                    self._inflight.pop(path).set()

    def _in_head(self, end: int | None) -> bool:
        return end is not None and end <= self._head_bytes

    @staticmethod
    def _end(start: int, end: int | None, length: int | None) -> int | None:
        return start + length if end is None and length is not None else end

    def _slice(self, path: str, start: int, end: int) -> memoryview | None:
        head = self._head(path)
        # A head shorter than asked for is the whole object, so the slice is still exact.
        if end <= len(head) or len(head) < self._head_bytes:
            return memoryview(head)[start:end]
        return None

    def get_range(self, path: str, *, start: int, end: int | None = None, length=None):
        """Like the wrapped store's, from the cached head where possible."""
        end = self._end(start, end, length)
        if self._in_head(end):
            hit = self._slice(path, start, end)
            if hit is not None:
                return hit
        return self._store.get_range(path, start=start, end=end)

    async def get_range_async(self, path: str, *, start: int, end: int | None = None, length=None):
        """Async :meth:`get_range`; the head is fetched off the event loop."""
        end = self._end(start, end, length)
        if self._in_head(end):
            hit = await asyncio.to_thread(self._slice, path, start, end)
            if hit is not None:
                return hit
        return await self._store.get_range_async(path, start=start, end=end)

    def get_ranges(self, path: str, *, starts, ends=None, lengths=None):
        """Like the wrapped store's; only the ranges outside the head are requested."""
        starts = list(starts)
        if ends is None:
            ends = [s + n for s, n in zip(starts, lengths)]
        ends = list(ends)
        out: list[Any] = [None] * len(starts)
        missing: list[int] = []
        for i, (start, end) in enumerate(zip(starts, ends)):
            hit = self._slice(path, start, end) if self._in_head(end) else None
            if hit is None:
                missing.append(i)
            else:
                out[i] = hit
        if missing:
            fetched = self._store.get_ranges(
                path, starts=[starts[i] for i in missing], ends=[ends[i] for i in missing]
            )
            for i, data in zip(missing, fetched):
                out[i] = data
        return out

    async def get_ranges_async(self, path: str, *, starts, ends=None, lengths=None):
        """Async :meth:`get_ranges`."""
        return await asyncio.to_thread(
            self.get_ranges, path, starts=starts, ends=ends, lengths=lengths
        )


def make_parser(block_bytes: int = DEFAULT_PARSER_BLOCK_BYTES):
    """An ``HDFParser`` whose reader fetches ``block_bytes`` blocks."""
    import virtualizarr as vz
    from obspec_utils.readers import BlockStoreReader

    return vz.parsers.HDFParser(
        reader_factory=functools.partial(BlockStoreReader, block_size=block_bytes)
    )


def make_registry(bucket: str, store: Any = None, head_bytes: int = DEFAULT_HEAD_BYTES):
    """An ``ObjectStoreRegistry`` for ``bucket`` whose store caches each object's head.

    ``store`` defaults to an anonymous obstore handle in the archive region (see
    :func:`goes_radf_common.make_store`).
    """
    from obspec_utils.registry import ObjectStoreRegistry

    if store is None:
        from planetary_datasets.providers.virtualized.goes_radf_common import make_store

        store = make_store(bucket)
    return ObjectStoreRegistry({bucket: HeadCacheStore(store, head_bytes=head_bytes)})


def open_processes(default: int = DEFAULT_OPEN_PROCESSES) -> int:
    """Worker count from ``GEO_VIRTUAL_OPEN_PROCESSES``; 0 or 1 opens in-process."""
    raw = os.environ.get("GEO_VIRTUAL_OPEN_PROCESSES", "").strip()
    if not raw:
        return default
    try:
        return max(0, int(raw))
    except ValueError:
        logger.warning(f"GEO_VIRTUAL_OPEN_PROCESSES={raw!r} is not an integer; using {default}")
        return default


def combine_along_t(datasets: Sequence[xr.Dataset]) -> xr.Dataset:
    """Combine per-file virtual datasets along ``t`` as the ingest's mfdataset call does."""
    return xr.combine_nested(list(datasets), **_NESTED_COMBINE_KWARGS)


# -- worker side ---------------------------------------------------------------------------
_WORKER: dict[str, Any] = {}


def _worker_init(
    bucket: str, head_bytes: int, block_bytes: int, store_factory: Callable[[], Any] | None
) -> None:
    import warnings

    # The parent's serialization warnings are filtered where it writes; a worker only
    # opens, and would otherwise repeat them for every file.
    warnings.filterwarnings("ignore")
    store = store_factory() if store_factory is not None else None
    registry = make_registry(bucket, store, head_bytes=head_bytes)
    _WORKER.update(
        bucket=bucket,
        registry=registry,
        parser=make_parser(block_bytes),
        head=registry.resolve(bucket.rstrip("/") + "/x")[0],
    )


def _worker_open(url: str, loadable_variables: tuple[str, ...]) -> xr.Dataset:
    import virtualizarr as vz

    try:
        ds = vz.open_virtual_dataset(
            url,
            registry=_WORKER["registry"],
            parser=_WORKER["parser"],
            loadable_variables=list(loadable_variables),
        )
        return ds.load()
    finally:
        _WORKER["head"].discard(url.split("://", 1)[-1].split("/", 1)[-1])


def open_one(
    url: str,
    *,
    registry: Any,
    parser: Any,
    loadable_variables: Iterable[str],
) -> xr.Dataset:
    """Open one file in this process, loadable variables loaded."""
    import virtualizarr as vz

    ds = vz.open_virtual_dataset(
        url, registry=registry, parser=parser, loadable_variables=list(loadable_variables)
    )
    return ds.load()


class ProcessOpener:
    """Opens files as virtual datasets in a pool of spawned processes.

    The pool is started on first use and kept for the life of the opener, so a long
    backfill pays the ~2 s spawn cost once. A pool that breaks (a worker killed by the
    OOM killer, say) is replaced on the next call; the call that saw it break raises.

    Args:
        bucket: ``s3://bucket`` the files are in. Each worker builds its own anonymous
            store for it, in the archive region.
        processes: Worker count.
        store_factory: Builds the store in each worker instead, e.g. a
            ``functools.partial`` of an obstore store class. Must pickle.
    """

    def __init__(
        self,
        bucket: str,
        processes: int,
        *,
        head_bytes: int = DEFAULT_HEAD_BYTES,
        block_bytes: int = DEFAULT_PARSER_BLOCK_BYTES,
        store_factory: Callable[[], Any] | None = None,
    ) -> None:
        """See the class docstring."""
        if processes < 1:
            raise ValueError(f"processes must be >= 1, got {processes}")
        self.bucket = bucket
        self.processes = processes
        self._init_args = (bucket, head_bytes, block_bytes, store_factory)
        self._pool: ProcessPoolExecutor | None = None
        self._lock = threading.Lock()

    def _executor(self) -> ProcessPoolExecutor:
        with self._lock:
            if self._pool is None:
                self._pool = ProcessPoolExecutor(
                    self.processes,
                    mp_context=multiprocessing.get_context("spawn"),
                    initializer=_worker_init,
                    initargs=self._init_args,
                )
            return self._pool

    def close(self) -> None:
        """Shut the pool down."""
        with self._lock:
            pool, self._pool = self._pool, None
        if pool is not None:
            pool.shutdown(wait=False, cancel_futures=True)

    def open_many(
        self, urls: Sequence[str], loadable_variables: Iterable[str]
    ) -> list[xr.Dataset | BaseException]:
        """Open every URL; each entry is the dataset or the exception opening it raised."""
        lv = tuple(loadable_variables)
        pool = self._executor()
        try:
            futures = [pool.submit(_worker_open, url, lv) for url in urls]
            out: list[xr.Dataset | BaseException] = []
            for future in futures:
                try:
                    out.append(future.result())
                except BrokenProcessPool:
                    raise
                except Exception as exc:  # noqa: BLE001 - returned for the caller to judge
                    out.append(exc)
            return out
        except BrokenProcessPool:
            self.close()
            raise

    def open_batch(
        self,
        urls: Sequence[str],
        *,
        preprocess_fn: Callable[[xr.Dataset], xr.Dataset],
        loadable_variables: Iterable[str],
        **_ignored: Any,
    ) -> xr.Dataset:
        """Open, preprocess and combine ``urls`` along ``t``; the first failure raises.

        Matches the ``open_batch_fn`` signature of
        :func:`goes_radf_common.ingest_all_days`.
        """
        opened = self.open_many(urls, loadable_variables)
        for item in opened:
            if isinstance(item, BaseException):
                raise item
        return combine_along_t([preprocess_fn(ds) for ds in opened])  # type: ignore[arg-type]


_OPENERS: dict[tuple[str, int], ProcessOpener] = {}


def shared_opener(bucket: str, processes: int | None = None) -> ProcessOpener | None:
    """A process opener for ``bucket`` shared by the whole process, or None if disabled."""
    n = open_processes() if processes is None else processes
    if n <= 1:
        return None
    key = (bucket, n)
    opener = _OPENERS.get(key)
    if opener is None:
        opener = _OPENERS[key] = ProcessOpener(bucket, n)
    return opener


@atexit.register
def _close_openers() -> None:
    for opener in _OPENERS.values():
        opener.close()
