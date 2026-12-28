"""Granules in NASA Earthdata Cloud, referenced in place from an Icechunk store.

The DAAC buckets (``nsidc-cumulus-prod-protected``, ``podaac-ops-cumulus-protected``, ...)
are not anonymous: a reader needs temporary S3 keys from an Earthdata login, which no store
holds, and the keys only work inside us-west-2. A store of references therefore holds
``s3://`` chunk paths and no credentials. Opening one::

    creds = requests.get("https://data.nsidc.earthdatacloud.nasa.gov/s3credentials",
                         auth=(user, password)).json()
    repo = icechunk.Repository.open(
        storage,
        authorize_virtual_chunk_access=icechunk.containers_credentials({
            "s3://nsidc-cumulus-prod-protected/": icechunk.s3_credentials(
                access_key_id=creds["accessKeyId"],
                secret_access_key=creds["secretAccessKey"],
                session_token=creds["sessionToken"],
            )
        }),
    )

Building the references reads each granule once: it is fetched (by byte range over HTTPS
with the Earthdata login of ``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``,
which works from anywhere), parsed by ``virtualizarr`` for its chunk offsets, and deleted.
Only small arrays are copied into the store.

Subclasses set :attr:`short_name`, :attr:`version` and :attr:`bucket` and implement
:meth:`open_granule`.
"""

from __future__ import annotations

import os
import pathlib
import shutil
import tempfile
import threading
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from typing import Any, Callable, List
from urllib.parse import urlparse

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.earthdata import EarthdataHttpStore, granules
from planetary_datasets.providers.virtualized.virtual_repo import committed_times

#: HTTPS host serving each protected bucket (the same objects as ``s3://<bucket>/``).
HTTPS_HOSTS = {
    "nsidc-cumulus-prod-protected": "https://data.nsidc.earthdatacloud.nasa.gov",
    "podaac-ops-cumulus-protected": "https://archive.podaac.earthdata.nasa.gov",
    "asdc-prod-protected": "https://data.asdc.earthdata.nasa.gov",
    "gesdisc-cumulus-prod-protected": "https://data.gesdisc.earthdata.nasa.gov",
    # LAADS: ``s3://prod-lads/<key>`` is ``<host>/prod-lads/<key>``.
    "prod-lads": "https://data.laadsdaac.earthdatacloud.nasa.gov",
    "lp-prod-protected": "https://data.lpdaac.earthdatacloud.nasa.gov",
}
#: GES DISC serves its data under ``/data/<key>`` (not ``/<bucket>/<key>``); the same objects
#: are ``s3://gesdisc-cumulus-prod-protected/<key>`` inside us-west-2.
GESDISC_DATA = "https://data.gesdisc.earthdata.nasa.gov/data/"
GESDISC_BUCKET = "gesdisc-cumulus-prod-protected"
#: Granules read into the store per commit.
BATCH = 8
DATA_SUFFIXES = (".h5", ".he5", ".hdf", ".nc", ".nc4")


def https_to_s3(url: str) -> tuple[str, str, str]:
    """``(bucket, key, s3 url)`` of a DAAC HTTPS data link."""
    if url.startswith(GESDISC_DATA):
        key = url[len(GESDISC_DATA) :]
        return GESDISC_BUCKET, key, f"s3://{GESDISC_BUCKET}/{key}"
    for bucket, host in HTTPS_HOSTS.items():
        prefix = f"{host}/{bucket}/"
        if url.startswith(prefix):
            key = url[len(prefix) :]
            return bucket, key, f"s3://{bucket}/{key}"
    raise ValueError(f"not a known Earthdata Cloud data link: {url}")


def data_link(entry: dict[str, Any]) -> str:
    """The granule's protected-bucket data link (``https://``) from its CMR entry."""
    for link in entry.get("links", []):
        href = link.get("href", "")
        if (
            href.endswith(DATA_SUFFIXES)
            and href.startswith("http")
            and ("-protected/" in href or "/prod-lads/" in href or href.startswith(GESDISC_DATA))
            and "/s3credentials" not in href
        ):
            return href
    raise ValueError(f"{entry.get('title')}: no protected-bucket data link")


def to_s3_paths(vds: xr.Dataset, local_path: pathlib.Path, s3_url: str) -> xr.Dataset:
    """Point every chunk reference of ``vds`` (made from ``local_path``) at ``s3_url``."""
    local = f"file://{local_path}"
    return vds.vz.rename_paths(lambda p: s3_url if p in (local, str(local_path)) else p)


def virtual_dataset(path: pathlib.Path, **kwargs) -> xr.Dataset:
    """Chunk references of the local HDF5/netCDF4 file ``path``.

    Args:
        path: The file.
        **kwargs: ``group``, ``drop_variables`` and ``loadable_variables`` as for
            :func:`virtualizarr.open_virtual_dataset` and its ``HDFParser``.
    """
    import virtualizarr as vz
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    registry = ObjectStoreRegistry({"file://": LocalStore()})
    parser = vz.parsers.HDFParser(
        group=kwargs.pop("group", None),
        **{k: kwargs.pop(k) for k in ("drop_variables",) if k in kwargs},
    )
    return vz.open_virtual_dataset(f"file://{path}", registry=registry, parser=parser, **kwargs)


_HOST_SLOTS: dict[str, threading.BoundedSemaphore] = {}
_HOST_SLOTS_LOCK = threading.Lock()


@contextmanager
def host_slot(url: str):
    """Hold one of at most ``EARTHDATA_HOST_CONNECTIONS`` (default 8) slots for ``url``'s host.

    The limit is shared by every provider in the process, so several providers (or threads)
    cannot together open more than that many fetches to one DAAC host. Separate processes,
    such as parallel Dagster partitions, each have their own limit and add up.
    """
    host = urlparse(url).netloc or "unknown"
    with _HOST_SLOTS_LOCK:
        slot = _HOST_SLOTS.setdefault(
            host, threading.BoundedSemaphore(int(os.environ.get("EARTHDATA_HOST_CONNECTIONS", "8")))
        )
    with slot:
        yield


class GranuleRefused(Exception):
    """One granule cannot join the store (out of order, or a different shape)."""

    def __init__(self, url: str, message: str):
        """Keep the granule link beside the message."""
        super().__init__(message)
        self.url = url


class GranulesRefused(RuntimeError):
    """A partition ran but refused granules; Dagster must see it as a failure."""


class EarthdataVirtualProvider(BaseProvider):
    """One UTC day of a collection's granules per partition, as references."""

    append_dim = "time"
    guard_memory = False
    #: CMR short name and version of the collection.
    short_name: str
    version: str
    #: Zarr group the product is written to; None for the store root.
    group: str | None = None
    #: First day the collection holds.
    start: str = "2015-03-31"
    #: Global attributes of the store.
    attrs: dict[str, str] = {}
    #: Largest chunk-manifest split along ``time``.
    manifest_time_split = 366
    #: Granules fetched and opened ahead of the one being committed (``EARTHDATA_PREFETCH``).
    #: Parallel Dagster partitions each run their own pool, so the process-wide host cap below
    #: applies per process only: N partition processes can open ``N x`` the cap connections.
    prefetch = int(os.environ.get("EARTHDATA_PREFETCH", "8"))

    def __init__(
        self, config=None, fetcher: Callable[[str, pathlib.Path], pathlib.Path] | None = None
    ):
        """Build the provider.

        Args:
            config: Override the process-wide configuration.
            fetcher: ``fetcher(https_url, directory)`` returning the downloaded file; by
                default a byte-range download with the Earthdata login. Tests pass one
                that copies a local file.
        """
        super().__init__(config=config)
        self._fetcher = fetcher or self._download
        self._http = None

    # ------------------------------------------------------------ to override

    def open_granule(self, path: pathlib.Path, entry: dict[str, Any]) -> xr.Dataset:
        """Virtual dataset of one local granule, with a leading ``time`` dimension."""
        raise NotImplementedError

    def manifest_config(self) -> icechunk.RepositoryConfig:
        """A repository configuration splitting manifests every ``manifest_time_split`` steps."""
        return icechunk.RepositoryConfig(
            manifest=icechunk.config.ManifestConfig(
                splitting=icechunk.config.ManifestSplittingConfig.from_dict(
                    {
                        icechunk.config.ManifestSplitCondition.AnyArray(): {
                            icechunk.config.ManifestSplitDimCondition.DimensionName(
                                self.append_dim
                            ): self.manifest_time_split
                        }
                    }
                )
            )
        )

    def repository_config(self) -> icechunk.RepositoryConfig:
        """The DAAC bucket as a virtual chunk container (no credentials) and split manifests."""
        config = self.manifest_config()
        for bucket in HTTPS_HOSTS:
            config.set_virtual_chunk_container(
                icechunk.VirtualChunkContainer(
                    url_prefix=f"s3://{bucket}/", store=icechunk.s3_store(region="us-west-2")
                )
            )
        return config

    # ------------------------------------------------------------------ run

    def _download(self, url: str, directory: pathlib.Path) -> pathlib.Path:
        bucket, key, _ = https_to_s3(url)
        root = GESDISC_DATA.rstrip("/") if url.startswith(GESDISC_DATA) else None
        store = EarthdataHttpStore(root or f"{HTTPS_HOSTS[bucket]}/{bucket}", self.config)
        dest = directory / key.rsplit("/", 1)[1]
        size = store.head(key)["size"]
        step = 64 << 20
        with open(dest, "wb") as out:
            for start in range(0, size, step):
                out.write(store.get_range(key, start=start, end=min(size, start + step)))
        return dest

    def list_granules(self, day: pd.Timestamp) -> list[dict[str, Any]]:
        """CMR entries of the day's granules, oldest first."""
        import requests

        self._http = self._http or requests.Session()
        return list(
            granules(self.short_name, self.version, day, day + pd.Timedelta(1, "D"), self._http)
        )

    def stored_times(self) -> np.ndarray:
        """Granule times already stored."""
        return committed_times(self.get_icechunk_repo(), dim=self.append_dim, group=self.group)

    def already_stored(self, entry: dict[str, Any]) -> bool:
        """True when the store holds a time inside the granule's span, checked before fetching."""
        if "time_start" not in entry:
            return False
        start = pd.Timestamp(entry["time_start"]).tz_convert(None).to_datetime64()
        end = pd.Timestamp(entry.get("time_end") or entry["time_start"])
        end = end.tz_convert(None).to_datetime64()
        stored = self.stored_times()
        return bool(len(stored) and ((stored >= start) & (stored <= end)).any())

    def run_partition(self, it: pd.Timestamp, check_present: bool = True) -> bool:
        """Reference the day's granules not yet stored. True if any were written.

        A granule that cannot join (older than the store's last time, or shaped unlike the
        stored ones) is recorded in the store's ``refused_granules`` attribute, the rest of
        the day carries on, and the run then raises :class:`GranulesRefused`, so a backfill
        out of order or a truncated granule is never mistaken for success.
        """
        day = pd.Timestamp(it).normalize()
        if day.tzinfo is not None:
            day = day.tz_convert("UTC").tz_localize(None)
        entries = self.list_granules(day)
        if not entries:
            logger.info(f"{self.name}: {day:%Y-%m-%d}: no granules")
            return False
        scratch = pathlib.Path(
            tempfile.mkdtemp(prefix=f"{self.name}-", dir=self.config.scratch_dir)
        )
        written = 0
        refused: dict[str, str] = {}
        try:
            # Granules are fetched and opened ``prefetch`` at a time but committed in order:
            # references append in ascending time, and a day is mostly waiting on the network.
            self.get_icechunk_repo()  # opened once here, not racily from the workers
            pending: deque = deque()
            todo = iter(entries)
            with ThreadPoolExecutor(self.prefetch) as pool:

                def refill() -> None:
                    while len(pending) < self.prefetch and (entry := next(todo, None)):
                        pending.append(pool.submit(self._guarded, entry, scratch))

                refill()
                while pending:
                    future = pending.popleft()
                    try:
                        prepared = future.result()
                        written += 0 if prepared is None else self._commit(*prepared)
                    except GranuleRefused as err:
                        logger.error(f"{self.name}: {err}")
                        refused[err.url] = str(err)
                    except BaseException:
                        for later in pending:
                            later.cancel()
                        raise
                    refill()
        finally:
            shutil.rmtree(scratch, ignore_errors=True)
        if refused:
            self._record_refused(refused)
            raise GranulesRefused(
                f"{self.name} {day:%Y-%m-%d}: {len(refused)} granule(s) refused: "
                + "; ".join(refused.values())
            )
        return written > 0

    def _record_refused(self, refused: dict[str, str]) -> None:
        """Add the refused granules to the root attribute ``refused_granules`` (new commit)."""
        import json

        import zarr

        session = self.get_icechunk_repo().writable_session("main")
        try:
            root = zarr.open_group(session.store, mode="r+", path=self.group or "")
        except (FileNotFoundError, zarr.errors.GroupNotFoundError):
            return  # nothing stored yet: the raised error still reports them
        known = json.loads(root.attrs.get("refused_granules", "{}"))
        root.attrs["refused_granules"] = json.dumps({**known, **refused}, sort_keys=True)
        session.commit(f"{self.name}: record {len(refused)} refused granule(s)")

    def _guarded(
        self, entry: dict[str, Any], scratch: pathlib.Path
    ) -> tuple[xr.Dataset, str] | None:
        """:meth:`_prepare` inside the process-wide slot of the granule's host."""
        try:
            link = data_link(entry)
        except Exception:  # noqa: BLE001 - no link: nothing to fetch, let _prepare decide
            link = ""
        with host_slot(link):
            return self._prepare(entry, scratch)

    def _prepare(
        self, entry: dict[str, Any], scratch: pathlib.Path
    ) -> tuple[xr.Dataset, str] | None:
        """The granule's references and link, or ``None`` if the store already holds it.

        Runs in a worker thread: fetching and opening are the slow part, writing is not done here.
        """
        if self.already_stored(entry):
            return None
        url = data_link(entry)
        _, _, s3_url = https_to_s3(url)
        path = self._fetcher(url, scratch)
        try:
            vds = self.open_granule(path, entry)
            return to_s3_paths(vds, path, s3_url), url
        finally:
            path.unlink(missing_ok=True)

    def _add(self, entry: dict[str, Any], scratch: pathlib.Path) -> int:
        """Prepare and commit one granule (1 if written)."""
        prepared = self._prepare(entry, scratch)
        return 0 if prepared is None else self._commit(*prepared)

    def _check_shapes(self, vds: xr.Dataset, url: str) -> None:
        """Refuse a granule whose arrays differ in shape from the stored ones."""
        import zarr

        session = self.get_icechunk_repo().readonly_session("main")
        group = zarr.open_group(session.store, mode="r", path=self.group or "")
        for name, variable in vds.variables.items():
            if name not in group:
                continue
            stored = group[name].shape
            if self.append_dim in variable.dims:
                stored, got = stored[1:], variable.shape[1:]
            else:
                got = variable.shape
            if tuple(stored) != tuple(got):
                raise GranuleRefused(
                    url, f"{name} has shape {tuple(got)}, the store's is {tuple(stored)}"
                )

    def _commit(self, vds: xr.Dataset, url: str) -> int:
        """Append one granule's references unless the store already holds it. 1 if written.

        Raises:
            GranuleRefused: The granule is older than the store's last time and absent from
                it (references only append in ascending time), or is shaped unlike the store.
        """
        vds = vds.assign_attrs(self.attrs)
        stored = self.stored_times()
        times = vds[self.append_dim].values
        if len(stored) and np.isin(times, stored).all():
            return 0
        if len(stored) and times.min() <= stored.max():
            raise GranuleRefused(
                url,
                f"{url} is older than the store's last time {stored.max()} and not in it; "
                "references append in ascending time, so run days oldest first",
            )
        if len(stored):
            self._check_shapes(vds, url)
        session = self.get_icechunk_repo().writable_session("main")
        first = not len(stored)
        vds.vz.to_icechunk(
            session.store,
            group=self.group,
            **({} if first else {"append_dim": self.append_dim}),
        )
        session.commit(f"{self.name} {pd.Timestamp(times.min()):%Y-%m-%d}")
        return 1

    def fetch(self, it: pd.Timestamp, temp_dir=None, **kwargs) -> List[str]:
        """Not used: :meth:`run_partition` references granules directly."""
        raise NotImplementedError(f"{type(self).__name__} writes through run_partition")

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        """Not used: see :meth:`fetch`."""
        raise NotImplementedError(f"{type(self).__name__} writes through run_partition")


__all__ = [
    "GranuleRefused",
    "GranulesRefused",
    "EarthdataVirtualProvider",
    "data_link",
    "https_to_s3",
    "to_s3_paths",
    "virtual_dataset",
]
