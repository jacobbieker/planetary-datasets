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

import pathlib
import shutil
import tempfile
from typing import Any, Callable, List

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
    "lp-prod-protected": "https://data.lpdaac.earthdatacloud.nasa.gov",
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
            and ("-protected/" in href or href.startswith(GESDISC_DATA))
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
    #: Write granules older than the newest stored one too (a newest-first backfill); the
    #: ``time`` axis is then unsorted until ``sort_append_axis``. Off: they are skipped.
    allow_older = False
    #: Largest chunk-manifest split along ``time``.
    manifest_time_split = 366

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

    def repository_config(self) -> icechunk.RepositoryConfig:
        """The DAAC bucket as a virtual chunk container (no credentials) and split manifests."""
        config = icechunk.RepositoryConfig(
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

    def run_partition(self, it: pd.Timestamp, check_present: bool = True) -> bool:
        """Reference the day's granules not yet stored. True if any were written."""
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
        try:
            for entry in entries:
                written += self._add(entry, scratch)
        finally:
            shutil.rmtree(scratch, ignore_errors=True)
        return written > 0

    def _add(self, entry: dict[str, Any], scratch: pathlib.Path) -> int:
        url = data_link(entry)
        _, _, s3_url = https_to_s3(url)
        path = self._fetcher(url, scratch)
        try:
            vds = self.open_granule(path, entry)
            vds = to_s3_paths(vds, path, s3_url)
            vds = vds.assign_attrs(self.attrs)
            stored = self.stored_times()
            times = vds[self.append_dim].values
            if len(stored) and np.isin(times, stored).all():
                return 0
            if len(stored) and times.min() <= stored.max() and not self.allow_older:
                logger.warning(f"{self.name}: {url} is not newer than the store; skipped")
                return 0
            session = self.get_icechunk_repo().writable_session("main")
            first = not len(stored)
            vds.vz.to_icechunk(
                session.store,
                group=self.group,
                **({} if first else {"append_dim": self.append_dim}),
            )
            session.commit(f"{self.name} {pd.Timestamp(times.min()):%Y-%m-%d}")
            return 1
        finally:
            path.unlink(missing_ok=True)

    def fetch(self, it: pd.Timestamp, temp_dir=None, **kwargs) -> List[str]:
        """Not used: :meth:`run_partition` references granules directly."""
        raise NotImplementedError(f"{type(self).__name__} writes through run_partition")

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        """Not used: see :meth:`fetch`."""
        raise NotImplementedError(f"{type(self).__name__} writes through run_partition")


__all__ = [
    "EarthdataVirtualProvider",
    "data_link",
    "https_to_s3",
    "to_s3_paths",
    "virtual_dataset",
]
