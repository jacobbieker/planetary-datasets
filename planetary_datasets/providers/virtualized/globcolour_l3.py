"""Virtual Icechunk store over the Copernicus GlobColour L3 plankton reprocessing 202611.

Copernicus Marine publishes the multi-sensor GlobColour L3 plankton product
(``OCEANCOLOUR_GLO_BGC_L3_MY_009_103``, 4 km, daily, 1997-09-04 onward) as one NetCDF4 file per
day, in the public CloudFerro bucket ``mdl-native-16`` (anonymous, https). The release folder
``..._P1D_202611`` is the November 2026 reprocessing of the whole series (10,675 days to
2026-12-19). This module references those files without copying them: ``bkr/marine/
globcolour_l3_plankton_4km.icechunk`` holds one virtual chunk reference per source chunk,
appended day by day along ``time``.

Staleness. Copernicus replaces files (the ``..._202603`` folder an earlier store pointed into
was rewritten from 2026-02 on, which broke 167 days of
:mod:`planetary_datasets.providers.virtualized.globcolour`). Every reference written here is
therefore bound to the time the files were listed (``last_updated_at`` of the write, with the
second resolution Icechunk stores; at least the newest last-modified time of the batch, so
stricter than a per-file stamp): a file replaced afterwards reads as an error
(``icechunk.StorageError``, "checksum ... has changed"), never as other bytes. A file replaced
between listing and the header read is newer than the stamp, so it reads as an error too.

Limitation: days are appended in date order. A day that appears in the source after a later day
was committed is reported as a warning and not written; rebuild the store to include it.

Variables are those of the files: ``CHL`` (chlorophyll-a, linear mg m-3), the phytoplankton-type
chlorophylls ``DIATO``, ``DINO``, ``HAPTO``, ``GREEN``, ``PROKAR``, ``PROCHLO``, ``MICRO``,
``NANO`` and ``PICO`` with an ``_uncertainty`` (percent) each, ``CHL_gradient`` and its
uncertainty, and ``flags``. ``time``, ``lat`` and ``lon`` are stored as values. Chunks are one
day by 256 x 256 cells as in the files.

Licence: the Copernicus Marine Service licence (free, worldwide, perpetual; credit the service
and cite the DOI https://doi.org/10.48670/moi-00280), see
:mod:`planetary_datasets.providers.virtualized.globcolour`.

Writing (one writer per store; resumes, appends only, in date order)::

    python -m planetary_datasets.providers.virtualized.globcolour_l3 --start 1997-09-04 \
        --end 2026-12-19 --workers 8

Set ``ICECHUNK_LOCAL_PATH`` to write to a local directory instead of Source Cooperative.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from typing import TYPE_CHECKING, Any, List, Sequence

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import with_retries
from planetary_datasets.providers.virtualized.virtual_repo import (
    committed_times,
    open_virtual_repo,
)

if TYPE_CHECKING:
    import icechunk
    import xarray as xr

ENDPOINT = "https://s3.waw3-1.cloudferro.com"
BUCKET = "mdl-native-16"
RELEASE = "202611"
RELEASE_PREFIX = (
    "native/OCEANCOLOUR_GLO_BGC_L3_MY_009_103/"
    f"cmems_obs-oc_glo_bgc-plankton_my_l3-multi-4km_P1D_{RELEASE}/"
)
STORE_PREFIX = "bkr/marine/globcolour_l3_plankton_4km.icechunk"
FIRST_DAY = "1997-09-04"
DOI = "10.48670/moi-00280"
ATTRIBUTION = f"E.U. Copernicus Marine Service Information; https://doi.org/{DOI}"
STORE_ATTRS = {
    "title": "Copernicus GlobColour L3 plankton, multi-sensor, 4 km daily (virtual references)",
    "product_id": "OCEANCOLOUR_GLO_BGC_L3_MY_009_103",
    "source": f"{ENDPOINT}/{BUCKET}/{RELEASE_PREFIX}",
    "source_release": RELEASE,
    "license": "other",
    "license_note": (
        "Copernicus Marine Service licence, https://marine.copernicus.eu/user-corner/"
        "service-commitments-and-licence: free of charge, worldwide, perpetual; copy, modify, "
        "derive and redistribute for any purpose; credit the Copernicus Marine Service and "
        "cite the product DOI."
    ),
    "attribution": ATTRIBUTION,
    "attribution_derived": f"Generated using {ATTRIBUTION}",
    "doi": DOI,
    "citation": (
        "E.U. Copernicus Marine Service Information (CMEMS). Global Ocean Colour "
        "(Copernicus-GlobColour), Bio-Geo-Chemical, L3 (daily) from Satellite Observations "
        f"(1997-ongoing), OCEANCOLOUR_GLO_BGC_L3_MY_009_103. https://doi.org/{DOI}"
    ),
    "comment": (
        "Virtual store: chunks are byte ranges of Copernicus Marine NetCDF files, each bound "
        "to its file's last-modified time; a replaced file raises instead of reading."
    ),
}
LOADABLE = ("time", "lat", "lon")
RETRIES = 4
MANIFEST_SPLIT_DAYS = 366
_DAY = re.compile(r"/(\d{4})(\d{2})(\d{2})_[^/]+\.nc$")


@dataclasses.dataclass(frozen=True)
class SourceFile:
    """One day's NetCDF file as the listing shows it.

    Attributes:
        day: UTC day of the file.
        url: Full URL the references will carry.
        size: Bytes.
        last_modified: The object's modification time; the batch stamp is at least this.
    """

    day: pd.Timestamp
    url: str
    size: int
    last_modified: datetime.datetime


@dataclasses.dataclass(frozen=True)
class Source:
    """Where the daily files are: a listing store and the URL prefix of its objects.

    Attributes:
        listing: An ``obstore`` store rooted at the bucket (or a local directory).
        reader: An ``obstore`` store the HDF parser reads headers through, and the URL
            prefix it is registered under.
        base_url: Prefix of every object URL, ending in ``/``.
        registry_prefix: What the header reader is registered under (a scheme and host for
            https, ``file://`` for local files).
        prefix: Key prefix of the release folder inside the store.
    """

    listing: Any
    reader: Any
    base_url: str
    registry_prefix: str
    prefix: str = RELEASE_PREFIX

    @classmethod
    def cloudferro(cls) -> "Source":
        """The public Copernicus Marine bucket, anonymously."""
        from obstore.store import HTTPStore, S3Store

        listing = S3Store(
            BUCKET,
            endpoint=ENDPOINT,
            skip_signature=True,
            region="waw3-1",
            virtual_hosted_style_request=False,
        )
        return cls(listing, HTTPStore.from_url(ENDPOINT), f"{ENDPOINT}/{BUCKET}/", ENDPOINT)

    @classmethod
    def local(cls, directory: str, prefix: str = "") -> "Source":
        """A directory laid out like the release folder (for tests)."""
        import pathlib

        from obstore.store import LocalStore

        root = pathlib.Path(directory).resolve()
        return cls(LocalStore(str(root)), LocalStore(), f"{root.as_uri()}/", "file://", prefix)


def list_files(
    source: Source, start: pd.Timestamp | None = None, end: pd.Timestamp | None = None
) -> list[SourceFile]:
    """The release's daily files in date order, optionally within ``[start, end]``.

    Listing is by month folder, so a short range lists only its months.
    """
    import obstore

    first = pd.Timestamp(start if start is not None else FIRST_DAY).normalize()
    last = (
        pd.Timestamp(end).normalize()
        if end is not None
        else pd.Timestamp.utcnow().tz_localize(None)
    )
    months = pd.period_range(first, last, freq="M")
    found: dict[pd.Timestamp, SourceFile] = {}
    for month in months:
        prefix = f"{source.prefix}{month.year:04d}/{month.month:02d}/"
        metas = with_retries(
            lambda prefix=prefix: [
                meta
                for batch in obstore.list(source.listing, prefix=prefix, chunk_size=1000)
                for meta in batch
            ],
            f"{source.base_url}{prefix}",
            retries=RETRIES,
            backoff=2.0,
        )
        if metas is None:
            raise RuntimeError(f"cannot list {source.base_url}{prefix}")
        for meta in metas:
            match = _DAY.search("/" + meta["path"])
            if match is None:
                continue
            day = pd.Timestamp(f"{match[1]}-{match[2]}-{match[3]}")
            if not first <= day <= last:
                continue
            url = f"{source.base_url}{meta['path']}"
            found[day] = SourceFile(day, url, int(meta["size"]), meta["last_modified"])
    return [found[day] for day in sorted(found)]


def virtual_day(source: Source, entry: SourceFile) -> "xr.Dataset":
    """The virtual dataset of one day's file: references plus ``time``, ``lat``, ``lon``.

    The whole file (about 34 MB) is fetched in one request and parsed from memory. Parsing from
    ranged reads is serialised by the HDF5 library's global lock, so it is latency bound and does
    not speed up with threads (measured 0.3 files/s at 1 to 16 threads against 1.2 files/s here).
    Peak memory is about ``workers`` x 34 MB of file bytes plus the parse copies (measured
    RSS of a 48 thread run: 4.3 GB, so under 100 MB per worker).

    Raises:
        ValueError: If the file's own time is not the day its name says.
    """
    import virtualizarr as vz
    from obspec_utils.readers import EagerStoreReader
    from obspec_utils.registry import ObjectStoreRegistry

    registry = ObjectStoreRegistry({source.registry_prefix: source.reader})
    vds = with_retries(
        lambda: vz.open_virtual_dataset(
            entry.url,
            registry=registry,
            parser=vz.parsers.HDFParser(reader_factory=EagerStoreReader),
            loadable_variables=list(LOADABLE),
        ),
        entry.url,
        retries=RETRIES,
        backoff=2.0,
    )
    if vds is None:
        raise RuntimeError(f"cannot read the header of {entry.url}")
    times = pd.DatetimeIndex(vds["time"].values)
    if len(times) != 1 or times[0].normalize() != entry.day:
        raise ValueError(f"{entry.url}: time {list(times)} is not the day {entry.day:%Y-%m-%d}")
    return vds.assign_attrs(STORE_ATTRS)


class GlobColourL3Provider(BaseProvider):
    """The GlobColour L3 plankton release as references, one day per partition."""

    name = "globcolour-l3-plankton-4km"
    append_dim = "time"
    store_prefix = STORE_PREFIX
    guard_memory = False
    names_in_writer = True

    def __init__(self, config=None, source: Source | None = None):
        """Build the provider; ``source`` defaults to the public CloudFerro bucket."""
        super().__init__(config=config)
        self._source = source

    @property
    def source(self) -> Source:
        """Where the daily files are."""
        if self._source is None:
            self._source = Source.cloudferro()
        return self._source

    def get_icechunk_repo(self) -> "icechunk.Repository":
        """Open or create the store, with the source host as an HTTPS virtual container."""
        if self._repo is None:
            prefix = self.source.base_url
            self._repo = open_virtual_repo(
                self.store_prefix,
                virtual_buckets=[prefix],
                split_size=MANIFEST_SPLIT_DAYS,
                split_dim=self.append_dim,
                config=self.config,
            )
        return self._repo

    def stored_days(self) -> np.ndarray:
        """Days already committed."""
        return committed_times(self.get_icechunk_repo(), dim=self.append_dim)

    def run_days(
        self,
        start: str | pd.Timestamp,
        end: str | pd.Timestamp,
        *,
        workers: int = 8,
        batch: int = 16,
    ) -> int:
        """Reference every file of ``[start, end]`` that is newer than the store's last day.

        Days are appended in date order, ``batch`` per commit, the headers of a batch read by
        ``workers`` threads. Re-running resumes after the last committed day; a day older
        than the store's newest cannot be appended and is reported.

        Returns:
            The number of days written.
        """
        listed_at = datetime.datetime.now(datetime.timezone.utc)
        entries = list_files(self.source, pd.Timestamp(start), pd.Timestamp(end))
        stored = self.stored_days()
        last = pd.Timestamp(stored.max()) if len(stored) else None
        todo = [e for e in entries if last is None or e.day > last]
        have = set(pd.DatetimeIndex(stored))
        behind = [e for e in entries if last is not None and e.day <= last and e.day not in have]
        if behind:
            logger.warning(
                f"{self.name}: {len(behind)} days older than the store's newest are missing "
                "and cannot be appended"
            )
        logger.info(f"{self.name}: {len(todo)} days to write of {len(entries)} listed")
        written = 0
        with ThreadPoolExecutor(workers) as pool:
            for i in range(0, len(todo), batch):
                chunk = todo[i : i + batch]
                datasets = list(pool.map(lambda e: virtual_day(self.source, e), chunk))
                written += self._append(chunk, datasets, listed_at)
                logger.info(f"{self.name}: {chunk[-1].day:%Y-%m-%d} done ({written} written)")
        return written

    def _append(
        self,
        entries: Sequence[SourceFile],
        datasets: "Sequence[xr.Dataset]",
        listed_at: datetime.datetime,
    ) -> int:
        """Append the days to the store in one write and one commit.

        The days are concatenated into one virtual dataset, which is stamped with
        ``listed_at``, when the files were listed: a file that is replaced afterwards is newer
        than the stamp, so reading it fails instead of returning the new bytes.
        """
        import xarray as xr

        repo = self.get_icechunk_repo()
        session = repo.writable_session("main")
        first = not len(self.stored_days())
        stamp = max([listed_at, *(entry.last_modified for entry in entries)])
        days = xr.concat(
            list(datasets),
            dim=self.append_dim,
            coords="minimal",
            compat="override",
            join="exact",
            combine_attrs="override",
        )
        days.vz.to_icechunk(
            session.store,
            **({} if first else {"append_dim": self.append_dim}),
            last_updated_at=stamp,
        )
        session.commit(f"{self.name}: {entries[0].day:%Y-%m-%d}..{entries[-1].day:%Y-%m-%d}")
        return len(entries)

    def fetch(self, it: pd.Timestamp, temp_dir=None, **kwargs) -> List[str]:
        """Not used: :meth:`run_days` references files directly."""
        raise NotImplementedError(f"{type(self).__name__} writes through run_days")

    def process(self, input_files, it, temp_dir=None, **kwargs) -> "xr.Dataset":
        """Not used: see :meth:`fetch`."""
        raise NotImplementedError(f"{type(self).__name__} writes through run_days")


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: reference a date range of the release."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--start", default=FIRST_DAY)
    parser.add_argument("--end", default=datetime.date.today().isoformat())
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--batch", type=int, default=16)
    args = parser.parse_args(argv)
    count = GlobColourL3Provider().run_days(
        args.start, args.end, workers=args.workers, batch=args.batch
    )
    logger.info(f"wrote {count} days")
    return 0


if __name__ == "__main__":
    sys.exit(main())
