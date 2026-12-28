"""Thin virtual Icechunk store over the USGS CONUS404 hourly Zarr.

CONUS404 is a 4 km, hourly, 1979-10-01 to 2024-09-30 WRF dynamical downscaling of ERA5 over
the contiguous United States (1015 x 1367 Lambert conformal grid), published by the USGS
HyTEST project as one Zarr (v2) store on the USGS Open Storage Network:
``s3://hytest/conus404/conus404_hourly.zarr`` at ``https://usgs.osn.mghpcc.org`` (anonymous).
This module references the chunks of the surface and near-surface variables without copying
them: every variable is an Icechunk virtual chunk reference to an HTTPS range read of the OSN
object, with time, projection coordinates, latitude/longitude and static fields materialised.
The 3-D model variables kept (``TK``, ``QVAPOR``, ``Z``, ``U``, ``V``) are the lowest model
level only, as in the source. Variables not listed in :data:`VARIABLES` stay in the source
only.

Reads of the store go to the OSN (an anonymous S3-compatible service run at the MGHPCC, whose
bandwidth is far below AWS), so the store is a catalogue and subsetting layer, not a mirror.

Source: https://www.usgs.gov/data/conus404-hourly-wrf-simulation-conterminous-united-states ;
catalogue https://hytest-org.github.io/hytest/ ; USGS data release doi:10.5066/P9PHPK4F.

Licence: USGS data are public domain; the HyTEST and Planetary Computer catalogues state
CC BY 4.0 for CONUS404, so credit the USGS and cite the data release (attribution below).
"""

from __future__ import annotations

import datetime
import pathlib
import time
import warnings
from typing import List

import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

OSN_ENDPOINT = "https://usgs.osn.mghpcc.org"
BUCKET = "hytest"
SOURCE_ZARR = f"s3://{BUCKET}/conus404/conus404_hourly.zarr"
#: Prefix the references point at (plain HTTPS range reads, no credentials).
HTTP_BUCKET = f"{OSN_ENDPOINT}/{BUCKET}/"
STORE_PREFIX = "bkr/ifs/virtualized/conus404.icechunk"
START = pd.Timestamp("1979-10-01")
END = pd.Timestamp("2024-09-30")
COMMIT_ATTEMPTS = 5
#: Manifest split along ``time``, counted in chunks (not hours): 64 chunks of 144 hours is
#: 9,216 hours, about 1.05 years, giving 43 manifests per variable.
SPLIT_CHUNKS = 64

#: Variables referenced (the others of the 162 arrays stay in the source Zarr).
VARIABLES = (
    "T2 TD2 Q2 PSFC U10 V10 PREC_ACC_NC SNOW_ACC_NC SNOW SNOWH SNOWC SMOIS SH2O TSLB PBLH "
    "MLCAPE TSK SR PWAT ACSWDNB ACLWDNB ALBEDO CANWAT TK QVAPOR Z U V"
).split()
#: 3-D model variables of which the source holds only the lowest model level.
LOWEST_LEVEL_ONLY = ("TK", "QVAPOR", "Z", "U", "V")
LOWEST_LEVEL_NOTE = (
    "lowest model level only: the source CONUS404 Zarr stores the first model level of this "
    "3-D variable, not the full column"
)
#: Coordinates and static fields read into memory (small) rather than referenced.
LOADABLE = "time x y lat lon lat_u lon_u lat_v lon_v HGT LANDMASK XLAND crs".split()
CITATION = (
    "U.S. Geological Survey, CONUS404 hourly WRF simulation of the conterminous United States "
    "(USGS data release), doi:10.5066/P9PHPK4F; "
    "https://www.usgs.gov/data/conus404-hourly-wrf-simulation-conterminous-united-states."
)
STORE_ATTRS = {
    "title": "CONUS404 hourly 4 km WRF over the contiguous US (virtual references)",
    "source": f"USGS HyTEST CONUS404, {SOURCE_ZARR} at {OSN_ENDPOINT}",
    "source_url": "https://www.usgs.gov/data/conus404-hourly-wrf-simulation-conterminous-united-states",
    "license": "USGS public data, CC BY 4.0 as catalogued by HyTEST and Planetary Computer; "
    "credit the USGS and cite doi:10.5066/P9PHPK4F",
    "attribution": CITATION,
}


def _registry():
    from obstore.store import S3Store
    from virtualizarr.registry import ObjectStoreRegistry

    store = S3Store(
        BUCKET,
        endpoint=OSN_ENDPOINT,
        region="us-east-1",
        skip_signature=True,
        virtual_hosted_style_request=False,
    )
    return ObjectStoreRegistry({f"s3://{BUCKET}": store})


def _to_http(path: str) -> str:
    """Rewrite a source object path to the HTTPS URL the references use."""
    return path.replace(f"s3://{BUCKET}/", HTTP_BUCKET)


def source_dataset(
    variables: tuple[str, ...] | list[str] = VARIABLES, source: str = SOURCE_ZARR
) -> xr.Dataset:
    """The chosen variables as virtual references plus the materialised coordinates."""
    import virtualizarr as vz

    registry = _registry()
    names = _array_names(source)
    skip = sorted(names - set(variables) - set(LOADABLE))
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        ds = vz.open_virtual_dataset(
            source,
            registry=registry,
            parser=vz.parsers.ZarrParser(skip_variables=skip),
            loadable_variables=[name for name in LOADABLE if name in names],
        )
    ds = ds.vz.rename_paths(_to_http)
    for name in LOWEST_LEVEL_ONLY:
        if name in ds:
            ds[name].attrs["vertical_coverage"] = LOWEST_LEVEL_NOTE
    ds.attrs.update(STORE_ATTRS)
    ds.attrs["vertical_coverage_note"] = (
        f"{', '.join(LOWEST_LEVEL_ONLY)}: {LOWEST_LEVEL_NOTE.split(': ', 1)[1]}"
    )
    ds.attrs["virtual_source"] = source
    return ds


def _array_names(source: str) -> set[str]:
    """Names of the arrays in the source group (from its consolidated metadata)."""
    import json

    store, path = _registry().resolve(f"{source}/.zmetadata")
    raw = bytes(store.get(path).bytes())
    return {key.split("/")[0] for key in json.loads(raw)["metadata"] if "/" in key}


def is_written(repo) -> bool:
    """Whether the references are already committed to ``repo``."""
    import zarr

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    except (FileNotFoundError, KeyError, ValueError, zarr.errors.GroupNotFoundError):
        return False
    return "T2" in root


class Conus404Provider(BaseProvider):
    """CONUS404 hourly references, one unpartitioned write."""

    name = "conus404-virtual"
    append_dim = "time"
    store_prefix = STORE_PREFIX
    guard_memory = False
    names_in_writer = True
    #: Prefix the references point into.
    virtual_bucket = HTTP_BUCKET
    source = SOURCE_ZARR
    #: When the source was listed; set by :meth:`process`.
    listed_at: datetime.datetime | None = None

    def get_icechunk_repo(self):
        """Open or create the store with the OSN HTTPS prefix as a virtual container."""
        if self._repo is None:
            self._repo = open_virtual_repo(
                self.store_prefix,
                virtual_buckets=[self.virtual_bucket],
                split_size=SPLIT_CHUNKS,
                split_dim="time",
                config=self.config,
            )
        return self._repo

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Everything requested until the references exist."""
        return [] if is_written(self.get_icechunk_repo()) else list(desired)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The source Zarr; nothing is downloaded."""
        return [self.source]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The variables as virtual references.

        The time of listing is kept as the references' checksum (see :meth:`write_to_icechunk`).
        """
        # One second on, as the references' checksum has whole-second resolution.
        self.listed_at = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(
            seconds=1
        )
        return source_dataset(source=input_files[0])

    def write_to_icechunk(self, repo, processed: xr.Dataset) -> bool:
        """Write the references in one commit, rebasing and retrying on conflicts.

        Every reference carries the time the source was listed as its checksum, so a source
        chunk replaced after that fails to read (``StorageError``) instead of returning new
        bytes under old metadata.
        """
        import icechunk

        if self.listed_at is None:
            raise RuntimeError(
                f"{self.name}: write_to_icechunk needs the listing time that process() records; "
                "without it the references would carry no stale-source checksum"
            )
        for attempt in range(1, COMMIT_ATTEMPTS + 1):
            if is_written(repo):
                logger.info(f"{self.name}: references already in the store")
                return False
            session = repo.writable_session("main")
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                processed.vz.to_icechunk(session.store, last_updated_at=self.listed_at)
            try:
                session.commit(
                    f"{self.name}: references to {self.source}",
                    rebase_with=icechunk.ConflictDetector(),
                )
            except (icechunk.ConflictError, icechunk.RebaseFailedError) as exc:
                if attempt == COMMIT_ATTEMPTS:
                    raise
                logger.warning(f"{self.name}: commit conflicted ({exc}); retrying")
                time.sleep(2**attempt)
                continue
            logger.info(f"{self.name}: wrote references to {self.store_path}")
            return True
        return False


def open_conus404(repo=None) -> xr.Dataset:
    """The store, lazily (reads go straight to the OSN chunks)."""
    if repo is None:
        repo = open_virtual_repo(STORE_PREFIX, virtual_buckets=[HTTP_BUCKET], create=False)
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False)


__all__ = ["Conus404Provider", "open_conus404", "source_dataset", "VARIABLES"]
