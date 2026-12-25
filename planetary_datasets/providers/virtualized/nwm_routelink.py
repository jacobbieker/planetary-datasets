"""NWM v3.0 CONUS reach geometry, referenced in place from the NOAA retrospective bucket.

``bkr/obs/hydrology/nwm_routelink.icechunk`` holds chunk references into the time-independent
variables of ``s3://noaa-nwm-retrospective-3-0-pds/CONUS/zarr/chrtout.zarr``: the reach
index ``feature_id`` (NHDPlus v2 ComID), ``latitude``, ``longitude``, ``elevation``, stream
``order`` and the USGS/NHD ``gage_id`` per reach. These are the RouteLink fields the
retrospective publishes; the RouteLink file itself (reach length, ``link``, ``to``, channel
parameters) is not hosted in that bucket. The store never copies a chunk: reading it fetches
the NOAA objects, anonymously.

The store is one static snapshot: partition once, nothing is appended.

Source: https://registry.opendata.aws/nwm-archive/
Licence: NOAA Open Data Dissemination, "NOAA data disseminated through NODD are open to the
public and can be used as desired." NOAA requests attribution for unaltered NOAA data.
"""

from __future__ import annotations

import pathlib
import warnings
from typing import List

import icechunk
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.providers.virtualized.virtual_repo import committed_times, open_virtual_repo

SOURCE = "s3://noaa-nwm-retrospective-3-0-pds/CONUS/zarr/chrtout.zarr"
SOURCE_BUCKET = "s3://noaa-nwm-retrospective-3-0-pds"
SOURCE_REGION = "us-east-1"
#: The variables of the source that do not depend on time.
STATIC_VARIABLES = ("feature_id", "latitude", "longitude", "elevation", "order", "gage_id")
LICENCE = (
    "NOAA data disseminated through NODD are open to the public and can be used as desired. "
    "NOAA requests attribution for the use or dissemination of unaltered NOAA data; it is not "
    "permissible to state or imply endorsement by or affiliation with NOAA."
)
STORE_ATTRS = {
    "title": "NOAA National Water Model v3.0 CONUS reach geometry (channel network points)",
    "source": "NOAA Office of Water Prediction, NWM Retrospective 3.0 (WRF-Hydro v5.3.0-alpha1)",
    "source_url": SOURCE,
    "nwm_version": "3.0",
    "license": LICENCE,
    "license_url": "https://registry.opendata.aws/nwm-archive/",
    "attribution": "NOAA National Water Model Retrospective Dataset, version 3.0",
    "note": (
        "Chunk references into the source Zarr; no data is copied. feature_id is the NHDPlus v2 "
        "ComID; gage_id is blank where a reach has no gauge. Reach length, link and to are in "
        "the RouteLink parameter file, which the source bucket does not carry."
    ),
}


def _registry():
    """An object store registry able to read the source bucket anonymously."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import S3Store

    store = S3Store("noaa-nwm-retrospective-3-0-pds", region=SOURCE_REGION, skip_signature=True)
    return ObjectStoreRegistry({SOURCE_BUCKET: store})


def static_reaches(vds: xr.Dataset) -> xr.Dataset:
    """``vds`` cut to the time-independent reach variables, with the store's attributes."""
    missing = [v for v in STATIC_VARIABLES if v not in vds.variables]
    if missing:
        raise ValueError(f"source lacks reach variables {missing}")
    out = vds[[v for v in STATIC_VARIABLES if v != "feature_id"]]
    out = out.drop_vars([c for c in out.coords if c not in STATIC_VARIABLES])
    out.attrs = dict(STORE_ATTRS)
    return out


class NwmRouteLinkProvider(BaseProvider):
    """The NWM v3.0 CONUS reach table as references; a single snapshot partition."""

    name = "nwm_routelink"
    append_dim = "feature_id"
    store_prefix = "bkr/obs/hydrology/nwm_routelink.icechunk"
    guard_memory = False

    def __init__(self, config=None, source: str = SOURCE):
        """Build the provider; ``source`` is the chrtout Zarr to reference."""
        super().__init__(config=config)
        self.source = source

    def get_icechunk_repo(self) -> icechunk.Repository:
        """The store, with the source bucket as an anonymous virtual chunk container."""
        if self._repo is None:
            self._repo = open_virtual_repo(
                self.store_prefix,
                virtual_buckets=SOURCE_BUCKET,
                split_dim="feature_id",
                split_size=1,
                source_region=SOURCE_REGION,
                config=self.config,
            )
        return self._repo

    def missing_timesteps(self, desired: pd.DatetimeIndex) -> List[pd.Timestamp]:
        """The partition, unless the snapshot is already committed."""
        if len(committed_times(self.get_icechunk_repo(), dim="feature_id")):
            return []
        return list(desired)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The source Zarr's URL; there is nothing to download."""
        return [self.source]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The reach variables as virtual references (metadata reads only)."""
        import virtualizarr as vz

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            vds = vz.open_virtual_dataset(
                input_files[0],
                registry=_registry(),
                parser=vz.parsers.ZarrParser(),
                loadable_variables=["feature_id"],
            )
        out = static_reaches(vds)
        logger.info(f"{self.name}: {out.sizes['feature_id']} reaches")
        return out

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Write the snapshot in one commit; a store that already has one is left alone."""
        if len(committed_times(repo, dim="feature_id")):
            logger.info(f"{self.name}: snapshot already in the store")
            return False
        session = repo.writable_session("main")
        processed.vz.to_icechunk(session.store)
        session.commit(f"{self.name}: snapshot of {processed.sizes['feature_id']} reaches")
        return True
