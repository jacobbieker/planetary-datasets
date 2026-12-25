"""NWM v3.0 CONUS reach geometry, referenced in place from the NOAA retrospective bucket.

``bkr/obs/hydrology/nwm_routelink.icechunk`` holds chunk references into the time-independent
variables of ``s3://noaa-nwm-retrospective-3-0-pds/CONUS/zarr/chrtout.zarr``: the reach
index ``feature_id`` (NHDPlus v2 ComID), ``latitude``, ``longitude``, ``elevation``, stream
``order`` and the USGS/NHD ``gage_id`` per reach. These are the RouteLink fields the
retrospective publishes; the RouteLink file itself (reach length, ``link``, ``to``, channel
parameters) is not hosted in that bucket. The store never copies a chunk: reading it fetches
the NOAA objects, anonymously.

The same store also holds the RouteLink file itself, copied, as group ``routelink``: reach
``Length``, ``link``/``from``/``to`` topology, ``gages`` and the channel parameters. NCO keeps
only the current operational release at its URL, so references to it would break; the file's
sha256, size and release are in the group's attrs.

The store is one static snapshot: partition once, nothing is appended. Each part is written
once, in its own commit, and a part already present is left alone.

Source: https://registry.opendata.aws/nwm-archive/
Licence: NOAA Open Data Dissemination, "NOAA data disseminated through NODD are open to the
public and can be used as desired." NOAA requests attribution for unaltered NOAA data.
"""

from __future__ import annotations

import hashlib
import pathlib
import urllib.request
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
ROUTELINK_RELEASE = "nwm.v3.1.7"
ROUTELINK_URL = (
    f"https://www.nco.ncep.noaa.gov/pmb/codes/nwprod/{ROUTELINK_RELEASE}/parm/domain/"
    "RouteLink_CONUS.nc"
)
ROUTELINK_GROUP = "routelink"
USER_AGENT = "planetary-datasets (nwm-routelink)"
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


def download_routelink(url: str, path: pathlib.Path) -> tuple[str, int]:
    """Download ``url`` to ``path``; return its sha256 and size in bytes."""
    digest = hashlib.sha256()
    size = 0
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=120) as response, open(path, "wb") as out:
        while block := response.read(1 << 20):
            out.write(block)
            digest.update(block)
            size += len(block)
    expected = response.headers.get("Content-Length")
    if expected is not None and int(expected) != size:
        raise OSError(f"{url}: got {size} bytes of {expected}")
    return digest.hexdigest(), size


def routelink_dataset(path: pathlib.Path, url: str, sha256: str, size: int) -> xr.Dataset:
    """The RouteLink netCDF at ``path`` as stored (undecoded), tagged with where it came from."""
    ds = xr.open_dataset(path, decode_cf=False, mask_and_scale=False).load()
    ds.attrs.update(
        source_url=url,
        nwm_release=url.split("/nwprod/")[1].split("/")[0],
        source_sha256=sha256,
        source_size_bytes=size,
        license=LICENCE,
        note="Copy of the file as downloaded; NCO keeps only the current release at this URL.",
    )
    return ds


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

    @staticmethod
    def has_routelink(repo: icechunk.Repository) -> bool:
        """Whether the ``routelink`` group is committed."""
        import zarr

        try:
            root = zarr.open_group(repo.readonly_session("main").store, mode="r")
        except Exception:  # noqa: BLE001 - an empty store has no root group
            return False
        return ROUTELINK_GROUP in root

    def missing_timesteps(self, desired: pd.DatetimeIndex) -> List[pd.Timestamp]:
        """The partition, unless both the reference snapshot and the copy are committed."""
        repo = self.get_icechunk_repo()
        if len(committed_times(repo, dim="feature_id")) and self.has_routelink(repo):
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
        """The reach variables as virtual references (metadata reads only).

        The RouteLink copy, when the store lacks it, rides on ``self.routelink``.
        """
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
        self.routelink = None
        if not self.has_routelink(self.get_icechunk_repo()):
            path = pathlib.Path(temp_dir or ".") / "RouteLink_CONUS.nc"
            sha256, size = download_routelink(ROUTELINK_URL, path)
            self.routelink = routelink_dataset(path, ROUTELINK_URL, sha256, size)
        logger.info(f"{self.name}: {out.sizes['feature_id']} reaches")
        return out

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Commit each missing part once: the references at the root, the copy as a group."""
        wrote = False
        if not len(committed_times(repo, dim="feature_id")):
            session = repo.writable_session("main")
            processed.vz.to_icechunk(session.store)
            session.commit(f"{self.name}: snapshot of {processed.sizes['feature_id']} reaches")
            wrote = True
        if self.routelink is not None and not self.has_routelink(repo):
            session = repo.writable_session("main")
            self.routelink.to_zarr(
                session.store,
                group=ROUTELINK_GROUP,
                mode="w-",
                consolidated=False,
                encoding={
                    v: {"chunks": (1 << 20,) + self.routelink[v].shape[1:]}
                    for v in self.routelink.data_vars
                    if self.routelink[v].ndim
                },
            )
            session.commit(f"{self.name}: RouteLink copy ({self.routelink.attrs['nwm_release']})")
            wrote = True
        if not wrote:
            logger.info(f"{self.name}: nothing to add")
        return wrote
