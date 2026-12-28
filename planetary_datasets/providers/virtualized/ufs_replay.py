"""Virtual Icechunk store over the NOAA PSL UFS GEFSv13 Replay (0.25 degree, 3-hourly).

``gs://noaa-ufs-gefsv13replay/ufs-hr1/0.25-degree/03h-freq/zarr/fv3.zarr`` (anonymous) is the
GEFSv13 replay of the coupled UFS (HR1) towards ERA5 and ORAS5: 87,020 three-hourly steps
(1993-12-31 18Z to 2023-10-13 03Z) on the 768 x 1536 Gaussian-like 0.25 degree grid, one Zarr
(v2) chunk per time step (and per level). This module references the chunks of the
two-dimensional (surface, near-surface and soil) fields without copying them: each variable
is a set of Icechunk virtual chunk references into the bucket, with ``time``, ``cftime``,
``ftime``, the grid coordinates and ``pfull`` materialised.

The 127-level fields (``tmp``, ``ugrd``, ``vgrd``, ``spfh``, ``clwmr``, ...) are not referenced:
one chunk per level and step would be 11 million references per variable. They stay readable
from the source Zarr, and a level subset can be added as its own store later.

Source: https://psl.noaa.gov/data/ufs_replay/ ; NOAA Open Data Dissemination program.

Licence: CC BY 4.0 (stated in the Zarr's own attributes). Cite: NOAA, 2024: The Global Ensemble
Forecast System (version 13) Replay dataset. NOAA Open Data Dissemination Program,
https://psl.noaa.gov/data/ufs_replay/.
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

BUCKET = "noaa-ufs-gefsv13replay"
SOURCE_ZARR = f"gs://{BUCKET}/ufs-hr1/0.25-degree/03h-freq/zarr/fv3.zarr"
#: Prefix the references point at (anonymous Google Cloud Storage).
GCS_BUCKET = f"gs://{BUCKET}/"
STORE_PREFIX = "bkr/ifs/virtualized/ufs_replay_gefsv13.icechunk"
START = pd.Timestamp("1993-12-31")
COMMIT_ATTEMPTS = 5
#: Manifest split along ``time``, counted in chunks (one chunk per three-hourly step): 2,920
#: steps is one year, giving about 30 manifests per variable.
SPLIT_CHUNKS = 2920

#: Variables referenced (the others of the 162 arrays stay in the source Zarr).
VARIABLES = (
    "tmp2m spfh2m ugrd10m vgrd10m pressfc prate_ave tprcp pwat hpbl tmpsfc tisfc icec "
    "snod weasd snowc_ave cnwat tsnowp tmax_max2m tmin_min2m "
    "soilw1 soilw2 soilw3 soilw4 soilt1 soilt2 soilt3 soilt4 soilm soill1 soill2 soill3 soill4 "
    "dswrf_ave uswrf_ave dlwrf_ave ulwrf_ave dswrf_avetoa uswrf_avetoa ulwrf_avetoa "
    "lhtfl_ave shtfl_ave gflux_ave "
    "tcdc_aveclm tcdc_avelcl tcdc_avemcl tcdc_avehcl land lfrac hgtsfc orog"
).split()
#: Coordinates read into memory (small) rather than referenced.
LOADABLE = "grid_xt grid_yt pfull".split()
#: Time coordinates read straight from the source and attached afterwards: the source holds a
#: stray object one past their last chunk (``time/4`` of four chunks), which the reference
#: parser rejects.
TIME_COORDINATES = "time cftime ftime".split()
#: ``ftime`` is described by the source as "time passed since forecast initialization" in hours,
#: but it holds -6 (even steps) and -3 (odd steps) only, 43,510 of each over all 87,020 steps
#: (checked 2026-12-27), not a lead time from 0. It is kept unchanged.
FTIME_NOTE = (
    "source quirk, kept as is: takes only -6 (even steps) and -3 (odd steps) hours, "
    "not a lead time from 0; do not use as a forecast lead"
)
CITATION = (
    "NOAA, 2024: The Global Ensemble Forecast System (version 13) Replay dataset. NOAA Open "
    "Data Dissemination Program, https://psl.noaa.gov/data/ufs_replay/."
)
STORE_ATTRS = {
    "title": "NOAA UFS GEFSv13 Replay 0.25 degree 3-hourly, 2-D fields (virtual references)",
    "source": f"NOAA PSL UFS GEFSv13 Replay, {SOURCE_ZARR}",
    "source_url": "https://psl.noaa.gov/data/ufs_replay/",
    "license": "CC BY 4.0 (as stated in the source Zarr); cite NOAA 2024, GEFSv13 Replay dataset",
    "attribution": CITATION,
    "ftime_note": FTIME_NOTE,
}


def _registry():
    from obstore.store import GCSStore
    from virtualizarr.registry import ObjectStoreRegistry

    return ObjectStoreRegistry({f"gs://{BUCKET}": GCSStore(BUCKET, skip_signature=True)})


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
    ds = ds.assign_coords(_time_coordinates(registry, source, names))
    if "ftime" in ds.coords:
        ds["ftime"].attrs["source_note"] = FTIME_NOTE
    ds.attrs.update(STORE_ATTRS)
    ds.attrs["virtual_source"] = source
    return ds


def _time_coordinates(registry, source: str, names: set[str]) -> dict[str, xr.Variable]:
    """The time coordinates of the source, decoded, read through the registry's store."""
    import zarr
    from zarr.storage import ObjectStore

    store, path = registry.resolve(source)
    group = zarr.open_group(ObjectStore(store, read_only=True), path=path, mode="r", zarr_format=2)
    raw = {}
    for name in TIME_COORDINATES:
        if name in names:
            attrs = {k: v for k, v in group[name].attrs.items() if k != "_ARRAY_DIMENSIONS"}
            raw[name] = xr.Variable(("time",), group[name][:], attrs)
    decoded = xr.decode_cf(xr.Dataset(coords=raw))
    return {name: decoded[name].variable for name in raw}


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
    return "tmp2m" in root


class UfsReplayProvider(BaseProvider):
    """GEFSv13 Replay references, one unpartitioned write."""

    name = "ufs-replay-virtual"
    append_dim = "time"
    store_prefix = STORE_PREFIX
    guard_memory = False
    names_in_writer = True
    #: Prefix the references point into.
    virtual_bucket = GCS_BUCKET
    source = SOURCE_ZARR
    #: When the source was listed; set by :meth:`process`.
    listed_at: datetime.datetime | None = None

    def get_icechunk_repo(self):
        """Open or create the store with the anonymous GCS bucket as a virtual container."""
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


def open_ufs_replay(repo=None) -> xr.Dataset:
    """The store, lazily (reads go straight to NOAA's chunks)."""
    if repo is None:
        repo = open_virtual_repo(STORE_PREFIX, virtual_buckets=[GCS_BUCKET], create=False)
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False)


__all__ = ["UfsReplayProvider", "open_ufs_replay", "source_dataset", "VARIABLES"]
