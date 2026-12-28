"""Virtual Icechunk store over NOAA's AORC v1.1 1 km hourly analysis.

NOAA's Office of Water Prediction publishes the Analysis of Record for Calibration (AORC)
version 1.1, a 30 arc second (about 800 m) hourly record of eight near-surface fields over
the contiguous United States (1979 onward), as one Zarr (v2) store per year in the AWS Open
Data bucket ``s3://noaa-nws-aorc-v1-1-1km`` (us-east-1, anonymous). This module references
those Zarr chunks without copying them: every year is a group ``<year>`` of the store holding
the eight variables as Icechunk virtual chunk references (one reference per source chunk, 144
hours x 128 x 256) plus materialised ``time``, ``latitude`` and ``longitude``.

Years are groups rather than one array because a year is not a whole number of 144 hour
chunks, so years cannot share a chunk grid. ``open_aorc(year)`` opens one group;
``xr.open_datatree`` over the store gives them all.

Regeneration: the AORC announcement of 2 April 2026 says 0.04 % of rows had been wrongly
masked and that the Zarr files were being regenerated. A reference points at an object, so a
year that is regenerated later would leave stale references. Only years whose Zarr objects
carry the March 2026 regeneration date are therefore referenced (:data:`REGENERATED_YEARS`);
1979-2009 and 2024 follow once NOAA has regenerated them.

Variables keep NOAA's packing (int16 with ``scale_factor`` 0.1 and ``_FillValue`` -32767 in
the array attributes, which xarray decodes): APCP_surface (kg m-2), TMP_2maboveground (K),
SPFH_2maboveground (kg kg-1), PRES_surface (Pa), DLWRF_surface and DSWRF_surface (W m-2),
UGRD_10maboveground and VGRD_10maboveground (m s-1).

Licence: NOAA Open Data Dissemination data are open to the public ("can be used as
desired"); NOAA requests attribution and that modified data not be presented as original.
Cite Fall et al. (2023), https://doi.org/10.1111/1752-1688.13143.
"""

from __future__ import annotations

import pathlib
import time
import warnings
from typing import List

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

BUCKET = "noaa-nws-aorc-v1-1-1km"
SOURCE_REGION = "us-east-1"
FIRST_YEAR = 1979
COMMIT_ATTEMPTS = 5
#: Years whose Zarr objects carry the March 2026 regeneration (checked 2026-12-27).
REGENERATED_YEARS = (*range(2010, 2024), 2025)
VARIABLES = (
    "APCP_surface",
    "DLWRF_surface",
    "DSWRF_surface",
    "PRES_surface",
    "SPFH_2maboveground",
    "TMP_2maboveground",
    "UGRD_10maboveground",
    "VGRD_10maboveground",
)
CITATION = (
    "Fall, G. M., Kitzmiller, D. H., Pavlovic, S., Zhang, Z., Patrick, N., St. Laurent, M., "
    "Trypaluk, C., Wu, W. & Miller, D. (2023). The Office of Water Prediction's Analysis of "
    "Record for Calibration, Version 1.1: Dataset description and precipitation evaluation. "
    "JAWRA, https://doi.org/10.1111/1752-1688.13143. NOAA Office of Water Prediction, "
    "AORC v1.1 via the NOAA Open Data Dissemination program."
)
STORE_ATTRS = {
    "title": "NOAA AORC v1.1 1 km hourly analysis (virtual references)",
    "source": "NOAA Office of Water Prediction AORC v1.1, s3://noaa-nws-aorc-v1-1-1km",
    "source_url": "https://registry.opendata.aws/noaa-nws-aorc/",
    "license": "NOAA Open Data Dissemination: open to the public, attribution requested; "
    "do not imply NOAA endorsement or present modified data as original",
    "attribution": CITATION,
    "layout": "one group per year, <year>; variables are virtual references into the source Zarr",
}


def year_url(year: int) -> str:
    """The source Zarr of one year."""
    return f"s3://{BUCKET}/{year}.zarr"


def _source_group(year: int):
    """The year's source Zarr (v2) opened anonymously for the small coordinate arrays."""
    import zarr

    return zarr.open_group(
        year_url(year),
        mode="r",
        zarr_format=2,
        storage_options={"anon": True, "client_kwargs": {"region_name": SOURCE_REGION}},
    )


def _registry():
    from obstore.store import S3Store
    from virtualizarr.registry import ObjectStoreRegistry

    store = S3Store(BUCKET, region=SOURCE_REGION, skip_signature=True)
    return ObjectStoreRegistry({f"s3://{BUCKET}": store})


#: Manifest split size, counted in chunks (not time steps): 144 * 64 chunks is far above the
#: ~61 chunks of a year, so each variable of a year stays one manifest.
MANIFEST_SPLIT_CHUNKS = 144 * 64
#: Attributes of a year group that identify the source object its references were made from.
FINGERPRINT_KEYS = ("source_zmetadata_etag", "source_zmetadata_last_modified")


def source_fingerprint(year: int) -> dict[str, str]:
    """ETag and last-modified time of the year's ``.zmetadata`` object.

    NOAA rewrites ``.zmetadata`` whenever it regenerates a year's Zarr, so a change in either
    value means the references of that year point into replaced objects.
    """
    store, path = _registry().resolve(f"{year_url(year)}/.zmetadata")
    head = store.head(path)
    return {
        "source_zmetadata_etag": str(head["e_tag"]),
        "source_zmetadata_last_modified": pd.Timestamp(head["last_modified"]).isoformat(),
    }


def verify_years(repo=None) -> list[int]:
    """Years whose source Zarr changed since their references were written.

    Compares the fingerprint recorded in each group's attributes with the bucket now. A year
    in the result must be re-referenced (into a new store) before it is trusted.
    """
    import zarr

    repo = repo if repo is not None else AorcProvider().get_icechunk_repo()
    root = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    changed = []
    for year in sorted(stored_years(repo)):
        recorded = {k: root[str(year)].attrs.get(k) for k in FINGERPRINT_KEYS}
        if recorded != source_fingerprint(year):
            changed.append(year)
    return changed


def record_missing_fingerprints(repo=None) -> list[int]:
    """Add the source fingerprint to groups written before it was recorded.

    Only valid while the source is unchanged since the group was written, which the caller
    must know. One commit; returns the years updated.
    """
    import zarr

    repo = repo if repo is not None else AorcProvider().get_icechunk_repo()
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a", zarr_format=3)
    done = []
    for year in sorted(stored_years(repo)):
        if "source_zmetadata_etag" not in root[str(year)].attrs:
            root[str(year)].attrs.update(source_fingerprint(year))
            done.append(year)
    if done:
        session.commit(f"aorc-1km: record source fingerprints for {done}")
    return done


def year_dataset(year: int) -> xr.Dataset:
    """One year as virtual references plus materialised coordinates.

    ``virtualizarr``'s own opener cannot be used: it decodes the coordinates through xarray,
    which rejects the float ``_FillValue`` on AORC's float64 ``time``/``latitude``/``longitude``.
    The manifests come straight from the Zarr parser instead.
    """
    import virtualizarr as vz

    url = year_url(year)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        manifests = vz.parsers.ZarrParser()(url, _registry())._group
    source = _source_group(year)
    seconds = np.asarray(source["time"][:], dtype="float64")
    time = (seconds.astype("int64").astype("datetime64[s]")).astype("datetime64[ns]")
    coords = {
        "time": ("time", time, {"long_name": "time", "standard_name": "time"}),
        "latitude": ("latitude", np.asarray(source["latitude"][:]), {"units": "degrees_north"}),
        "longitude": ("longitude", np.asarray(source["longitude"][:]), {"units": "degrees_east"}),
    }
    data = {}
    for name in VARIABLES:
        array = manifests.arrays[name]
        attrs = {k: v for k, v in array.metadata.attributes.items() if k != "_ARRAY_DIMENSIONS"}
        data[name] = xr.Variable(array.metadata.dimension_names, array, attrs)
    ds = xr.Dataset(data, coords=coords)
    ds.attrs = {**STORE_ATTRS, "year": year, "virtual_source": url, **source_fingerprint(year)}
    return ds


def stored_years(repo) -> set[int]:
    """Years that already have a committed group in ``repo``."""
    import zarr

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    except (FileNotFoundError, KeyError, ValueError, zarr.errors.GroupNotFoundError):
        return set()
    return {int(name) for name in root.group_keys() if name.isdigit()}


class AorcProvider(BaseProvider):
    """AORC v1.1 virtual references, one year (group) per partition."""

    name = "aorc-1km"
    append_dim = "time"
    store_prefix = "bkr/obs/hydrology/aorc_1km.icechunk"
    guard_memory = False
    names_in_writer = True
    #: Bucket prefix the references point into.
    virtual_bucket = f"s3://{BUCKET}"

    def get_icechunk_repo(self):
        """Open or create the store with the anonymous AORC bucket as a virtual container."""
        if self._repo is None:
            self._repo = open_virtual_repo(
                self.store_prefix,
                virtual_buckets=[self.virtual_bucket],
                split_size=MANIFEST_SPLIT_CHUNKS,
                split_dim="time",
                source_region=SOURCE_REGION,
                config=self.config,
            )
        return self._repo

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """The requested years not yet written."""
        done = stored_years(self.get_icechunk_repo())
        return [it for it in desired if pd.Timestamp(it).year not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The source Zarr of the year; nothing is downloaded."""
        year = pd.Timestamp(it).year
        if year not in REGENERATED_YEARS:
            raise ValueError(
                f"{self.name}: {year} is not a regenerated AORC year ({REGENERATED_YEARS[0]}-"
                f"{REGENERATED_YEARS[-1]} except 2024); references to it would go stale"
            )
        return [year_url(year)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The year's virtual dataset."""
        return year_dataset(pd.Timestamp(it).year)

    def write_to_icechunk(self, repo, processed: xr.Dataset) -> bool:
        """Write the year as its own group in one commit, retrying on commit conflicts.

        Years are disjoint groups, so a concurrent writer's commit can always be rebased
        over; the already-written check is repeated on every attempt.
        """
        import icechunk

        year = int(processed.attrs["year"])
        for attempt in range(1, COMMIT_ATTEMPTS + 1):
            if year in stored_years(repo):
                logger.info(f"{self.name}: {year} already in the store")
                return False
            session = repo.writable_session("main")
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                processed.vz.to_icechunk(session.store, group=str(year), mode="w")
            try:
                session.commit(f"{self.name}: {year}", rebase_with=icechunk.ConflictDetector())
            except (icechunk.ConflictError, icechunk.RebaseFailedError) as exc:
                if attempt == COMMIT_ATTEMPTS:
                    raise
                logger.warning(f"{self.name}: commit of {year} conflicted ({exc}); retrying")
                time.sleep(2**attempt)
                continue
            logger.info(f"{self.name}: wrote {year}")
            return True
        return False


def open_aorc(year: int, repo=None) -> xr.Dataset:
    """One year of the store, lazily (reads go straight to NOAA's chunks)."""
    if repo is None:
        repo = open_virtual_repo(
            AorcProvider.store_prefix,
            virtual_buckets=[f"s3://{BUCKET}"],
            source_region=SOURCE_REGION,
            create=False,
        )
    return xr.open_zarr(repo.readonly_session("main").store, group=str(year), consolidated=False)


__all__ = ["AorcProvider", "open_aorc", "year_dataset", "REGENERATED_YEARS"]
