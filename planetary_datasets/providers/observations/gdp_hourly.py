"""NOAA Global Drifter Program hourly drifter data, as a virtual store over the AWS copy.

The GDP hourly product (Elipot et al., https://doi.org/10.25921/x46c-3620) is the
delayed-mode, quality-controlled record of every GDP surface drifter at hourly
resolution: positions, velocities and SST with their uncertainties, 1987 to the end of
the release. NOAA publishes each release on the Open Data bucket
``s3://noaa-oar-hourly-gdp-pds/latest/`` as NetCDF (``gdp-v2.01.1.nc``, 15.8 GB),
parquet (8.2 GB) and a consolidated Zarr v2 store (``gdp-v2.01.1.zarr``). Release
2.01.1 runs from 1987-10-02 to 2022-10-31: 19,396 trajectories, 197 million hours.

Why virtual. The Zarr copy is already analysis-ready and already in the layout wanted
for a drifter archive: the CF contiguous ragged array, one ``obs`` row per drifter-hour
grouped by trajectory, and one ``traj`` row per drifter with ``rowsize`` giving its
length. Copying it would duplicate 16 GB to change nothing, and the archive is a static
release, not a stream. The store therefore holds Icechunk *virtual references* to the
Zarr's chunks (blosc-lz4, 385,186 rows each), read in place from us-east-1 with
anonymous credentials, so it costs a few megabytes and builds in minutes. A release
that NOAA later rewrote would fail to read (each reference carries the time it was
made) rather than return different data.

What is added. Readers want a time window, and the ``obs`` axis is ordered by drifter,
not time. Six small arrays on ``traj`` are therefore written natively next to the
references, computed once from the data:

* ``traj_obs_start``: first row of the trajectory on ``obs`` (the cumulative ``rowsize``);
* ``traj_time_min`` / ``traj_time_max``: the trajectory's first and last observed time;
* ``traj_lat_min`` / ``traj_lat_max`` / ``traj_lon_min`` / ``traj_lon_max``: its extent.

:func:`open_gdp_hourly` picks the trajectories that can hold a time and box from these,
then reads only their rows, which is how ``traj`` replaces the ``day`` index of the
other observation stores. Every upstream variable keeps its name, dtype and attributes.

Releases. One store per product, one release in it at a time: :func:`latest_version`
lists ``latest/`` for the newest ``gdp-v*.zarr``, and a release not yet in the store's
ledger replaces the previous one in a single commit (the old release stays readable in
Icechunk's history). The data are public domain (U.S. Government work); NOAA asks that
the dataset DOI be cited.
"""

from __future__ import annotations

import pathlib
import re
import warnings
from typing import Iterable, List

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.multidim import LEDGER_ATTR
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc
from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

BUCKET = "noaa-oar-hourly-gdp-pds"
PREFIX = "latest"
SOURCE_CONTAINER = f"s3://{BUCKET}/"
SOURCE_REGION = "us-east-1"
STORE_PREFIX = "bkr/obs/gdp_hourly.icechunk"
#: The release this was built and checked against.
KNOWN_VERSION = "2.01.1"
#: Partition timestamp of the one-shot asset; the release, not the time, is what counts.
PARTITION = pd.Timestamp("1987-10-02")
VERSION_RE = re.compile(r"gdp-v(\d+(?:\.\d+)*)\.zarr/?$")
#: Store attribute holding the release written.
VERSION_ATTR = "gdp_version"
#: Rows of ``obs`` per manifest split. The source has ~512 chunks per variable on
#: ``obs``; this keeps each array's references in one manifest.
SPLIT_CHUNKS = 1024

INDEX_ATTRS = {
    "traj_obs_start": {"long_name": "first row of this trajectory on the obs dimension"},
    "traj_time_min": {"long_name": "first observation time of this trajectory, UTC"},
    "traj_time_max": {"long_name": "last observation time of this trajectory, UTC"},
    "traj_lat_min": {"long_name": "southernmost latitude of this trajectory"},
    "traj_lat_max": {"long_name": "northernmost latitude of this trajectory"},
    "traj_lon_min": {"long_name": "westernmost longitude of this trajectory"},
    "traj_lon_max": {"long_name": "easternmost longitude of this trajectory"},
}
for _name in ("traj_lat_min", "traj_lat_max"):
    INDEX_ATTRS[_name]["units"] = "degrees_north"
for _name in ("traj_lon_min", "traj_lon_max"):
    INDEX_ATTRS[_name]["units"] = "degrees_east"

STORE_ATTRS = {
    "license": "Public domain (U.S. Government work); cite doi:10.25921/x46c-3620.",
    "virtual_source": f"{SOURCE_CONTAINER}{PREFIX}/",
    "layout": (
        "CF contiguous ragged array: obs rows grouped by trajectory, rowsize per traj; "
        "traj_obs_start and the traj_* extents index it"
    ),
}


def zarr_url(version: str) -> str:
    """The Zarr copy of ``version`` on the bucket."""
    return f"s3://{BUCKET}/{PREFIX}/gdp-v{version}.zarr"


def _version_key(version: str) -> tuple[int, ...]:
    return tuple(int(part) for part in version.split("."))


def latest_version(names: Iterable[str] | None = None) -> str:
    """The newest release with a Zarr copy under ``latest/``.

    Args:
        names: Object names to choose from; defaults to a listing of the bucket.

    Returns:
        The version, e.g. ``"2.01.1"``.

    Raises:
        FileNotFoundError: No ``gdp-v*.zarr`` was found.
    """
    if names is None:
        import s3fs

        fs = s3fs.S3FileSystem(anon=True, skip_instance_cache=True)
        names = fs.ls(f"{BUCKET}/{PREFIX}/", detail=False, refresh=True)
    versions = [m.group(1) for n in names if (m := VERSION_RE.search(n.rstrip("/")))]
    if not versions:
        raise FileNotFoundError(f"gdp_hourly: no gdp-v*.zarr under s3://{BUCKET}/{PREFIX}/")
    return max(versions, key=_version_key)


def _container_of(url: str) -> str:
    """The virtual chunk container prefix for a source URL: the bucket, or the directory."""
    if url.startswith("s3://"):
        return f"s3://{url.removeprefix('s3://').split('/', 1)[0]}/"
    if url.startswith("file://"):
        return f"file://{pathlib.Path(url.removeprefix('file://')).parent}/"
    raise ValueError(f"gdp_hourly: unsupported source {url!r}")


def _registry(url: str):
    """An object store registry able to read ``url``'s container."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore, S3Store

    if url.startswith("s3://"):
        bucket = url.removeprefix("s3://").split("/", 1)[0]
        store = S3Store(bucket, region=SOURCE_REGION, skip_signature=True)
        return ObjectStoreRegistry({f"s3://{bucket}": store})
    return ObjectStoreRegistry({"file://": LocalStore("/")})


def open_source(url: str) -> xr.Dataset:
    """The source Zarr, read directly (not virtually), with times left as numbers."""
    if url.startswith("s3://"):
        return xr.open_zarr(
            url, storage_options={"anon": True}, decode_times=False, mask_and_scale=False
        )
    return xr.open_zarr(url.removeprefix("file://"), decode_times=False, mask_and_scale=False)


def _extent(values: np.ndarray, starts: np.ndarray, counts: np.ndarray, reduce) -> np.ndarray:
    """``reduce`` (``np.fmin`` or ``np.fmax``) over each trajectory's rows; NaN if none."""
    out = np.full(starts.size, np.nan)
    has = counts > 0
    if has.any():
        out[has] = reduce.reduceat(values.astype("float64"), starts[has])
    return out


def trajectory_index(source: xr.Dataset) -> xr.Dataset:
    """The ``traj_*`` index arrays of a GDP ragged array.

    Args:
        source: The source dataset, times undecoded (see :func:`open_source`).

    Returns:
        A dataset on ``traj``: :data:`INDEX_ATTRS`' variables.

    Raises:
        ValueError: ``rowsize`` does not add up to the length of ``obs``.
    """
    counts = np.asarray(source["rowsize"].values, dtype="int64")
    if counts.sum() != source.sizes["obs"]:
        raise ValueError(
            f"gdp_hourly: rowsize sums to {counts.sum()}, but obs has {source.sizes['obs']} rows"
        )
    starts = np.concatenate([[0], np.cumsum(counts)[:-1]]).astype("int64")
    # reduceat needs in-range indices; an empty trajectory's start is masked out anyway.
    safe = np.minimum(starts, max(source.sizes["obs"] - 1, 0))
    index = {"traj_obs_start": ("traj", starts)}
    units = source["time"].attrs.get("units", "seconds since 1970-01-01 00:00:00")
    epoch, scale = _time_scale(units)
    for name, var in (("time", "time"), ("lat", "lat"), ("lon", "lon")):
        values = np.asarray(source[var].values)
        fill = source[var].attrs.get("_FillValue")
        if fill is not None:
            values = np.where(values == fill, np.nan, values)
        lo = _extent(values, safe, counts, np.fmin)
        hi = _extent(values, safe, counts, np.fmax)
        if name == "time":
            lo, hi = (epoch + _to_ns(v, scale) for v in (lo, hi))
        index[f"traj_{name}_min"] = ("traj", lo)
        index[f"traj_{name}_max"] = ("traj", hi)
    ds = xr.Dataset(index)
    for name, attrs in INDEX_ATTRS.items():
        ds[name].attrs.update(attrs)
    return ds


_SCALES = {"seconds": 10**9, "minutes": 60 * 10**9, "hours": 3600 * 10**9, "days": 86400 * 10**9}


def _time_scale(units: str) -> tuple[np.datetime64, int]:
    """Epoch and nanoseconds per unit of a CF ``<unit> since <epoch>`` string."""
    unit, _, since = units.partition(" since ")
    if unit not in _SCALES:
        raise ValueError(f"gdp_hourly: unsupported time units {units!r}")
    return np.datetime64(naive_utc(pd.Timestamp(since)), "ns"), _SCALES[unit]


def _to_ns(values: np.ndarray, scale: int) -> np.ndarray:
    """Numbers of a time unit as timedelta64[ns]; NaN becomes NaT."""
    out = np.full(values.shape, np.timedelta64("NaT", "ns"), dtype="timedelta64[ns]")
    ok = np.isfinite(values)
    out[ok] = np.round(values[ok] * scale).astype("int64").astype("timedelta64[ns]")
    return out


def stored_version(repo: icechunk.Repository) -> str | None:
    """The release in the store, or None for an empty store."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return None
    return group.attrs.get(VERSION_ATTR)


class GDPHourlyProvider(BaseProvider):
    """The newest GDP hourly release, as virtual references, in ``bkr/obs/gdp_hourly.icechunk``.

    A one-shot provider: :meth:`run_partition` writes the release once, and again only
    when a newer one appears on the bucket.

    Args:
        config: The configuration; defaults to the process-wide one.
        source: A GDP Zarr (``s3://`` or ``file://``) to reference instead of the newest
            release on the bucket.
        version: The release name to record for ``source``.
    """

    name = "gdp_hourly"
    append_dim = "obs"
    store_prefix = STORE_PREFIX
    names_in_writer = True
    #: The dataset is references: its nominal size (16 GB) is not what is held.
    guard_memory = False

    def __init__(self, config=None, source: str | None = None, version: str | None = None):
        """A provider for ``source``, or for the newest release on the bucket."""
        super().__init__(config=config)
        self._source = source
        self._version = version

    @property
    def version(self) -> str:
        """The release to write."""
        if self._version is None:
            self._version = latest_version() if self._source is None else "local"
        return self._version

    @property
    def source(self) -> str:
        """The Zarr the references point into."""
        return self._source if self._source is not None else zarr_url(self.version)

    def get_icechunk_repo(self) -> icechunk.Repository:
        """The store, with an anonymous container for the source bucket."""
        if self._repo is None:
            self._repo = open_virtual_repo(
                self.store_prefix,
                virtual_buckets=[_container_of(self.source)],
                split_size=SPLIT_CHUNKS,
                split_dim="obs",
                source_region=SOURCE_REGION,
                config=self.config,
            )
        return self._repo

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """All of ``desired`` until the store holds :attr:`version`; nothing after."""
        if stored_version(self.get_icechunk_repo()) == self.version:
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
        """The source as virtual references, plus the native ``traj_*`` index.

        Reads ``rowsize``, ``time``, ``lat`` and ``lon`` once (about 5 GB for release
        2.01.1, one variable at a time) to build the index.
        """
        import virtualizarr as vz

        url = input_files[0]
        with warnings.catch_warnings():
            # Zarr v3 has no spec yet for the fixed-width byte strings GDP uses.
            warnings.simplefilter("ignore")
            vds = vz.open_virtual_dataset(
                url, registry=_registry(url), parser=vz.parsers.ZarrParser(), loadable_variables=[]
            )
        index = trajectory_index(open_source(url))
        logger.info(
            f"{self.name}: release {self.version}: {vds.sizes['traj']} trajectories, "
            f"{vds.sizes['obs']} observations"
        )
        out = vds.assign(index.variables)
        out.attrs.update(STORE_ATTRS)
        out.attrs[VERSION_ATTR] = self.version
        out.attrs["virtual_source"] = url
        out.attrs[LEDGER_ATTR] = [self.version]
        return out

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Replace the store's contents with ``processed`` in one commit."""
        version = processed.attrs[VERSION_ATTR]
        previous = stored_version(repo)
        if previous == version:
            logger.info(f"{self.name}: release {version} is already in the store")
            return False
        session = repo.writable_session("main")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            processed.vz.to_icechunk(session.store, mode="w")
        session.commit(
            f"{self.name}: release {version}" + (f" (was {previous})" if previous else "")
        )
        logger.info(f"{self.name}: wrote release {version} to {self.store_path}")
        return True


def open_store(repo: icechunk.Repository | None = None) -> xr.Dataset:
    """The whole store, lazily: every upstream variable plus the ``traj_*`` index."""
    if repo is None:
        repo = open_virtual_repo(
            STORE_PREFIX,
            virtual_buckets=[SOURCE_CONTAINER],
            source_region=SOURCE_REGION,
            create=False,
        )
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False)


def open_gdp_hourly(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    variables: Iterable[str] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Drifter-hours between two times, optionally inside a box, with their drifters.

    Only the rows of trajectories whose time and position extents meet the request are
    read.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only rows inside ``(west, south, east, north)``, degrees east/north.
        variables: Variables on ``obs`` to return besides ``time``, ``lat`` and ``lon``;
            defaults to all of them.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``obs`` (ordered by drifter, then time) with ``traj_index``, the
        row on ``traj`` of each row's drifter, and the selected drifters' metadata on
        ``traj``.
    """
    ds = open_store(repo)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    t0, t1 = np.datetime64(start, "ns"), np.datetime64(end, "ns")
    tmin, tmax = ds["traj_time_min"].values, ds["traj_time_max"].values
    wanted = (tmax >= t0) & (tmin < t1)
    if bbox is not None:
        west, south, east, north = bbox
        wanted &= (ds["traj_lat_max"].values >= south) & (ds["traj_lat_min"].values <= north)
        wanted &= (ds["traj_lon_max"].values >= west) & (ds["traj_lon_min"].values <= east)
    trajs = np.flatnonzero(wanted)
    starts = ds["traj_obs_start"].values[trajs]
    counts = ds["rowsize"].values[trajs].astype("int64")
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(starts, counts)]
        or [np.array([], "int64")]
    )
    owner = np.repeat(np.arange(trajs.size, dtype="int64"), counts)
    obs_vars = [n for n in ds.data_vars if ds[n].dims == ("obs",)]
    names = ["time", "lat", "lon", *(obs_vars if variables is None else variables)]
    names = list(dict.fromkeys(n for n in names if n in ds.variables))
    obs = ds[names].isel(obs=rows).load()
    keep = (obs["time"].values >= t0) & (obs["time"].values < t1)
    if bbox is not None:
        lat, lon = obs["lat"].values, obs["lon"].values
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(obs=np.flatnonzero(keep)).assign(traj_index=("obs", owner[keep]))
    traj_vars = [n for n in ds.variables if ds[n].dims == ("traj",)]
    meta = ds[traj_vars].isel(traj=trajs).load()
    return xr.merge([obs, meta], combine_attrs="override")


__all__ = [
    "GDPHourlyProvider",
    "KNOWN_VERSION",
    "PARTITION",
    "STORE_PREFIX",
    "latest_version",
    "open_gdp_hourly",
    "open_store",
    "trajectory_index",
    "zarr_url",
]
