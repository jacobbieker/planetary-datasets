"""GTMBA tropical moorings (TAO/TRITON, PIRATA, RAMA) at full resolution, with QC flags.

NOAA PMEL's Global Tropical Moored Buoy Array measures surface meteorology (wind, air
temperature, humidity, rain, pressure, short- and long-wave radiation) and the upper ocean
(temperature, salinity, density, currents) at fixed sites along the equator. Its
highest-resolution open product is the OceanSITES NetCDF set (2-minute radiation, 10-minute
met and temperature, 20/30-minute or hourly currents and salinity) mirrored by NDBC, in
two forms:

* TAO (60 Pacific sites, 1996-): one file per deployment, data mode and product, OceanSITES
  format 1.3 (fill -999, flags 0 unknown, 1 good, 2 probably good, 3 questionable, 4 bad,
  5 adjusted, 9 missing)::

      https://www.ndbc.noaa.gov/data/oceansites/DATA/T0N140W/
          OS_T0N140W_DM370A-20200321_D_TEMP_10min.nc

* PIRATA (Atlantic), RAMA (Indian Ocean) and TRITON (western Pacific, JAMSTEC), 1993-:
  one file per site and product for the whole record, rewritten daily, OceanSITES
  format 1.2 from PMEL (fill 1e35, OceanSITES reference table 2 flags: 0 no QC, 1 good,
  2 probably good, 3 bad but potentially correctable, 4 bad, 5 value changed, 7 nominal,
  8 interpolated, 9 missing)::

      https://www.ndbc.noaa.gov/data/oceansites/long_timeseries/PIRATA/
          OS_0n23w_199903_D_TVM_10m.nc

Which files are read. Delayed-mode (``D``) files are the recovered, quality-controlled
record. For TAO a deployment's real-time (``R``) files are read only for products it has no
delayed-mode file for (the moorings still in the water), and each product at its finest
resolution. For the long series, the mixed-mode (``M``) hourly files carry the real-time
tail after the delayed-mode record ends (and are TRITON's only files); daily files are not
read. TAO ``MET`` files repeat the ``AIRT``, ``RH`` and ``WIND`` files and ``POS`` files
are real-time GPS fixes; neither is read.

Combining. In a month, for each site, variable and depth, a lower-priority file (TAO
real-time, then mixed-mode hourly) contributes only rows after the last row of a
higher-priority one, so a series switches once from delayed-mode to real-time data rather
than interleaving two resolutions; a repeated (time, site, variable, depth) keeps the
higher-priority, finer value.

Layout. One store (``bkr/obs/gtmba.icechunk``), flat like
:mod:`~planetary_datasets.providers.observations.openaq`, written a calendar month per
commit, with five growing dimensions:

* ``observation``: one row per value: ``time``, ``site_index``, ``variable_index``,
  ``source_index``, ``depth`` (metres, positive down; heights above the sea surface are
  negative, NaN for a variable without a vertical coordinate), ``value`` (float32, as
  published), ``qc`` (the published flag, -1 where there is none) and ``data_mode``
  (0 real-time, 1 provisional, 2 delayed-mode, 3 mixed, -1 not given). Rows are ordered by
  time, site, variable and depth within a month.
* ``site``: ``site_code`` (``0n140w``), ``array`` and nominal ``latitude``/``longitude``.
* ``variable``: ``variable_name`` (the OceanSITES name, e.g. ``TEMP``, ``PSAL``, ``UCUR``,
  ``AIRT``, ``SW``), ``units`` and ``long_name``. A name published in two units is two
  variables.
* ``source``: ``file_name``, ``array``, ``file_mode`` and ``format_version`` of the file
  each row came from, which tells the two flag conventions apart.
* ``day``: ``day_date``, ``day_start`` and ``day_count``, so :func:`open_gtmba` reads only
  the days asked for.

Files are cached under ``<data_dir>/gtmba``; a cached copy is reused for a month if it was
downloaded at least :data:`SETTLE_DAYS` after the month ended. The long series (about
10 GB) stay for the whole backfill; TAO deployment files are removed once the months
being written are :data:`TAO_WINDOW_DAYS` past their deployment's start.

GTMBA data are NOAA works distributed free of charge under the CLIVAR data policy;
TRITON is JAMSTEC's and RAMA has partner-nation contributions, distributed on the same
terms.
"""

from __future__ import annotations

import contextlib
import dataclasses
import fcntl
import pathlib
import re
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Iterable, Iterator, List, Sequence, Tuple

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one, read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

BASE_URL = "https://www.ndbc.noaa.gov/data/oceansites"
TAO_URL = f"{BASE_URL}/DATA/"
LONG_URL = f"{BASE_URL}/long_timeseries/"
LONG_ARRAYS = ("PIRATA", "RAMA", "TRITON")
STORE_PREFIX = "bkr/obs/gtmba.icechunk"
#: The first month any file covers (a PIRATA site from July 1993).
FIRST_MONTH = "1993-07-01"
#: Concurrent requests to www.ndbc.noaa.gov.
HTTP_WORKERS = 4
#: Seconds a directory listing is reused for.
LISTING_TTL = 6 * 3600
#: A cached file is reused for a month only if downloaded this long after the month ended.
SETTLE_DAYS = 2
#: TAO deployments are read for months up to this long after they began (the longest
#: gap between two deployments of a site is about 1500 days; 99% are under 1050).
TAO_WINDOW_DAYS = 1600
#: TAO products not read: ``MET`` repeats ``AIRT``/``RH``/``WIND``; ``POS`` is GPS fixes.
TAO_SKIP = {"MET", "POS"}
#: Minutes per resolution token in the file names; 0 when the name gives none.
RESOLUTION_MINUTES = {"2min": 2, "2m": 2, "10min": 10, "10m": 10, "20min": 20, "20m": 20}
RESOLUTION_MINUTES.update({"30min": 30, "30m": 30, "hourly": 60, "hr": 60, "dy": 1440})
#: Columns of :meth:`GTMBAProvider.process`'s rows.
ROW_COLUMNS = ["time", "site", "variable_key", "source", "depth", "value", "qc", "data_mode"]
#: ``data_mode`` codes.
DATA_MODES = {b"R": 0, b"P": 1, b"D": 2, b"M": 3}

LICENSE = (
    "Free and unrestricted: NOAA PMEL GTMBA data (TAO, PIRATA, RAMA, with TRITON from "
    "JAMSTEC) are distributed free of charge under the CLIVAR data policy; the NOAA parts "
    "are U.S. Government works in the public domain. Acknowledge the GTMBA Project Office "
    "of NOAA/PMEL (and NDBC for TAO)."
)

OBSERVATION_ATTRS = {
    "depth": {
        "units": "m",
        "positive": "down",
        "long_name": "Depth of the measurement; negative above the sea surface",
    },
    "qc": {
        "long_name": "Published quality flag",
        "comment": "-1: none published. Format 1.2 (PIRATA, RAMA, TRITON): 0 no QC, 1 good, "
        "2 probably good, 3 bad but potentially correctable, 4 bad, 5 value changed, "
        "7 nominal, 8 interpolated, 9 missing. Format 1.3 (TAO): 0 unknown, 1 good, "
        "2 probably good, 3 questionable, 4 bad, 5 adjusted, 9 missing.",
    },
    "data_mode": {
        "long_name": "Data mode of the value",
        "flag_values": [-1, 0, 1, 2, 3],
        "flag_meanings": "not_given real_time provisional delayed_mode mixed",
    },
    "site_index": {"long_name": "Row on the site dimension"},
    "variable_index": {"long_name": "Row on the variable dimension"},
    "source_index": {"long_name": "Row on the source dimension"},
}


# --------------------------------------------------------------------------------------
# File names and listings


@dataclasses.dataclass(frozen=True)
class SourceFile:
    """One OceanSITES file on the NDBC mirror.

    Attributes:
        array: ``TAO``, ``PIRATA``, ``RAMA`` or ``TRITON``.
        site: Site code, lower case (``0n140w``).
        name: File name.
        url: Where it is.
        start: Deployment start (TAO) or first month (long series).
        mode: ``D``, ``R`` or ``M``.
        product: ``TEMP``, ``TVM``, ...
        minutes: Sampling interval from the name; 0 when it gives none.
        deployment: TAO deployment id, empty for the long series.
    """

    array: str
    site: str
    name: str
    url: str
    start: pd.Timestamp
    mode: str
    product: str
    minutes: int
    deployment: str = ""

    @property
    def rank(self) -> int:
        """Priority: 0 delayed-mode, 1 TAO real-time, 2 mixed-mode."""
        return {"D": 0, "R": 1}.get(self.mode, 2)


TAO_NAME = re.compile(
    r"OS_T(?P<site>[0-9.]+[NS][0-9.]+[EW])_(?P<deployment>[A-Z]+\d+[A-Z]?)-(?P<date>\d{8})"
    r"_(?P<mode>[DRM])_(?P<product>[A-Z]+)(?:_(?P<res>[0-9a-z]+))?\.nc"
)
LONG_NAME = re.compile(
    r"OS_(?P<site>[0-9.]+[ns][0-9.]+[ew])_(?P<date>\d{6})_(?P<mode>[DM])"
    r"_(?P<product>[A-Z_]+?)_(?P<res>\d+m|hr|dy)\.nc"
)


def parse_tao_name(name: str) -> SourceFile | None:
    """A TAO deployment file's parts; None for any other name."""
    m = TAO_NAME.fullmatch(name)
    if m is None:
        return None
    site = m["site"].lower()
    return SourceFile(
        array="TAO",
        site=site,
        name=name,
        url=f"{TAO_URL}T{m['site']}/{name}",
        start=pd.Timestamp(m["date"]),
        mode=m["mode"],
        product=m["product"],
        minutes=RESOLUTION_MINUTES.get(m["res"] or "", 0),
        deployment=m["deployment"],
    )


def parse_long_name(array: str, name: str) -> SourceFile | None:
    """A PIRATA, RAMA or TRITON long-series file's parts; None for any other name."""
    m = LONG_NAME.fullmatch(name)
    if m is None:
        return None
    return SourceFile(
        array=array,
        site=m["site"].lower(),
        name=name,
        url=f"{LONG_URL}{array}/{name}",
        start=pd.Timestamp(f"{m['date'][:4]}-{m['date'][4:]}-01"),
        mode=m["mode"],
        product=m["product"],
        minutes=RESOLUTION_MINUTES[m["res"]],
    )


def listing_names(html: str, pattern: str = r"[^\"?/][^\"/]*\.nc") -> List[str]:
    """Names linked from an Apache directory listing that match ``pattern``."""
    return sorted(set(re.findall(rf'href="({pattern})"', html)))


_CACHE: Dict[str, Tuple[float, object]] = {}


def _cached(key: str, make):
    now = time.monotonic()
    hit = _CACHE.get(key)
    if hit is not None and now - hit[0] < LISTING_TTL:
        return hit[1]
    value = make()
    _CACHE[key] = (now, value)
    return value


def _get(url: str) -> bytes | None:
    """A URL's bytes; None if it is not there."""
    return read_bytes(url, retries=5, backoff=5.0, timeout=300)


def _download(url: str, dest: pathlib.Path) -> pathlib.Path | None:
    """Download ``url`` to ``dest``, replacing it; None if every attempt failed."""
    return download_one(url, dest, retries=5, backoff=5.0, overwrite=True, timeout=600)


#: Leading bytes of a NetCDF file: classic/64-bit offset (``CDF``) or NetCDF-4 (HDF5).
NETCDF_MAGIC = (b"CDF", b"\x89HDF\r\n\x1a\n")


class SourceFileUnavailable(RuntimeError):
    """A listed file downloaded as something other than a NetCDF file.

    NDBC regenerates the long-series files in place and serves an empty (0 byte) file
    while it does; the month fails and is retried on the next run.
    """


def is_netcdf(path: pathlib.Path) -> bool:
    """Whether ``path`` starts like a NetCDF file (an empty file does not)."""
    with open(path, "rb") as f:
        head = f.read(8)
    return head.startswith(NETCDF_MAGIC)


def list_directory(url: str, pattern: str = r"[^\"?/][^\"/]*\.nc") -> List[str]:
    """Names in a directory listing; empty if the directory is not there."""

    def make() -> List[str]:
        raw = _get(url)
        return [] if raw is None else listing_names(raw.decode("latin-1"), pattern)

    return _cached(f"{url}|{pattern}", make)


def tao_files() -> List[SourceFile]:
    """Every TAO deployment file on the mirror."""
    sites = list_directory(TAO_URL, r"T[0-9.]+[NS][0-9.]+[EW]/")
    with ThreadPoolExecutor(HTTP_WORKERS) as pool:
        listings = list(pool.map(lambda s: list_directory(f"{TAO_URL}{s}"), sites))
    files = [parse_tao_name(n) for names in listings for n in names]
    return [f for f in files if f is not None]


def long_files() -> List[SourceFile]:
    """Every PIRATA, RAMA and TRITON long-series file on the mirror."""
    files = [
        parse_long_name(array, n)
        for array in LONG_ARRAYS
        for n in list_directory(f"{LONG_URL}{array}/")
    ]
    return [f for f in files if f is not None]


def select_files(files: Iterable[SourceFile], month: pd.Timestamp) -> List[SourceFile]:
    """The files read for a month, best first (see the module docstring).

    Args:
        files: From :func:`tao_files` and :func:`long_files`.
        month: The month's first day.

    Returns:
        TAO files of deployments begun in the :data:`TAO_WINDOW_DAYS` before the month's
        end: per deployment and product, the delayed-mode files if any, else the
        real-time ones, at the finest resolution. Long-series files begun by the month's
        end, except daily ones. Ordered by rank, then resolution, then name.
    """
    end = month + pd.offsets.MonthBegin(1)
    earliest = end - pd.Timedelta(days=TAO_WINDOW_DAYS)
    chosen: List[SourceFile] = []
    tao: Dict[Tuple[str, str, str], List[SourceFile]] = {}
    for f in files:
        if f.start >= end:
            continue
        if f.array == "TAO":
            if f.product not in TAO_SKIP and f.start >= earliest:
                tao.setdefault((f.site, f.deployment, f.product), []).append(f)
        elif f.minutes < RESOLUTION_MINUTES["dy"]:
            chosen.append(f)
    for group in tao.values():
        mode = "D" if any(f.mode == "D" for f in group) else min(f.mode for f in group)
        group = [f for f in group if f.mode == mode]
        finest = min(f.minutes for f in group)
        chosen.extend(f for f in group if f.minutes == finest)
    return sorted(chosen, key=lambda f: (f.rank, f.minutes, f.name))


# --------------------------------------------------------------------------------------
# Reading one file


def _decode_time(values: np.ndarray, units: str) -> np.ndarray:
    """CF ``<unit> since <date>`` times to naive UTC datetime64[ns], to the second."""
    unit, _, origin = units.partition(" since ")
    seconds = {"days": 86400.0, "hours": 3600.0, "minutes": 60.0, "seconds": 1.0}[unit.strip()]
    epoch = naive_utc(pd.Timestamp(origin.strip().replace("Z", "")))
    offsets = np.round(np.asarray(values, dtype="float64") * seconds)
    good = np.isfinite(offsets)
    out = np.full(offsets.shape, np.datetime64("NaT", "ns"))
    out[good] = np.datetime64(epoch, "ns") + offsets[good].astype("int64").astype("timedelta64[s]")
    return out


def _vertical(ds: xr.Dataset, dim: str) -> np.ndarray | None:
    """A vertical dimension's values as depth (positive down); None if not vertical."""
    upper = dim.upper()
    if not (upper.startswith("DEP") or upper.startswith("HEIGHT")):
        return None
    if dim not in ds.variables:
        return np.full(ds.sizes[dim], np.nan, dtype="float32")
    values = np.asarray(ds[dim].values, dtype="float32")
    positive = str(ds[dim].attrs.get("positive", "")).lower()
    up = positive == "up" or (not positive and upper.startswith("HEIGHT"))
    return -values if up else values


def _ancillary(ds: xr.Dataset, name: str, suffix: str) -> str | None:
    """A variable's first ancillary variable ending in ``suffix``, or ``<name><suffix>``."""
    for item in str(ds[name].attrs.get("ancillary_variables", "")).split():
        if item.endswith(suffix) and item in ds.variables:
            return item
    return f"{name}{suffix}" if f"{name}{suffix}" in ds.variables else None


def _companion(
    ds: xr.Dataset, name: str | None, shape: Tuple[int, ...], window: slice
) -> np.ndarray | None:
    """A flag variable's values in ``window`` if it has the data variable's shape.

    A character variable read undecoded may carry a trailing length-one string dimension,
    which is dropped.
    """
    if name is None:
        return None
    flags = ds[name]
    if flags.ndim == len(shape) + 1 and flags.shape[-1] == 1:
        flags = flags.isel({flags.dims[-1]: 0})
    if flags.shape != shape:
        return None
    return np.asarray(flags[window].values)


def _missing(values: np.ndarray, attrs: dict) -> np.ndarray:
    missing = ~np.isfinite(values)
    for key in ("_FillValue", "missing_value"):
        if key in attrs:
            fill = np.asarray(attrs[key], dtype=values.dtype).ravel()
            missing |= np.isin(values, fill)
    return missing | (np.abs(values) >= 1e34)


def read_file(
    path: pathlib.Path, start: pd.Timestamp, end: pd.Timestamp
) -> Tuple[pd.DataFrame, Dict[str, dict], dict]:
    """A file's values between two times as long rows.

    Every floating-point variable on ``TIME`` and at most one vertical dimension (besides
    the length-one ``LATITUDE``/``LONGITUDE``) is read; others (ADCP beam and cell
    diagnostics) are not. Missing values are dropped.

    Args:
        path: The NetCDF file.
        start: First time, inclusive.
        end: Last time, exclusive.

    Returns:
        Rows with ``time``, ``variable``, ``depth``, ``value``, ``qc`` and ``data_mode``;
        each variable's ``units`` and ``long_name``; and the file's ``latitude``,
        ``longitude`` and ``format_version``.
    """
    empty = pd.DataFrame(
        {
            "time": np.array([], "datetime64[ns]"),
            "variable": np.array([], object),
            "depth": np.array([], "float32"),
            "value": np.array([], "float32"),
            "qc": np.array([], "int8"),
            "data_mode": np.array([], "int8"),
        }
    )
    with xr.open_dataset(path, decode_cf=False, mask_and_scale=False, decode_times=False) as ds:
        info = {
            "latitude": float(np.ravel(ds["LATITUDE"].values)[0]) if "LATITUDE" in ds else np.nan,
            "longitude": float(np.ravel(ds["LONGITUDE"].values)[0])
            if "LONGITUDE" in ds
            else np.nan,
            "format_version": str(ds.attrs.get("format_version", "")),
        }
        times = _decode_time(ds["TIME"].values, str(ds["TIME"].attrs.get("units", "")))
        inside = np.flatnonzero(
            (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
        )
        if inside.size == 0:
            return empty, {}, info
        window = slice(int(inside[0]), int(inside[-1]) + 1)
        keep_time = np.zeros(times.shape, bool)
        keep_time[inside] = True
        keep_time = keep_time[window]
        times = times[window]
        file_mode = DATA_MODES.get(str(ds.attrs.get("data_mode", "")).strip().encode()[:1], -1)
        frames, meta = [], {}
        for name, var in ds.data_vars.items():
            if name.endswith(("_QC", "_DM")) or var.dtype.kind != "f" or var.dims[:1] != ("TIME",):
                continue
            other = [
                d for d in var.dims[1:] if not (d in ("LATITUDE", "LONGITUDE") and ds.sizes[d] == 1)
            ]
            if len(other) > 1:
                continue
            depth = np.array([np.nan], "float32") if not other else _vertical(ds, other[0])
            if depth is None:
                continue
            values = np.asarray(var[window].values).reshape(len(times), -1)
            if values.shape[1] != depth.size:
                continue
            good = ~_missing(values, var.attrs) & keep_time[:, None]
            if not good.any():
                continue
            qc = np.full(values.shape, -1, "int8")
            flags = _companion(ds, _ancillary(ds, name, "_QC"), var.shape, window)
            if flags is not None:
                flags = flags.reshape(values.shape)
                qc = np.where((flags >= 0) & (flags <= 9), flags, -1).astype("int8")
            mode = np.full(values.shape, file_mode, "int8")
            letters = _companion(ds, _ancillary(ds, name, "_DM"), var.shape, window)
            if letters is not None:
                letters = letters.reshape(values.shape)
                mode = np.full(values.shape, -1, "int8")
                for letter, code in DATA_MODES.items():
                    mode[letters == letter] = code
            rows, levels = np.nonzero(good)
            frames.append(
                pd.DataFrame(
                    {
                        "time": times[rows],
                        "variable": name,
                        "depth": depth[levels],
                        "value": values[rows, levels].astype("float32"),
                        "qc": qc[rows, levels],
                        "data_mode": mode[rows, levels],
                    }
                )
            )
            meta[name] = {
                "units": str(var.attrs.get("units", "")),
                "long_name": str(var.attrs.get("long_name", "")),
            }
    rows = pd.concat(frames, ignore_index=True) if frames else empty
    return rows, meta, info


def combine(rows: pd.DataFrame) -> pd.DataFrame:
    """Keep each series' best data (see the module docstring).

    Args:
        rows: Rows of several files with ``rank`` and ``minutes`` of their file, and
            ``site`` and ``variable_key``.

    Returns:
        The rows kept, ordered by time, site, variable and depth.
    """
    if rows.empty:
        return rows
    key = ["site", "variable_key", "depth_key"]
    rows = rows.assign(depth_key=rows["depth"].fillna(np.float32(-1e9)))
    kept = []
    latest = None
    for rank in sorted(rows["rank"].unique()):
        part = rows[rows["rank"] == rank]
        if latest is not None:
            last = part[key].merge(latest, on=key, how="left")["time"].to_numpy()
            part = part[~(part["time"].to_numpy() <= last)]
        kept.append(part)
        ends = part.groupby(key, sort=False)["time"].max().reset_index()
        latest = (
            ends
            if latest is None
            else (pd.concat([latest, ends]).groupby(key, sort=False)["time"].max().reset_index())
        )
    out = pd.concat(kept, ignore_index=True)
    out = out.sort_values(["rank", "minutes"], kind="stable")
    out = out.drop_duplicates(["time", *key], keep="first")
    out = out.sort_values(["time", "site", "variable_key", "depth_key"], kind="stable")
    return out.drop(columns="depth_key").reset_index(drop=True)


# --------------------------------------------------------------------------------------
# Store layout


@contextlib.contextmanager
def _locked(path: pathlib.Path) -> Iterator[None]:
    """An exclusive lock on ``path`` for the duration of the block."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def _strings(values: Sequence) -> np.ndarray:
    """Variable-length strings: a fixed width from the first month would cut later ones."""
    return np.array([str(v) for v in values], dtype=object)


@dataclasses.dataclass
class Stored:
    """What the store already holds: each table's keys in order, and its length."""

    sites: List[str]
    variables: List[str]
    sources: List[str]
    length: int


def variable_key(name: str, units: str) -> str:
    """The key of a variable on the ``variable`` dimension: its name and units."""
    return f"{name}|{units}"


def _read_strings(group: zarr.Group, name: str) -> List[str]:
    return [str(s) for s in np.asarray(group[name][:]).tolist()] if name in group else []


def stored_tables(repo: icechunk.Repository) -> Stored:
    """The store's sites, variables, sources and length; empty if not created."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return Stored([], [], [], 0)
    if "time" not in group:
        return Stored([], [], [], 0)
    names = _read_strings(group, "variable_name")
    units = _read_strings(group, "units")
    return Stored(
        sites=_read_strings(group, "site_code"),
        variables=[variable_key(n, u) for n, u in zip(names, units)],
        sources=_read_strings(group, "file_name"),
        length=int(group["time"].shape[0]),
    )


def _extend(known: List[str], values: np.ndarray) -> Tuple[np.ndarray, List[str]]:
    """Indices of ``values`` in ``known`` plus the new ones, and the new ones in order."""
    new = [v for v in pd.unique(values) if v not in set(known)]
    index = pd.Index(known + new).get_indexer(values)
    return index.astype("int32"), new


def to_dataset(
    rows: pd.DataFrame,
    sites: pd.DataFrame,
    variables: pd.DataFrame,
    sources: pd.DataFrame,
    stored: Stored,
    first_write: bool,
) -> xr.Dataset:
    """A month's rows in the store's layout.

    Args:
        rows: From :func:`combine`, with ``site``, ``variable_key`` and ``source``.
        sites: ``site``, ``array``, ``latitude``, ``longitude`` of the month's sites.
        variables: ``variable_key``, ``variable_name``, ``units``, ``long_name``.
        sources: ``source``, ``array``, ``file_mode``, ``format_version``.
        stored: :func:`stored_tables` of the store.
        first_write: Whether this creates the store (the store attributes go with it).

    Returns:
        Variables on ``observation``, on ``site``, ``variable`` and ``source`` (rows new to
        the store only) and on ``day``.
    """
    obs = "observation"
    site_index, new_sites = _extend(stored.sites, rows["site"].to_numpy(object))
    variable_index, new_variables = _extend(stored.variables, rows["variable_key"].to_numpy(object))
    source_index, new_sources = _extend(stored.sources, rows["source"].to_numpy(object))
    times = rows["time"].to_numpy("datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    site_table = sites.drop_duplicates("site").set_index("site").reindex(new_sites)
    variable_table = variables.drop_duplicates("variable_key").set_index("variable_key")
    variable_table = variable_table.reindex(new_variables)
    source_table = sources.drop_duplicates("source").set_index("source").reindex(new_sources)
    data = {
        "time": (obs, times),
        "site_index": (obs, site_index),
        "variable_index": (obs, variable_index),
        "source_index": (obs, source_index),
        "depth": (obs, rows["depth"].to_numpy("float32")),
        "value": (obs, rows["value"].to_numpy("float32")),
        "qc": (obs, rows["qc"].to_numpy("int8")),
        "data_mode": (obs, rows["data_mode"].to_numpy("int8")),
        "site_code": ("site", _strings(new_sites)),
        "array": ("site", _strings(site_table["array"])),
        "latitude": ("site", site_table["latitude"].to_numpy("float64")),
        "longitude": ("site", site_table["longitude"].to_numpy("float64")),
        "variable_name": ("variable", _strings(variable_table["variable_name"])),
        "units": ("variable", _strings(variable_table["units"])),
        "long_name": ("variable", _strings(variable_table["long_name"])),
        "file_name": ("source", _strings(new_sources)),
        "source_array": ("source", _strings(source_table["array"])),
        "file_mode": ("source", _strings(source_table["file_mode"])),
        "format_version": ("source", _strings(source_table["format_version"])),
        "day_date": ("day", day_dates),
        "day_start": ("day", (stored.length + day_first).astype("int64")),
        "day_count": ("day", day_counts.astype("int64")),
    }
    ds = xr.Dataset(data)
    for name, attrs in OBSERVATION_ATTRS.items():
        ds[name].attrs.update(attrs)
    ds["value"].attrs["long_name"] = "Published value, in the units of its variable"
    ds["latitude"].attrs.update(units="degrees_north", long_name="Nominal site latitude")
    ds["longitude"].attrs.update(units="degrees_east", long_name="Nominal site longitude")
    if first_write:
        ds.attrs.update(
            {
                "title": "GTMBA tropical moorings (TAO/TRITON, PIRATA, RAMA), full resolution",
                "source": f"OceanSITES files mirrored by NDBC: {TAO_URL} and {LONG_URL}",
                "institution": "NOAA PMEL GTMBA Project Office; NOAA NDBC; JAMSTEC",
                "references": "https://www.pmel.noaa.gov/gtmba/",
                "license": LICENSE,
            }
        )
    return ds


# --------------------------------------------------------------------------------------
# Provider


class GTMBAProvider(BaseProvider):
    """One calendar month of every GTMBA mooring into ``bkr/obs/gtmba.icechunk``."""

    name = "gtmba"
    store_prefix = STORE_PREFIX
    append_dim = "observation"
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Months not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m}" not in done]

    @property
    def cache_dir(self) -> pathlib.Path:
        """Where downloaded files are kept."""
        return self.config.data_dir / "gtmba"

    def cache_path(self, f: SourceFile) -> pathlib.Path:
        """Where a file is kept."""
        return self.cache_dir / f.array / f.site / f.name

    def _ensure(self, f: SourceFile, fresh_after: pd.Timestamp) -> pathlib.Path:
        """A cached copy of ``f`` downloaded after ``fresh_after``, downloading if needed.

        Raises:
            SourceFileUnavailable: The download is not a NetCDF file; it is not kept.
        """
        path = self.cache_path(f)
        with _locked(path.with_name(f".{path.name}.lock")):
            fresh = path.exists() and pd.Timestamp(path.stat().st_mtime, unit="s") >= fresh_after
            if fresh and is_netcdf(path):
                return path
            if _download(f.url, path) is None:
                raise RuntimeError(f"{self.name}: could not download {f.url}")
            if not is_netcdf(path):
                size = path.stat().st_size
                path.unlink(missing_ok=True)
                raise SourceFileUnavailable(
                    f"{self.name}: {f.url} is not a NetCDF file ({size} bytes); "
                    "upstream is probably regenerating it, retry later"
                )
        return path

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The cached paths of the month's files (:func:`select_files`), best first.

        Returns [] if no file covers the month.
        """
        month = naive_utc(it).normalize().replace(day=1)
        end = month + pd.offsets.MonthBegin(1)
        files = select_files([*tao_files(), *long_files()], month)
        self.evict_tao(month)
        if not files:
            return []
        fresh_after = end + pd.Timedelta(days=SETTLE_DAYS)
        with ThreadPoolExecutor(HTTP_WORKERS) as pool:
            paths = list(pool.map(lambda f: self._ensure(f, fresh_after), files))
        logger.info(f"{self.name}: {len(paths)} file(s) for {month:%Y-%m}")
        return [str(p) for p in paths]

    def evict_tao(self, month: pd.Timestamp) -> None:
        """Remove cached TAO files of deployments too old to cover ``month``."""
        root = self.cache_dir / "TAO"
        if not root.exists():
            return
        earliest = month + pd.offsets.MonthBegin(1) - pd.Timedelta(days=TAO_WINDOW_DAYS)
        for path in root.glob("*/OS_*.nc"):
            parsed = parse_tao_name(path.name)
            if parsed is not None and parsed.start < earliest:
                path.unlink(missing_ok=True)
                logger.debug(f"{self.name}: removed {path}")

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The month's combined rows on ``row``, with the site, variable and source tables.

        Which table rows are new depends on the store, so the layout is finished by
        :meth:`write_to_icechunk`.
        """
        month = naive_utc(it).normalize().replace(day=1)
        end = month + pd.offsets.MonthBegin(1)
        frames, sites, variables, sources = [], {}, {}, {}
        for path in map(pathlib.Path, input_files):
            f = parse_tao_name(path.name) or parse_long_name(path.parent.parent.name, path.name)
            if f is None:
                raise ValueError(f"{self.name}: not a GTMBA file name: {path.name}")
            rows, meta, info = read_file(path, month, end)
            if rows.empty:
                continue
            keys = {v: variable_key(v, m["units"]) for v, m in meta.items()}
            for v, m in meta.items():
                variables[keys[v]] = {"variable_name": v, **m}
            sites.setdefault(
                f.site, {"array": f.array, **{k: info[k] for k in ("latitude", "longitude")}}
            )
            sources[f.name] = {
                "array": f.array,
                "file_mode": f.mode,
                "format_version": info["format_version"],
            }
            frames.append(
                rows.assign(
                    site=f.site,
                    source=f.name,
                    variable_key=rows["variable"].map(keys),
                    rank=np.int8(f.rank),
                    minutes=np.int16(f.minutes),
                )
            )
        rows = combine(pd.concat(frames, ignore_index=True)) if frames else pd.DataFrame()
        data = {c: ("row", rows[c].to_numpy()) for c in ROW_COLUMNS} if len(rows) else {}
        for dim, (key, table) in {
            "site_row": ("site", sites),
            "variable_row": ("variable_key", variables),
            "source_row": ("source", sources),
        }.items():
            frame = pd.DataFrame([{key: k, **v} for k, v in table.items()])
            for column in frame.columns:
                values = frame[column].to_numpy()
                data[f"{dim}_{column}"] = (
                    dim,
                    values.astype(object) if values.dtype == object else values,
                )
        ds = xr.Dataset(data)
        ds.attrs["gtmba_month"] = f"{month:%Y-%m}"
        logger.info(f"{self.name}: {len(rows)} row(s) in {month:%Y-%m}")
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the month's rows, its new sites, variables and sources and its day index.

        Returns:
            True if rows were written; False for an empty month, recorded or not.
        """
        month = processed.attrs["gtmba_month"]
        if processed.sizes.get("row", 0) == 0:
            # A ledger on a group without arrays would be replaced by the first append.
            if multidim.ledger(repo):
                multidim.mark_written(repo, month, label=self.name)
                logger.info(f"{self.name}: {month} has no rows; recorded as empty")
            return False

        def table(dim: str) -> pd.DataFrame:
            names = [n for n in processed.data_vars if processed[n].dims == (dim,)]
            return pd.DataFrame({n[len(dim) + 1 :]: processed[n].values for n in names})

        rows = pd.DataFrame({c: processed[c].values for c in ROW_COLUMNS})
        stored = stored_tables(repo)
        ds = to_dataset(
            rows,
            table("site_row"),
            table("variable_row"),
            table("source_row"),
            stored,
            first_write=stored.length == 0,
        )
        return multidim.append_partition(repo, ds, month, label=self.name)


def open_gtmba(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    sites: str | Iterable[str] | None = None,
    variables: str | Iterable[str] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Observations between two times, with their site, variable and source, as one table.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only sites inside ``(west, south, east, north)``, degrees.
        sites: Keep only these site codes (``"0n140w"``).
        variables: Keep only these variable names (``"TEMP"``, ``["UCUR", "VCUR"]``).
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, ``depth``, ``value``, ``qc``,
        ``data_mode``, the site's ``site_code``, ``array``, ``latitude`` and
        ``longitude``, the variable's ``variable_name`` and ``units`` and the source's
        ``file_name``, ordered by time.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    group = zarr.open_group(session.store, mode="r")
    store = xr.open_zarr(session.store, consolidated=False)
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
    first = np.asarray(group["day_start"][:])[wanted]
    count = np.asarray(group["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    names = [
        "time",
        "site_index",
        "variable_index",
        "source_index",
        "depth",
        "value",
        "qc",
        "data_mode",
    ]
    obs = store[names]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    site_table = store[["site_code", "array", "latitude", "longitude"]].load()
    variable_table = store[["variable_name", "units"]].load()
    source_table = store[["file_name"]].load()
    site_index = obs["site_index"].values.astype("int64")
    variable_index = obs["variable_index"].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = (
            site_table["latitude"].values[site_index],
            site_table["longitude"].values[site_index],
        )
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    if sites is not None:
        wanted_sites = {sites} if isinstance(sites, str) else set(sites)
        keep &= np.isin(
            site_table["site_code"].values[site_index], [s.lower() for s in wanted_sites]
        )
    if variables is not None:
        wanted_vars = [variables] if isinstance(variables, str) else list(variables)
        keep &= np.isin(variable_table["variable_name"].values[variable_index], wanted_vars)
    obs = obs.isel(observation=np.flatnonzero(keep))
    parts = [obs.drop_vars(["site_index", "variable_index", "source_index"])]
    for table, dim, index in (
        (site_table, "site", "site_index"),
        (variable_table, "variable", "variable_index"),
        (source_table, "source", "source_index"),
    ):
        picked = table.isel({dim: obs[index].values.astype("int64")})
        parts.append(picked.rename({dim: "observation"}))
    out = xr.merge(parts, combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "FIRST_MONTH",
    "GTMBAProvider",
    "SourceFile",
    "SourceFileUnavailable",
    "STORE_PREFIX",
    "combine",
    "long_files",
    "open_gtmba",
    "parse_long_name",
    "parse_tao_name",
    "read_file",
    "select_files",
    "stored_tables",
    "tao_files",
    "to_dataset",
]
