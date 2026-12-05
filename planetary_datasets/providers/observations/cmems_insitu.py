"""Copernicus Marine In Situ TAC global observations, copied from the open Ifremer mirror.

The In Situ Thematic Assembly Centre's global near-real-time product,
``INSITU_GLO_PHYBGCWAV_DISCRETE_MYNRT_013_030``, merges what moorings, drifting buoys,
ships, gliders, Argo floats, tide gauges, ferryboxes, river gauges, sea mammals and other
platforms measure (physics, biogeochemistry, waves) into one NetCDF file per platform and
period. Ifremer serves the files without a login at :data:`BASE_URL`, in three streams:

* ``latest/YYYYMMDD/`` -- one file per platform and UTC day, a rolling window of the last
  30 days. A day's file is first written about a day later and is rewritten while late
  data arrive (90% of files are final within five days, 99% within twenty).
* ``monthly/<type>/YYYYMM/`` -- one file per platform and month, from 2021-01. A month
  appears a few days after it ends and is the same observations as its daily files.
* ``history/<type>/`` -- one file per platform holding its whole record (back to the
  19th century for a few tide gauges), overlapping both of the above.

What is archived. Months from :data:`FIRST_MONTH` are copied from ``monthly/``
(:class:`CMEMSInsituMonthlyProvider`); days after the last month copied that way are
copied from ``latest/`` (:class:`CMEMSInsituDailyProvider`) once :data:`SETTLE_DAYS` old.
An observation is never taken from both: a day is skipped when the month holding it is
already in the store, and a month skips the days already written from ``latest/``. Should
the daily lane fall more than the window behind, the month's partition fills the days it
missed. ``history/`` (records before 2021) is not copied.

File names are ``<region>_<feature>_<type>_<platform>_<period>.nc``. The region is the
regional centre that assembled the file (``GL`` global, ``AR`` Arctic, ``BO`` Baltic,
``BS`` Black Sea, ``IR`` Iberia-Biscay-Ireland, ``MO`` Mediterranean, ``NO`` North-West
Shelf). The feature is ``TS`` (time series), ``PR`` (profiles) or ``WS`` (wave spectra).
The type is the data type of :data:`DATA_TYPES`. Wave spectra (``WS``, frequency
dimensions) and HF radar (``HF``, gridded current maps) are not point observations and are
skipped.

Layout. Each data type is a group of ``bkr/obs/cmems_insitu.icechunk`` (``MO``, ``DB``,
``PF``, ...), flat like :mod:`~planetary_datasets.providers.observations.openaq`, with
three growing dimensions written in one commit per partition:

* ``observation`` -- one row per time and depth level of a file at which anything was
  measured: ``time`` (UTC), ``platform_index`` (row on ``platform``), ``latitude``,
  ``longitude``, ``depth_level`` (the level's index in the file's ``DEPTH`` dimension),
  then every variable of the files under its Copernicus parameter code: the vertical
  coordinates ``DEPH`` (m) and ``PRES`` (dbar), values (``TEMP``, ``PSAL``, ``ATMS``,
  ``WSPD``, ``VHM0``, ``SLEV``, ``CPHL``, ``DOX1``, ...), their ``<code>_QC`` flags, the
  ``_ADJUSTED``, ``_ADJUSTED_QC`` and ``_ADJUSTED_ERROR`` of Argo, ``TIME_QC`` and
  ``POSITION_QC``. A variable the file gives per time (``POSITION_QC``) or per level
  (``DEPH`` of a mooring) is repeated onto each row it applies to. One-character variables
  (``DIRECTION``, the per-value data modes ``<code>_DM``) are kept as their ASCII code.
* ``platform`` -- one row per platform file series (``platform_id``, the file name without
  its period) with ``platform_code``, ``wmo_platform_code``, ``ices_platform_code``,
  ``platform_name``, the region, feature type and data type, the platform category
  (``source``), the institution and its EDMO code. A platform's row is written when it is
  first seen and never changed. ``platform_code`` and ``wmo_platform_code`` are what the
  GTS uses, so rows can be matched against the WMO/GTS stores.
* ``day`` -- one row per UTC day of a partition: ``day_date``, ``day_start`` (its first
  row on ``observation``) and ``day_count``. :func:`open_cmems_insitu` reads only the days
  asked for.

A profile is the rows of one ``platform_index`` and ``time``, ordered by ``depth_level``;
a mooring's time series at one depth is the rows of one ``platform_index`` and
``depth_level``. This keeps one layout for the time series and the profile files, which
share the TIME x DEPTH structure, rather than a profile/level pair of dimensions that
would fit only half of them.

Values are kept as published (floats losslessly narrowed, never rounded); the source's
fill values become NaN, and a missing flag is :data:`FLAG_FILL`. Nothing is
quality-filtered: use the ``_QC`` flags (0 none, 1 good, 2 probably good, 3 probably bad,
4 bad, 5 changed, 7 nominal, 8 interpolated, 9 missing). A row's file-level data mode and
the file's ``DC_REFERENCE`` (multi-character) are not kept.

Bookkeeping. The root group's ledger lists the partitions written (``YYYY-MM`` for a
month, ``YYYY-MM-DD`` for a day); each group's ledger lists the partitions written to it,
so a partition interrupted between groups resumes with the groups it had not written.

Licence: the Copernicus Marine Service licence
(https://marine.copernicus.eu/user-corner/service-commitments-and-licence) -- free use,
including commercial, with attribution; see :data:`LICENCE`.
"""

from __future__ import annotations

import pathlib
import re
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Iterable, List, Tuple

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one, read_bytes, url_status
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.memory import memory_guard
from planetary_datasets.providers.observations._points import naive_utc

BASE_URL = "https://data-marineinsitu.ifremer.fr/glo_multiparameter_nrt"
PRODUCT_ID = "INSITU_GLO_PHYBGCWAV_DISCRETE_MYNRT_013_030"
STORE_PREFIX = "bkr/obs/cmems_insitu.icechunk"
#: First month of ``monthly/``.
FIRST_MONTH = "2021-01-01"
#: First day copied from ``latest/``; the months before it are copied from ``monthly/``.
DAILY_START = "2026-12-01"
#: Days after a day (or after the end of a month) before its files are taken as final.
#: 95% of the daily files are final within nine days; ``latest/`` keeps 30.
SETTLE_DAYS = 10
#: Concurrent downloads from the mirror.
WORKERS = 4
#: Files downloaded, parsed and appended together within a group; bounds memory.
BATCH_FILES = 200
LICENCE = (
    "Copernicus Marine Service licence "
    "(https://marine.copernicus.eu/user-corner/service-commitments-and-licence): free of "
    "charge, commercial use allowed, attribution required: 'Generated using E.U. "
    "Copernicus Marine Service Information'. Data collated within the Copernicus Marine "
    "Service (In Situ) and EMODnet collaboration framework."
)

#: Data types (the file name's third field) and what they are.
DATA_TYPES: Dict[str, str] = {
    "AD": "acoustic Doppler current profiler",
    "BO": "bottle",
    "CO": "coastal station",
    "CT": "CTD",
    "DB": "drifting buoy",
    "FB": "ferrybox",
    "GL": "glider",
    "HF": "HF radar",
    "ML": "mini logger (fishing gear)",
    "MO": "mooring",
    "PF": "profiling float (Argo)",
    "RF": "river flow gauge",
    "SD": "saildrone",
    "SM": "sea mammal",
    "TG": "tide gauge",
    "TS": "thermosalinograph / ship",
    "TX": "thermistor chain",
    "VA": "various",
    "XB": "XBT / XCTD",
    "XX": "unknown",
}
#: Data types not copied: gridded HF-radar current maps.
SKIPPED_TYPES = ("HF",)
#: Feature types copied; ``WS`` (wave spectra) is skipped.
FEATURES = ("TS", "PR")
FILE_RE = re.compile(r"^([A-Z]{2})_([A-Z]{2})_([A-Z]{2})_(.+)_(\d{6}|\d{8})\.nc$")
HREF_RE = re.compile(r'href="([^"?/][^"]*)"')
#: Days since this epoch in ``TIME``.
EPOCH = np.datetime64("1950-01-01T00:00:00", "ns")
#: Stored for a missing flag or one-character code.
FLAG_FILL = -127
#: Vertical coordinates: kept, but alone they do not make a row worth keeping.
VERTICAL = ("DEPH", "PRES")
#: Columns every row has, before the files' variables.
BASE_COLUMNS = ("time", "platform_index", "latitude", "longitude", "depth_level")
#: Global attributes kept per platform, by stored name.
PLATFORM_ATTRS = {
    "platform_code": "platform_code",
    "wmo_platform_code": "wmo_platform_code",
    "ices_platform_code": "ices_platform_code",
    "platform_name": "platform_name",
    "source": "source",
    "source_platform_category_code": "source_platform_category_code",
    "institution": "institution",
    "institution_edmo_code": "institution_edmo_code",
}
PLATFORM_COLUMNS = ("platform_id", "region", "feature_type", "data_type", *PLATFORM_ATTRS)
#: :meth:`CMEMSInsituDailyProvider.fetch`'s input for a settled day that is not needed.
NOTHING = "nothing:"

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "observation time, UTC"},
    "platform_index": {"long_name": "row of this observation's platform on platform"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "depth_level": {"long_name": "index of the level in the file's DEPTH dimension"},
    "platform_id": {"long_name": "file name without its period: region_feature_type_code"},
    "region": {"long_name": "regional centre that assembled the files (GL, AR, BO, ...)"},
    "feature_type": {"long_name": "TS (time series) or PR (profiles)"},
    "data_type": {"long_name": "Copernicus In Situ data type (MO, DB, PF, ...)"},
    "platform_code": {"long_name": "platform code (often the WMO id or call sign)"},
    "wmo_platform_code": {"long_name": "WMO platform code, for matching against GTS data"},
    "day_date": {"long_name": "UTC day of the rows (the file's day for latest/ files)"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}


def settled(end: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether files covering times up to ``end`` (exclusive) are final.

    Args:
        end: End of the day or month the files cover.
        now: The current time; defaults to now.

    Returns:
        True once :data:`SETTLE_DAYS` have passed since ``end``.
    """
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    return now - naive_utc(end) >= pd.Timedelta(SETTLE_DAYS, "D")


def month_key(it: pd.Timestamp) -> str:
    """The ledger key of the month holding ``it``."""
    return f"{naive_utc(it):%Y-%m}"


def day_key(it: pd.Timestamp) -> str:
    """The ledger key of the day holding ``it``."""
    return f"{naive_utc(it):%Y-%m-%d}"


def parse_listing(html: str) -> List[str]:
    """Entries of an Apache directory listing (files, and directories with a ``/``)."""
    return [h for h in HREF_RE.findall(html) if not h.startswith("http")]


def list_dir(url: str) -> List[str] | None:
    """The entries of a mirror directory, or None if it does not exist."""
    raw = read_bytes(url.rstrip("/") + "/", retries=5, backoff=2.0)
    if raw is None:
        return None
    return parse_listing(raw.decode("utf-8", errors="replace"))


def wanted(name: str) -> bool:
    """Whether a file is copied: a time series or profile file of a point platform."""
    match = FILE_RE.match(name)
    return bool(match) and match.group(2) in FEATURES and match.group(3) not in SKIPPED_TYPES


def data_type(name: str) -> str:
    """The data type of a file, from its name."""
    match = FILE_RE.match(pathlib.PurePosixPath(name).name)
    if match is None:
        raise ValueError(f"not a Copernicus In Situ file name: {name}")
    return match.group(3)


def _attr(ds: xr.Dataset, name: str) -> str:
    value = ds.attrs.get(name, "")
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    return str(value).strip()


def _times(variable: xr.Variable) -> np.ndarray:
    """``TIME`` as datetime64[ns], to the millisecond; NaT where missing."""
    units = str(variable.attrs.get("units", ""))
    match = re.match(r"(\w+) since (.+)$", units.strip())
    if match is None:
        raise ValueError(f"TIME has no 'since' units: {units!r}")
    unit, epoch = match.groups()
    seconds = {"days": 86400.0, "hours": 3600.0, "minutes": 60.0, "seconds": 1.0}[unit]
    origin = np.datetime64(pd.Timestamp(epoch.strip().rstrip("Z")).to_datetime64(), "ns")
    values = np.asarray(variable.values, dtype="float64")
    fill = variable.attrs.get("_FillValue")
    bad = ~np.isfinite(values) | (values == fill if fill is not None else False)
    # TIME is float days: 1 ms is 1.2e-8 days, well above its float64 resolution here.
    ms = np.round(np.where(bad, 0.0, values) * seconds * 1e3).astype("int64")
    out = origin + ms.astype("timedelta64[ms]").astype("timedelta64[ns]")
    out[bad] = np.datetime64("NaT", "ns")
    return out


def _floats(variable: xr.Variable) -> np.ndarray:
    """A numeric variable as floats, NaN where it holds its fill value."""
    values = np.asarray(variable.values)
    fill = variable.attrs.get("_FillValue", variable.attrs.get("missing_value"))
    scale = variable.attrs.get("scale_factor")
    offset = variable.attrs.get("add_offset")
    if values.dtype.kind != "f":
        values = values.astype("float64")
    else:
        values = values.copy()
    if fill is not None:
        values[values == np.asarray(fill).astype(values.dtype)] = np.nan
    values[np.abs(values) >= 9.9e36] = np.nan
    if scale is not None or offset is not None:
        values = values.astype("float64") * (1.0 if scale is None else float(scale)) + (
            0.0 if offset is None else float(offset)
        )
    return values


def _flags(variable: xr.Variable) -> np.ndarray:
    """An integer variable (a flag) as int8, :data:`FLAG_FILL` where missing."""
    values = np.asarray(variable.values)
    fill = variable.attrs.get("_FillValue")
    missing = values == fill if fill is not None else np.zeros(values.shape, bool)
    out = values.astype("int16")
    missing |= (out < -127) | (out > 127)
    return np.where(missing, FLAG_FILL, out).astype("int8")


def _chars(variable: xr.Variable) -> np.ndarray:
    """A one-character variable as int8 ASCII codes, :data:`FLAG_FILL` where blank."""
    values = np.asarray(variable.values)
    codes = np.frombuffer(values.astype("S1").tobytes(), dtype="uint8").reshape(values.shape)
    codes = codes.astype("int16")
    return np.where((codes <= 32) | (codes > 127), FLAG_FILL, codes).astype("int8")


def _on_grid(dims: Tuple[str, ...], values: np.ndarray, nt: int, nd: int) -> np.ndarray | None:
    """``values`` on (TIME, DEPTH), or None if it is on some other dimension."""
    dims = tuple("TIME" if d == "POSITION" else d for d in dims)
    if dims == ():
        return np.broadcast_to(values, (nt, nd))
    if dims == ("TIME",):
        return np.broadcast_to(values[:, None], (nt, nd))
    if dims == ("DEPTH",):
        return np.broadcast_to(values[None, :], (nt, nd))
    if dims == ("TIME", "DEPTH"):
        return values
    if dims == ("DEPTH", "TIME"):
        return values.T
    return None


def platform_record(name: str, ds: xr.Dataset) -> Dict[str, str]:
    """The ``platform`` row of a file."""
    match = FILE_RE.match(name)
    if match is None:
        raise ValueError(f"not a Copernicus In Situ file name: {name}")
    region, feature, dtype_, code, _ = match.groups()
    record = {
        "platform_id": f"{region}_{feature}_{dtype_}_{code}",
        "region": region,
        "feature_type": feature,
        "data_type": dtype_,
    }
    for attr, column in PLATFORM_ATTRS.items():
        record[column] = _attr(ds, attr)
    if not record["platform_code"]:
        record["platform_code"] = code
    return record


def read_file(path: str | pathlib.Path) -> Tuple[Dict[str, np.ndarray], Dict[str, str]]:
    """One file's observations as columns, and its platform's row.

    Every variable on ``TIME`` and ``DEPTH`` (or either, or neither) is laid onto the
    file's TIME x DEPTH grid and flattened time-major; rows at which no variable other than
    the flags and vertical coordinates was measured are dropped, as are rows without a
    time. Variables on other dimensions (strings, spectra) are skipped.

    Returns:
        ``({column: values}, platform)``; the columns are :data:`BASE_COLUMNS` (with
        ``platform_index`` left out, it being the store's) and the file's variables.
    """
    path = pathlib.Path(path)
    with xr.open_dataset(path, decode_cf=False, decode_times=False, mask_and_scale=False) as ds:
        ds = ds.load()
    platform = platform_record(path.name, ds)
    nt = int(ds.sizes.get("TIME", 0))
    nd = int(ds.sizes.get("DEPTH", 1))
    if nt == 0 or "TIME" not in ds.variables:
        return {}, platform
    columns: Dict[str, np.ndarray] = {}
    times = np.broadcast_to(_times(ds["TIME"].variable)[:, None], (nt, nd))
    for coord, column in (("LATITUDE", "latitude"), ("LONGITUDE", "longitude")):
        grid = None
        if coord in ds.variables:
            var = ds[coord].variable
            grid = _on_grid(var.dims, _floats(var).astype("float64"), nt, nd)
        if grid is None:
            logger.warning(f"cmems_insitu: {path.name} has no usable {coord}")
            grid = np.full((nt, nd), np.nan)
        columns[column] = grid
    measured = np.zeros((nt, nd), dtype=bool)
    for name, variable in ds.variables.items():
        if name in ("TIME", "LATITUDE", "LONGITUDE"):
            continue
        kind = variable.dtype.kind
        flag = kind in "iu" and (variable.dtype.itemsize == 1 or name.endswith("_QC"))
        if kind in "SU":
            if variable.dtype.itemsize != 1:
                continue
            if variable.ndim and variable.dims[-1] not in ("TIME", "DEPTH"):
                if variable.shape[-1] != 1:
                    continue  # a string (DC_REFERENCE, STATION), not one character
                # One character with a length dimension of one, as some writers store it.
                variable = variable.isel({variable.dims[-1]: 0})
            values = _chars(variable)
        elif flag:
            values = _flags(variable)
        elif kind in "iuf":
            values = _floats(variable)
        else:
            continue
        grid = _on_grid(variable.dims, values, nt, nd)
        if grid is None:
            continue
        columns[name] = grid
        if values.dtype.kind == "f" and name not in VERTICAL:
            measured |= ~np.isnan(grid)
    keep = (measured & ~np.isnat(times)).ravel()
    out = {name: np.ascontiguousarray(grid).ravel()[keep] for name, grid in columns.items()}
    out["time"] = times.ravel()[keep]
    out["depth_level"] = np.broadcast_to(np.arange(nd, dtype="int16")[None, :], (nt, nd)).ravel()[
        keep
    ]
    return out, platform


def _fill_for(dtype: np.dtype):
    return np.nan if dtype.kind == "f" else FLAG_FILL


def batch_table(files: List[Tuple[Dict[str, np.ndarray], Dict[str, str]]]) -> xr.Dataset:
    """Files' rows as one table on ``row`` and their platforms on ``seen``.

    A column some files lack is filled there (NaN, or :data:`FLAG_FILL` for flags). Rows
    are ordered by UTC day, platform, time and level.
    """
    names: Dict[str, np.dtype] = {}
    for columns, _ in files:
        for name, values in columns.items():
            if name in names and names[name] != values.dtype:
                names[name] = np.promote_types(names[name], values.dtype)
            else:
                names.setdefault(name, values.dtype)
    ids = [p["platform_id"] for _, p in files]
    lengths = [len(c.get("time", ())) for c, _ in files]
    data = {}
    for name, dtype in names.items():
        parts = []
        for (columns, _), n in zip(files, lengths):
            if name in columns:
                parts.append(columns[name].astype(dtype, copy=False))
            else:
                parts.append(np.full(n, _fill_for(dtype), dtype=dtype))
        data[name] = np.concatenate(parts) if parts else np.array([], dtype=dtype)
    seen = pd.DataFrame([p for _, p in files], columns=list(PLATFORM_COLUMNS))
    seen = seen.drop_duplicates("platform_id", keep="first")
    row_platform = np.repeat(np.asarray(ids, dtype=object), lengths)
    if "time" not in data:
        data["time"] = np.array([], dtype="datetime64[ns]")
        data["depth_level"] = np.array([], dtype="int16")
    order = np.lexsort(
        (
            data["depth_level"],
            data["time"],
            row_platform.astype(str) if row_platform.size else row_platform,
            data["time"].astype("datetime64[D]"),
        )
    )
    ds = xr.Dataset(
        {
            **{name: ("row", values[order]) for name, values in data.items()},
            "row_platform_id": ("row", row_platform[order].astype(object)),
            **{f"seen_{c}": ("seen", seen[c].to_numpy(object)) for c in PLATFORM_COLUMNS},
        }
    )
    return ds


def to_dataset(table: xr.Dataset, stored_ids: np.ndarray, start: int, days: str) -> xr.Dataset:
    """A :func:`batch_table` in the store's layout, given the platform ids it has.

    Args:
        table: Rows and platforms, from :func:`batch_table`.
        stored_ids: ``platform_id`` as stored, in order.
        start: The group's length on ``observation``, where the rows will begin.
        days: ``"utc"`` to index the rows by their UTC day, or a ``YYYY-MM-DD`` to index
            them all under that day (a ``latest/`` file's day).

    Returns:
        Variables on ``observation``, on ``platform`` (new platforms only) and on ``day``.
    """
    known = pd.Index(stored_ids)
    seen_ids = table["seen_platform_id"].values
    new = np.flatnonzero(~pd.Index(seen_ids).isin(known))
    index = known.append(pd.Index(seen_ids[new]))
    platform_index = index.get_indexer(table["row_platform_id"].values)
    if (platform_index < 0).any():
        raise ValueError("cmems_insitu: rows of a platform not in the batch's platforms")
    obs = "observation"
    variables = {
        "time": (obs, table["time"].values),
        "platform_index": (obs, platform_index.astype("int32")),
    }
    for name in table.data_vars:
        if table[name].dims == ("row",) and name not in ("time", "row_platform_id"):
            variables[name] = (obs, table[name].values)
    for c in PLATFORM_COLUMNS:
        variables[c] = ("platform", table[f"seen_{c}"].values[new].astype(object))
    n = table.sizes["row"]
    if days == "utc":
        day_of = table["time"].values.astype("datetime64[D]")
        dates, first, counts = np.unique(day_of, return_index=True, return_counts=True)
    else:
        dates = np.array([np.datetime64(days, "D")])
        first, counts = np.array([0]), np.array([n])
    variables["day_date"] = ("day", dates.astype("datetime64[ns]"))
    variables["day_start"] = ("day", (start + first).astype("int64"))
    variables["day_count"] = ("day", counts.astype("int64"))
    ds = xr.Dataset(
        variables,
        attrs={"source": f"{PRODUCT_ID} via {BASE_URL}", "license": LICENCE},
    )
    for name in ds.variables:
        if name in DESCRIPTIONS:
            ds[name].attrs.update(DESCRIPTIONS[name])
        elif ds[name].dtype == np.int8:
            ds[name].attrs["_FillValue"] = np.int8(FLAG_FILL)
            if name.endswith("_QC"):
                ds[name].attrs["long_name"] = f"quality flag of {name[:-3]}"
            else:
                ds[name].attrs["long_name"] = f"{name} (one-character codes as ASCII)"
    return ds


def _stored(repo: icechunk.Repository, group: str) -> Tuple[np.ndarray, int]:
    """A group's ``platform_id`` and its length on ``observation``; empty if absent."""
    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return np.array([], dtype=object), 0
    if "platform_id" not in node:
        return np.array([], dtype=object), 0
    return np.asarray(node["platform_id"][:], dtype=object), int(node["time"].shape[0])


def _ensure_root(repo: icechunk.Repository) -> None:
    """Create the root group with the store's attributes, once."""
    try:
        zarr.open_group(repo.readonly_session("main").store, mode="r")
        return
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        pass
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    root.attrs.update(
        {
            "title": "Copernicus Marine In Situ TAC global observations",
            "source": f"{PRODUCT_ID} via {BASE_URL}",
            "license": LICENCE,
            "groups": "one group per data type: "
            + ", ".join(f"{k} {v}" for k, v in DATA_TYPES.items()),
            multidim.LEDGER_ATTR: [],
        }
    )
    session.commit("cmems_insitu: create store", rebase_with=icechunk.ConflictDetector())


def _download(url: str, temp_dir: pathlib.Path) -> pathlib.Path | None:
    name = url.rsplit("/", 1)[-1]
    return download_one(url, temp_dir / name, retries=5, backoff=2.0, timeout=600)


class _CMEMSInsituBase(BaseProvider):
    """Shared by the daily and monthly providers: one partition, group by group."""

    append_dim = "observation"
    store_prefix = STORE_PREFIX
    names_in_writer = True
    workers = WORKERS
    batch_files = BATCH_FILES

    def partition_key(self, it: pd.Timestamp) -> str:
        """The ledger key of the partition holding ``it``."""
        raise NotImplementedError

    def day_index(self, it: pd.Timestamp) -> str:
        """``"utc"`` or the day all rows are indexed under (see :func:`to_dataset`)."""
        raise NotImplementedError

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Partitions not in the root ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if self.partition_key(it) not in done]

    def keep_rows(self, columns: Dict[str, np.ndarray], it: pd.Timestamp) -> np.ndarray | None:
        """Which of a file's rows to write; None for all."""
        return None

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Download and read files (of one data type) into a :func:`batch_table`."""
        temp_dir = pathlib.Path(temp_dir) if temp_dir is not None else pathlib.Path(".")
        urls = [u for u in input_files if u != NOTHING]

        def one(url: str):
            path = _download(url, temp_dir) if "://" in url else pathlib.Path(url)
            if path is None:
                # A file listed then removed (404) would otherwise fail the partition for
                # good; anything else fails it, to be tried again.
                if url_status(url) == 404:
                    logger.warning(f"{self.name}: {url} listed but gone; skipped")
                    return None
                raise RuntimeError(f"{self.name}: could not download {url}")
            try:
                return read_file(path)
            except (OSError, ValueError, KeyError) as exc:
                logger.warning(f"{self.name}: skipped unreadable {url}: {exc}")
                return None
            finally:
                if "://" in url:
                    path.unlink(missing_ok=True)

        with ThreadPoolExecutor(self.workers) as pool:
            files = [f for f in pool.map(one, urls) if f is not None]
        kept = []
        for columns, platform in files:
            mask = self.keep_rows(columns, it) if columns else None
            if mask is not None:
                columns = {k: v[mask] for k, v in columns.items()}
            if columns and len(columns["time"]):
                kept.append((columns, platform))
        table = batch_table(kept)
        table.attrs["cmems_partition"] = self.partition_key(it)
        return table

    def write_batch(self, repo: icechunk.Repository, table: xr.Dataset, group: str, it) -> bool:
        """Append one batch of a group, recording ``key`` in the group's ledger."""
        stored_ids, start = _stored(repo, group)
        ds = to_dataset(table, stored_ids, start, self.day_index(it))
        return multidim.append_partition(
            repo, ds, table.attrs["cmems_batch"], label=f"{self.name}/{group}", group=group
        )

    def run_partition(self, it: pd.Timestamp, check_present: bool = True) -> bool:
        """Fetch the partition's files, then write them a data type (group) at a time.

        Each group is written in batches of :attr:`batch_files` files, each its own commit
        recorded in the group's ledger as ``<partition>#<batch>``, so memory stays bounded
        and an interrupted partition resumes where it stopped. The partition is added to the
        root ledger once every group is written.

        Returns:
            True if any rows were written.
        """
        repo = self.get_icechunk_repo()
        key = self.partition_key(it)
        if check_present and not self.missing_timesteps(pd.DatetimeIndex([it])):
            logger.debug(f"{self.name}: {key} already in {self.describe_store()}, skipping")
            return False
        with self.local_tempdir() as temp_dir:
            urls = self.fetch(it, temp_dir=temp_dir)
            if not urls:
                logger.debug(f"{self.name}: nothing to do for {key}")
                return False
            _ensure_root(repo)
            groups: Dict[str, List[str]] = {}
            for url in urls:
                if url != NOTHING:
                    groups.setdefault(data_type(url), []).append(url)
            written = False
            started = time.monotonic()
            for group, group_urls in sorted(groups.items()):
                done = multidim.ledger(repo, group)
                group_urls = sorted(group_urls)
                for b in range(0, len(group_urls), self.batch_files):
                    batch_key = f"{key}#{b // self.batch_files}"
                    if batch_key in done:
                        continue
                    batch = group_urls[b : b + self.batch_files]
                    with memory_guard(what=f"{self.name} {key} {group}"):
                        table = self.process(batch, it, temp_dir=temp_dir)
                    table.attrs["cmems_batch"] = batch_key
                    if table.sizes["row"] == 0:
                        if multidim.ledger(repo, group) or group in _groups(repo):
                            multidim.mark_written(repo, batch_key, label=self.name, group=group)
                        continue
                    written |= self.write_batch(repo, table, group, it)
            multidim.mark_written(repo, key, label=self.name)
            logger.info(
                f"{self.name}: {key} written from {len(urls)} file(s) "
                f"in {time.monotonic() - started:.0f} s"
            )
            return written


def _groups(repo: icechunk.Repository) -> List[str]:
    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return []
    return list(root.group_keys())


class CMEMSInsituDailyProvider(_CMEMSInsituBase):
    """One UTC day of ``latest/`` files into ``bkr/obs/cmems_insitu.icechunk``.

    For the days after the last month copied from ``monthly/``. A day whose month is
    already in the store is not copied again.
    """

    name = "cmems_insitu_daily"

    def partition_key(self, it: pd.Timestamp) -> str:
        """``YYYY-MM-DD``."""
        return day_key(it)

    def day_index(self, it: pd.Timestamp) -> str:
        """Every row under the file's day."""
        return day_key(it)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The day's file URLs once it has settled.

        Returns ``[]`` before it settles, :data:`NOTHING` when its month is already in the
        store (recorded so the day is not tried again), and ``[]`` with a warning when the
        day has left ``latest/``: its month's partition then fills it.
        """
        day = naive_utc(it).normalize()
        if not settled(day + pd.Timedelta(1, "D")):
            logger.debug(f"{self.name}: {day:%Y-%m-%d} has not settled yet")
            return []
        if month_key(day) in multidim.ledger(self.get_icechunk_repo()):
            logger.info(f"{self.name}: {month_key(day)} is in the store from monthly/")
            return [NOTHING]
        entries = list_dir(f"{BASE_URL}/latest/{day:%Y%m%d}")
        if entries is None:
            logger.warning(
                f"{self.name}: {day:%Y-%m-%d} is no longer in latest/; run the monthly "
                f"partition {month_key(day)} to fill it"
            )
            return []
        return [f"{BASE_URL}/latest/{day:%Y%m%d}/{e}" for e in entries if wanted(e)] or [NOTHING]


class CMEMSInsituMonthlyProvider(_CMEMSInsituBase):
    """One month of ``monthly/`` files into ``bkr/obs/cmems_insitu.icechunk``.

    Rows on days already written from ``latest/`` are left out, so a month can fill the
    days the daily provider missed without writing any observation twice.
    """

    name = "cmems_insitu_monthly"

    def partition_key(self, it: pd.Timestamp) -> str:
        """``YYYY-MM``."""
        return month_key(it)

    def day_index(self, it: pd.Timestamp) -> str:
        """Rows by their UTC day."""
        return "utc"

    def _daily_written(self, it: pd.Timestamp) -> np.ndarray:
        prefix = month_key(it) + "-"
        days = [k for k in multidim.ledger(self.get_icechunk_repo()) if k.startswith(prefix)]
        return np.array(sorted(days), dtype="datetime64[D]")

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The month's file URLs, from every data type's directory, once it has settled."""
        month = naive_utc(it).normalize().replace(day=1)
        if not settled(month + pd.offsets.MonthBegin(1)):
            logger.debug(f"{self.name}: {month:%Y-%m} has not settled yet")
            return []
        self._skip_days = self._daily_written(month)
        types = list_dir(f"{BASE_URL}/monthly") or []
        types = [t.rstrip("/") for t in types if t.endswith("/")]
        types = [t for t in types if t not in SKIPPED_TYPES]

        def one(t: str) -> List[str]:
            entries = list_dir(f"{BASE_URL}/monthly/{t}/{month:%Y%m}") or []
            return [f"{BASE_URL}/monthly/{t}/{month:%Y%m}/{e}" for e in entries if wanted(e)]

        with ThreadPoolExecutor(self.workers) as pool:
            urls = [u for found in pool.map(one, types) for u in found]
        return urls or [NOTHING]

    def keep_rows(self, columns: Dict[str, np.ndarray], it: pd.Timestamp) -> np.ndarray | None:
        """Rows not on a day already written from ``latest/``."""
        skip = getattr(self, "_skip_days", None)
        if skip is None or not len(skip):
            return None
        return ~np.isin(columns["time"].astype("datetime64[D]"), skip)


def open_cmems_insitu(
    start,
    end,
    data_type: str | Iterable[str] | None = None,
    bbox: Tuple[float, float, float, float] | None = None,
    variables: Iterable[str] | None = None,
    repo: icechunk.Repository | None = None,
) -> Dict[str, xr.Dataset]:
    """Observations between two times, with their platforms' attributes, per data type.

    Only the days that can hold such times are read, through each group's ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        data_type: Groups to read (``"MO"``, ``["DB", "TS"]``); all by default.
        bbox: Keep only rows inside ``(west, south, east, north)``, degrees.
        variables: Observation variables to read besides the base columns; all by
            default.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        ``{data type: dataset on observation}`` with the platform columns joined on and
        the rows sorted by time; data types with no rows are left out.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    root = zarr.open_group(session.store, mode="r")
    groups = sorted(root.group_keys())
    if data_type is not None:
        chosen = {data_type} if isinstance(data_type, str) else set(data_type)
        groups = [g for g in groups if g in chosen]
    out = {}
    for group in groups:
        store = xr.open_zarr(session.store, group=group, consolidated=False)
        days = store["day_date"].values
        # A latest/ file's day can hold the next midnight; one day of margin either side.
        lo = np.datetime64((start - pd.Timedelta(1, "D")).floor("D"), "ns")
        hi = np.datetime64(end + pd.Timedelta(1, "D"), "ns")
        chosen_days = (days >= lo) & (days < hi)
        first = store["day_start"].values[chosen_days]
        count = store["day_count"].values[chosen_days]
        rows = np.concatenate(
            [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
            or [np.array([], "int64")]
        )
        if not rows.size:
            continue
        names = [n for n, v in store.data_vars.items() if v.dims == ("observation",)]
        if variables is not None:
            extra = set(variables)
            names = [n for n in names if n in BASE_COLUMNS or n in extra]
        obs = store[names].isel(observation=np.unique(rows)).load()
        times = obs["time"].values
        keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
        if bbox is not None:
            west, south, east, north = bbox
            lat, lon = obs["latitude"].values, obs["longitude"].values
            keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
        if not keep.any():
            continue
        obs = obs.isel(observation=np.flatnonzero(keep))
        platforms = store[list(PLATFORM_COLUMNS)].load()
        attrs = platforms.isel(platform=obs["platform_index"].values).rename(platform="observation")
        merged = xr.merge([obs, attrs], combine_attrs="override")
        out[group] = merged.isel(observation=np.argsort(merged["time"].values, kind="stable"))
    return out


__all__ = [
    "BASE_URL",
    "CMEMSInsituDailyProvider",
    "CMEMSInsituMonthlyProvider",
    "DAILY_START",
    "DATA_TYPES",
    "FIRST_MONTH",
    "LICENCE",
    "SETTLE_DAYS",
    "STORE_PREFIX",
    "batch_table",
    "open_cmems_insitu",
    "parse_listing",
    "read_file",
    "settled",
    "to_dataset",
    "wanted",
]
