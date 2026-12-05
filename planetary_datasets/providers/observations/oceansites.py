"""OceanSITES deep-ocean reference station time series, copied from the NDBC GDAC mirror.

OceanSITES is the network of long-term open-ocean reference stations: moorings measuring
the air-sea fluxes (NTAS, WHOTS, Stratus, KEO, PAPA, the TAO/TRITON array), full-depth
moorings (MOVE, FRAM, SOTS, PAP, the IMOS arrays), and repeat ship stations (BATS, HOT,
DYFAMED, ESTOC). Its two Global Data Assembly Centres hold the same files; the NDBC one is
read over HTTPS through THREDDS (:data:`BASE_URL`, no login), with the GDAC index
:data:`INDEX_URL` listing every file with its time range. Ifremer's
FTP server mirrors it at ``ftp.ifremer.fr/ifremer/oceansites`` (not used); the
``data-oceansites.ifremer.fr`` site was unreachable.

What is copied. Every time-series file under ``DATA/<site>/`` (one file per deployment,
instrument or cruise, ~60,000 files, ~55 GB) except the ALOHA Cabled Observatory's
high-rate ADCP (``ADP5``) and CTD (``CTD3``) streams, ~160 GB of eight-hour files
(:data:`EXCLUDED`). ``DATA_GRIDDED`` (gridded products) is not copied. A file belongs to
the year its index ``START_DATE`` falls in (:func:`file_year`), and a year is one
partition, taken once the year has ended (:data:`SETTLE_DAYS`). Files are copied as the
GDAC holds them when their year is written; one updated later is not read again.
Real-time (``R``) and delayed-mode (``D``) files of one deployment have different names,
so both can be in the store: ``data_mode`` on ``file`` tells them apart.

Layout. Each site is a group of ``bkr/obs/oceansites.icechunk`` (``NTAS``, ``T0N110W``,
``BATS``, ...), flat like :mod:`~planetary_datasets.providers.observations.openaq`:

* ``observation`` -- one row per time and depth of a file at which anything was measured:
  ``time`` (UTC), ``file_index`` (row on ``file``), ``latitude``, ``longitude``, ``depth``
  (metres, positive down; a ``HEIGHT`` above the surface is a negative depth) and every
  variable under its OceanSITES name (``TEMP``, ``PSAL``, ``CNDC``, ``UCUR``, ``VCUR``,
  ``AIRT``, ``ATMS``, ``RELH``, ``WSPD``, ``SW``, ``RAIN``, ``DOX2``, ...), with its
  ``_QC`` flag and the one-character ``_DM`` data mode as an ASCII code. Variables of one
  file on different vertical axes (``DEPTH_TEMP``, ``DEPTH_PSAL``) share a row where
  their depths are equal. A variable on time alone sits at the file's depth when it has
  one, else at NaN depth.
* ``file`` -- one row per file: ``file_name`` (its path under ``DATA/``), ``site_code``,
  ``platform_code``, ``wmo_platform_code``, ``data_mode``, ``format_version``,
  ``institution``, ``principal_investigator``, ``license``, ``citation`` and ``units``
  (JSON of each variable's units in that file, which can differ between files).
* ``day`` -- one row per UTC day of a batch: ``day_date``, ``day_start``, ``day_count``.
  :func:`open_oceansites` reads only the days asked for. A file spans months to years,
  so rows are ordered by day within each batch, not across the store.

Values are kept as published (floats losslessly narrowed); fill values become NaN and a
missing flag or code is :data:`FLAG_FILL`. Nothing is quality-filtered: OceanSITES flags
are 0 none, 1 good, 2 probably good, 3 probably bad, 4 bad, 5 changed, 7 nominal,
8 interpolated, 9 missing. Variables on other dimensions (strings, time bounds, spectra)
and scalars are not copied. Some files state times in units their values do not follow
(LOCO ADCPs show the year 0105); they are kept as decoded.

Bookkeeping. The root ledger lists the years written; each site's ledger lists the batches
written to it (``<year>#<n>``), so an interrupted year resumes where it stopped.

Licence. OceanSITES data are free and unrestricted (the CLIVAR/OceanSITES data policy);
each file's own ``license`` and ``citation`` are kept and should be followed (most ask for
acknowledgement of the site's PI and OceanSITES).
"""

from __future__ import annotations

import json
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

BASE_URL = "https://dods.ndbc.noaa.gov/thredds/fileServer/oceansites"
INDEX_URL = f"{BASE_URL}/oceansites_index.txt"
STORE_PREFIX = "bkr/obs/oceansites.icechunk"
#: First partition; the index's earliest real start dates are in the 1940s-1980s.
FIRST_YEAR = 1940
#: Days after a year ends before it is written.
SETTLE_DAYS = 30
#: Concurrent downloads.
WORKERS = 4
#: Files read and appended together within a site.
BATCH_FILES = 100
#: Seconds an index read is reused for.
INDEX_TTL = 6 * 3600
#: Files not copied: the ALOHA Cabled Observatory's eight-hour ADCP and CTD streams.
EXCLUDED = re.compile(r"/OS_ACO_[^/]*_(ADP5|CTD3)-[^/]*\.nc$")
LICENCE = (
    "OceanSITES data are free and unrestricted (OceanSITES / CLIVAR data policy, "
    "www.oceansites.org/data/); each file's license and citation attributes are kept "
    "on the file dimension and should be followed (acknowledge OceanSITES and the site PI)."
)
#: Stored for a missing flag or one-character code.
FLAG_FILL = -127
#: Milliseconds from 1970 that datetime64[ns] holds (just inside its +-2**63 ns).
MAX_TIME_MS = 9.2e12
#: Measured vertical positions: kept, but alone they do not make a row worth keeping.
VERTICAL = ("DEPH", "PRES", "ZPOS", "DEPTH", "HEIGHT")
#: Size-one dimensions a variable may carry beyond time and depth.
SQUEEZABLE = ("LATITUDE", "LONGITUDE", "POSITION")
#: Global attributes kept per file, by stored name.
FILE_ATTRS = (
    "site_code",
    "platform_code",
    "wmo_platform_code",
    "data_mode",
    "format_version",
    "institution",
    "principal_investigator",
    "license",
    "citation",
)
FILE_COLUMNS = ("file_name", *FILE_ATTRS, "units")
BASE_COLUMNS = ("time", "file_index", "latitude", "longitude", "depth")
#: The input of a settled year with no files.
NOTHING = "nothing:"

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "observation time, UTC"},
    "file_index": {"long_name": "row of this observation's file on file"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "depth": {
        "units": "m",
        "positive": "down",
        "long_name": "depth of the measurement; negative above the sea surface (HEIGHT)",
    },
    "file_name": {"long_name": "path of the source file under DATA/ on the GDAC"},
    "units": {"long_name": "JSON of each variable's units in this file"},
    "day_date": {"long_name": "UTC day of the rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}


def settled(year: int, now: pd.Timestamp | None = None) -> bool:
    """Whether ``year`` ended :data:`SETTLE_DAYS` ago."""
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    return now - pd.Timestamp(year + 1, 1, 1) >= pd.Timedelta(SETTLE_DAYS, "D")


def parse_index(text: str) -> pd.DataFrame:
    """The GDAC index's ``DATA/`` files: ``file``, ``site``, ``start``, ``end``, ``size``.

    Malformed lines are skipped.
    """
    rows = []
    for line in text.splitlines():
        if line.startswith("#") or not line.strip():
            continue
        fields = line.split(",")
        if len(fields) < 12 or not fields[0].startswith("DATA/"):
            continue
        rows.append((fields[0].strip(), fields[2].strip(), fields[3].strip(), fields[11].strip()))
    frame = pd.DataFrame(rows, columns=["file", "start", "end", "size"])
    frame["site"] = frame["file"].str.split("/").str[1]
    frame["size"] = pd.to_numeric(frame["size"], errors="coerce")
    return frame


def file_year(file: str, start: str, now: pd.Timestamp | None = None) -> int:
    """The partition a file belongs to.

    The year of its index ``START_DATE`` when plausible; else the first 19xx/20xx year in
    its name (some files state times in the wrong units); else :data:`FIRST_YEAR`.
    """
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    match = re.match(r"(\d{4})-", start)
    if match and FIRST_YEAR <= int(match.group(1)) <= now.year:
        return int(match.group(1))
    match = re.search(r"(?<!\d)((?:19|20)\d\d)", file.rsplit("/", 1)[-1])
    if match and FIRST_YEAR <= int(match.group(1)) <= now.year:
        return int(match.group(1))
    return FIRST_YEAR


def wanted(file: str) -> bool:
    """Whether a ``DATA/`` file is copied."""
    return file.startswith("DATA/") and file.endswith(".nc") and not EXCLUDED.search(file)


def _attr(ds: xr.Dataset, name: str) -> str:
    value = ds.attrs.get(name, "")
    if isinstance(value, bytes):
        value = value.decode("utf-8", errors="replace")
    if isinstance(value, np.ndarray):
        value = " ".join(str(v) for v in value.ravel())
    return str(value).strip()


def _times(variable: xr.Variable) -> np.ndarray:
    """``TIME`` as datetime64[ns], to the millisecond; NaT where missing."""
    units = str(variable.attrs.get("units", ""))
    match = re.match(r"(\w+) since (.+)$", units.strip())
    if match is None:
        raise ValueError(f"TIME has no 'since' units: {units!r}")
    unit, epoch = match.groups()
    seconds = {"days": 86400.0, "hours": 3600.0, "minutes": 60.0, "seconds": 1.0}[unit.lower()]
    origin = np.datetime64(pd.Timestamp(epoch.strip().rstrip("Z").replace("T", " ")), "ns")
    values = np.asarray(variable.values, dtype="float64")
    fill = variable.attrs.get("_FillValue")
    bad = ~np.isfinite(values)
    if fill is not None:
        bad |= values == float(np.asarray(fill))
    # Milliseconds since 1970 as floats, then nanoseconds as int64 viewed as datetime64[ns].
    # Times beyond what datetime64[ns] holds (years 1677-2262) were decoded wrongly, so are
    # dropped. No datetime64/timedelta64 cast is done on them: numpy 2.5.3 segfaults when
    # such a cast raises its OverflowError.
    origin_ms = float(origin.view("int64")) / 1e6
    total_ms = np.where(bad, 0.0, values) * seconds * 1e3 + origin_ms
    bad |= ~(np.abs(total_ms) < MAX_TIME_MS)
    ns = np.round(np.where(bad, 0.0, total_ms)).astype("int64") * 1_000_000
    ns[bad] = np.iinfo("int64").min
    return ns.view("datetime64[ns]")


def _floats(variable: xr.Variable) -> np.ndarray:
    """A numeric variable as floats, NaN at its fill (or missing) value."""
    values = np.asarray(variable.values)
    values = values.astype("float64") if values.dtype.kind != "f" else values.copy()
    for key in ("_FillValue", "missing_value"):
        fill = variable.attrs.get(key)
        if fill is not None:
            values[values == np.asarray(fill).astype(values.dtype)] = np.nan
    scale, offset = variable.attrs.get("scale_factor"), variable.attrs.get("add_offset")
    if scale is not None or offset is not None:
        values = values.astype("float64") * (1.0 if scale is None else float(scale)) + (
            0.0 if offset is None else float(offset)
        )
    return values


def _flags(variable: xr.Variable) -> np.ndarray:
    """A one-byte integer variable (a flag) as int8, :data:`FLAG_FILL` where missing."""
    values = np.asarray(variable.values).astype("int16")
    fill = variable.attrs.get("_FillValue")
    missing = values == int(np.asarray(fill)) if fill is not None else np.zeros(values.shape, bool)
    missing |= (values < -127) | (values > 127)
    return np.where(missing, FLAG_FILL, values).astype("int8")


def _chars(variable: xr.Variable) -> np.ndarray:
    """A one-character variable as int8 ASCII codes, :data:`FLAG_FILL` where blank."""
    values = np.asarray(variable.values)
    codes = np.frombuffer(values.astype("S1").tobytes(), dtype="uint8").reshape(values.shape)
    codes = codes.astype("int16")
    return np.where((codes <= 32) | (codes > 127), FLAG_FILL, codes).astype("int8")


def _vertical_dims(ds: xr.Dataset) -> Dict[str, np.ndarray]:
    """Each vertical dimension's depths, metres positive down (NaN where unknown)."""
    out = {}
    for dim, size in ds.sizes.items():
        upper = dim.upper()
        if not (upper.startswith("DEPTH") or upper.startswith("HEIGHT")):
            continue
        depths = np.full(size, np.nan)
        if dim in ds.variables and ds[dim].dims == (dim,):
            variable = ds[dim].variable
            if variable.dtype.kind in "iuf":
                depths = _floats(variable).astype("float64")
                positive = str(variable.attrs.get("positive", "")).lower()
                up = positive == "up" or (upper.startswith("HEIGHT") and positive != "down")
                if up:
                    depths = -depths
        out[dim] = depths
    return out


def _position(ds: xr.Dataset, name: str, nt: int) -> np.ndarray:
    """``LATITUDE`` or ``LONGITUDE`` per time: one value repeated, or one per time."""
    if name not in ds.variables:
        return np.full(nt, np.nan)
    values = _floats(ds[name].variable).astype("float64").ravel()
    if values.size == 1:
        return np.full(nt, values[0])
    if values.size == nt:
        return values
    logger.warning(f"oceansites: {name} has {values.size} values for {nt} times; not kept")
    return np.full(nt, np.nan)


def file_record(name: str, ds: xr.Dataset) -> Dict[str, str]:
    """The ``file`` row of a file (``units`` is added by :func:`read_file`)."""
    record = {"file_name": name}
    for attr in FILE_ATTRS:
        record[attr] = _attr(ds, attr)
    return record


def read_file(
    path: str | pathlib.Path, name: str | None = None
) -> Tuple[Dict[str, np.ndarray], Dict[str, str]]:
    """One file's observations as columns, and its ``file`` row.

    Each variable on time and a vertical dimension (or either one) contributes values at
    (time, depth) keys; keys are merged across variables, so one row holds everything
    measured at that time and depth. Size-one latitude/longitude dimensions are dropped.

    Args:
        path: The NetCDF file.
        name: Its path under ``DATA/``; defaults to the file name.

    Returns:
        ``({column: values}, file row)``; columns are :data:`BASE_COLUMNS` without
        ``file_index``, then the variables. Empty when nothing was measured.
    """
    path = pathlib.Path(path)
    with xr.open_dataset(path, decode_cf=False, decode_times=False, mask_and_scale=False) as ds:
        ds = ds.load()
    record = file_record(name or path.name, ds)
    nt = int(ds.sizes.get("TIME", 0))
    if nt == 0 or "TIME" not in ds.variables:
        record["units"] = "{}"
        return {}, record
    times = _times(ds["TIME"].variable)
    lat, lon = _position(ds, "LATITUDE", nt), _position(ds, "LONGITUDE", nt)
    verticals = _vertical_dims(ds)
    levels = np.concatenate(list(verticals.values())) if verticals else np.array([])
    sole_depth = levels[0] if levels.size == 1 else np.nan
    # Key of a NaN depth: one per (vertical dimension, level), apart from every real depth.
    dim_ids = {dim: i for i, dim in enumerate(verticals)}

    pieces: Dict[str, Tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
    units: Dict[str, str] = {}
    measured_names = []
    skip = {"TIME", "LATITUDE", "LONGITUDE", *verticals}
    for var_name, variable in ds.variables.items():
        if var_name in skip:
            continue
        dims = [
            "TIME" if d in SQUEEZABLE and ds.sizes[d] == nt and nt > 1 else d
            for d in variable.dims
            if not (d in SQUEEZABLE and ds.sizes[d] == 1)
        ]
        if variable.dtype.kind in "SU":
            if variable.dtype.itemsize != 1:
                continue
            if dims and dims[-1] not in ("TIME", *verticals):
                if ds.sizes[variable.dims[-1]] != 1:
                    continue  # a string, not one character
                dims = dims[:-1]
            values = _chars(variable)
        elif variable.dtype.kind in "iu" and variable.dtype.itemsize == 1:
            values = _flags(variable)
        elif variable.dtype.kind in "iuf":
            values = _floats(variable)
        else:
            continue
        values = np.asarray(values).reshape([nt if d == "TIME" else ds.sizes[d] for d in dims])
        tdims = [d for d in dims if d == "TIME"]
        zdims = [d for d in dims if d in verticals]
        if len(dims) != len(tdims) + len(zdims) or len(tdims) > 1 or len(zdims) > 1 or not dims:
            continue
        if zdims:
            zdim = zdims[0]
            depths = verticals[zdim]
            nz = depths.size
            keys = np.where(np.isnan(depths), -1e30 - (dim_ids[zdim] * 1e6 + np.arange(nz)), depths)
            if not tdims:
                values = np.broadcast_to(values[None, :], (nt, nz))
            elif dims[0] != "TIME":
                values = values.T
            ti = np.repeat(np.arange(nt), nz)
            zk = np.tile(keys, nt)
            zv = np.tile(depths, nt)
        else:
            ti = np.arange(nt)
            zk = np.full(nt, sole_depth if not np.isnan(sole_depth) else -1e31)
            zv = np.full(nt, sole_depth)
        pieces[var_name] = (ti, zk, zv, values.ravel())
        if "units" in variable.attrs:
            units[var_name] = str(variable.attrs["units"])
        if values.dtype.kind == "f" and var_name.upper() not in VERTICAL:
            measured_names.append(var_name)
    record["units"] = json.dumps(units, sort_keys=True)
    if not measured_names:
        return {}, record

    # One row per distinct (time, depth key), in time then depth order.
    all_t = np.concatenate([p[0] for p in pieces.values()])
    all_z = np.concatenate([p[1] for p in pieces.values()])
    z_codes, z_uniques = pd.factorize(all_z, sort=True)
    combined = all_t.astype("int64") * len(z_uniques) + z_codes
    keys, inverse = np.unique(combined, return_inverse=True)
    n = keys.size
    columns: Dict[str, np.ndarray] = {}
    depth = np.full(n, np.nan)
    measured = np.zeros(n, dtype=bool)
    offset = 0
    for var_name, (ti, _, zv, values) in pieces.items():
        rows = inverse[offset : offset + ti.size]
        offset += ti.size
        fill = np.nan if values.dtype.kind == "f" else FLAG_FILL
        column = np.full(n, fill, dtype=values.dtype)
        column[rows] = values
        columns[var_name] = column
        depth[rows] = np.where(np.isnan(depth[rows]), zv, depth[rows])
        if var_name in measured_names:
            measured[rows] |= ~np.isnan(values)
    ti_rows = (keys // len(z_uniques)).astype("int64")
    keep = measured & ~np.isnat(times[ti_rows])
    out = {name: column[keep] for name, column in columns.items()}
    out["time"] = times[ti_rows][keep]
    out["latitude"] = lat[ti_rows][keep]
    out["longitude"] = lon[ti_rows][keep]
    out["depth"] = depth[keep]
    return out, record


def batch_table(files: List[Tuple[Dict[str, np.ndarray], Dict[str, str]]]) -> xr.Dataset:
    """Files' rows on ``row``, ordered by UTC day, file and time, and the files on ``seen``.

    A column some files lack is filled there (NaN, or :data:`FLAG_FILL` for flags).
    """
    names: Dict[str, np.dtype] = {}
    for columns, _ in files:
        for name, values in columns.items():
            names[name] = (
                np.promote_types(names[name], values.dtype) if name in names else values.dtype
            )
    lengths = [len(c["time"]) for c, _ in files]
    data = {}
    for name, dtype in names.items():
        parts = [
            columns[name].astype(dtype, copy=False)
            if name in columns
            else np.full(n, np.nan if dtype.kind == "f" else FLAG_FILL, dtype=dtype)
            for (columns, _), n in zip(files, lengths)
        ]
        data[name] = np.concatenate(parts)
    if "time" not in data:
        data["time"] = np.array([], dtype="datetime64[ns]")
    row_file = np.repeat(np.arange(len(files)), lengths)
    order = np.lexsort((data["time"], row_file, data["time"].astype("datetime64[D]")))
    seen = pd.DataFrame([f for _, f in files], columns=list(FILE_COLUMNS))
    return xr.Dataset(
        {
            **{name: ("row", values[order]) for name, values in data.items()},
            "row_file": ("row", row_file[order]),
            **{f"seen_{c}": ("seen", seen[c].to_numpy(object)) for c in FILE_COLUMNS},
        }
    )


def to_dataset(table: xr.Dataset, start_row: int, start_file: int) -> xr.Dataset:
    """A :func:`batch_table` in the store's layout.

    Args:
        table: Rows and files.
        start_row: The group's length on ``observation``.
        start_file: The group's length on ``file``.
    """
    obs = "observation"
    variables = {
        "time": (obs, table["time"].values),
        "file_index": (obs, (table["row_file"].values + start_file).astype("int32")),
    }
    for name in table.data_vars:
        if table[name].dims == ("row",) and name not in ("time", "row_file"):
            variables[name] = (obs, table[name].values)
    for c in FILE_COLUMNS:
        variables[c] = ("file", table[f"seen_{c}"].values.astype(object))
    day_of = table["time"].values.astype("datetime64[D]")
    dates, first, counts = np.unique(day_of, return_index=True, return_counts=True)
    variables["day_date"] = ("day", dates.astype("datetime64[ns]"))
    variables["day_start"] = ("day", (start_row + first).astype("int64"))
    variables["day_count"] = ("day", counts.astype("int64"))
    ds = xr.Dataset(
        variables, attrs={"source": f"OceanSITES GDAC via {BASE_URL}", "license": LICENCE}
    )
    for name in ds.variables:
        if name in DESCRIPTIONS:
            ds[name].attrs.update(DESCRIPTIONS[name])
        elif ds[name].dtype == np.int8:
            ds[name].attrs["_FillValue"] = np.int8(FLAG_FILL)
            kind = "quality flag" if name.endswith("_QC") else "one-character code as ASCII"
            ds[name].attrs["long_name"] = f"{name}: {kind}"
    return ds


def _stored(repo: icechunk.Repository, group: str) -> Tuple[int, int]:
    """A group's length on ``observation`` and on ``file``; zeros if absent."""
    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return 0, 0
    if "file_name" not in node:
        return 0, 0
    return int(node["time"].shape[0]), int(node["file_name"].shape[0])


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
            "title": "OceanSITES reference station time series",
            "source": f"OceanSITES GDAC via {BASE_URL}",
            "license": LICENCE,
            "groups": "one group per OceanSITES site directory",
            multidim.LEDGER_ATTR: [],
        }
    )
    session.commit("oceansites: create store", rebase_with=icechunk.ConflictDetector())


def _download(url: str, temp_dir: pathlib.Path) -> pathlib.Path | None:
    name = url.rsplit("/", 1)[-1]
    return download_one(url, temp_dir / name, retries=5, backoff=2.0, timeout=900)


class OceanSITESProvider(BaseProvider):
    """One year of OceanSITES files (by start date) into ``bkr/obs/oceansites.icechunk``."""

    name = "oceansites"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    names_in_writer = True
    workers = WORKERS
    batch_files = BATCH_FILES

    def __init__(self, config=None, base_url: str = BASE_URL):
        """A provider reading the GDAC at ``base_url`` (:data:`BASE_URL` or a mirror)."""
        super().__init__(config=config)
        self.base_url = base_url.rstrip("/")
        self._index: Tuple[float, pd.DataFrame] | None = None

    def index(self) -> pd.DataFrame:
        """The GDAC index, read at most every :data:`INDEX_TTL` seconds."""
        if self._index is None or time.monotonic() - self._index[0] > INDEX_TTL:
            raw = read_bytes(
                f"{self.base_url}/oceansites_index.txt", retries=5, backoff=2.0, timeout=600
            )
            if raw is None:
                raise RuntimeError(f"{self.name}: no index at {self.base_url}")
            self._index = (time.monotonic(), parse_index(raw.decode("utf-8", errors="replace")))
        return self._index[1]

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Years not in the root ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if str(naive_utc(it).year) not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The year's file URLs once it has settled; :data:`NOTHING` if it has none."""
        year = naive_utc(it).year
        if not settled(year):
            logger.debug(f"{self.name}: {year} has not settled yet")
            return []
        index = self.index()
        years = [file_year(f, s) for f, s in zip(index["file"], index["start"])]
        chosen = index[(np.asarray(years) == year) & index["file"].map(wanted).to_numpy()]
        return [f"{self.base_url}/{f}" for f in chosen["file"]] or [NOTHING]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Download and read files (of one site) into a :func:`batch_table`."""
        temp_dir = pathlib.Path(temp_dir) if temp_dir is not None else pathlib.Path(".")

        def one(url: str):
            remote = "://" in url
            name = url.split("/DATA/", 1)[-1] if "/DATA/" in url else url.rsplit("/", 1)[-1]
            path = _download(url, temp_dir) if remote else pathlib.Path(url)
            if path is None:
                if url_status(url) == 404:
                    logger.warning(f"{self.name}: {url} listed but gone; skipped")
                    return None
                raise RuntimeError(f"{self.name}: could not download {url}")
            try:
                return read_file(path, name=name)
            except (OSError, ValueError, KeyError, IndexError) as exc:
                logger.warning(f"{self.name}: skipped unreadable {url}: {exc}")
                return None
            finally:
                if remote:
                    path.unlink(missing_ok=True)

        with ThreadPoolExecutor(self.workers) as pool:
            files = [f for f in pool.map(one, input_files) if f is not None and f[0]]
        return batch_table(files)

    def run_partition(self, it: pd.Timestamp, check_present: bool = True) -> bool:
        """Fetch the year's files, then write them a site (group) at a time, in batches.

        Each batch of :attr:`batch_files` files is one commit, recorded in the site's
        ledger as ``<year>#<n>``; the year is added to the root ledger at the end.

        Returns:
            True if any rows were written.
        """
        repo = self.get_icechunk_repo()
        key = str(naive_utc(it).year)
        if check_present and not self.missing_timesteps(pd.DatetimeIndex([it])):
            logger.debug(f"{self.name}: {key} already in {self.describe_store()}, skipping")
            return False
        with self.local_tempdir() as temp_dir:
            urls = self.fetch(it, temp_dir=temp_dir)
            if not urls:
                return False
            _ensure_root(repo)
            sites: Dict[str, List[str]] = {}
            for url in urls:
                if url != NOTHING:
                    sites.setdefault(url.split("/DATA/", 1)[1].split("/")[0], []).append(url)
            written = False
            started = time.monotonic()
            for site, site_urls in sorted(sites.items()):
                done = multidim.ledger(repo, site)
                site_urls = sorted(site_urls)
                for b in range(0, len(site_urls), self.batch_files):
                    batch_key = f"{key}#{b // self.batch_files}"
                    if batch_key in done:
                        continue
                    with memory_guard(what=f"{self.name} {key} {site}"):
                        table = self.process(site_urls[b : b + self.batch_files], it, temp_dir)
                    if table.sizes["row"] == 0:
                        if multidim.ledger(repo, site):
                            multidim.mark_written(repo, batch_key, label=self.name, group=site)
                        continue
                    rows, nfiles = _stored(repo, site)
                    written |= multidim.append_partition(
                        repo,
                        to_dataset(table, rows, nfiles),
                        batch_key,
                        label=f"{self.name}/{site}",
                        group=site,
                    )
            multidim.mark_written(repo, key, label=self.name)
            logger.info(
                f"{self.name}: {key} written from {len(urls)} file(s) "
                f"in {time.monotonic() - started:.0f} s"
            )
            return written


def open_oceansites(
    start,
    end,
    site: str | Iterable[str] | None = None,
    bbox: Tuple[float, float, float, float] | None = None,
    variables: Iterable[str] | None = None,
    repo: icechunk.Repository | None = None,
) -> Dict[str, xr.Dataset]:
    """Observations between two times, with their files' attributes, per site.

    Only the days that can hold such times are read, through each site's ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        site: Sites (groups) to read; all by default.
        bbox: Keep only rows inside ``(west, south, east, north)``, degrees.
        variables: Variables to read besides the base columns; all by default.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        ``{site: dataset on observation}``, rows sorted by time; sites with no rows are
        left out.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    root = zarr.open_group(session.store, mode="r")
    groups = sorted(root.group_keys())
    if site is not None:
        chosen = {site} if isinstance(site, str) else set(site)
        groups = [g for g in groups if g in chosen]
    out = {}
    for group in groups:
        store = xr.open_zarr(session.store, group=group, consolidated=False)
        days = store["day_date"].values
        lo, hi = np.datetime64(start.floor("D"), "ns"), np.datetime64(end, "ns")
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
        files = store[list(FILE_COLUMNS)].load()
        attrs = files.isel(file=obs["file_index"].values).rename(file="observation")
        merged = xr.merge([obs, attrs], combine_attrs="override")
        out[group] = merged.isel(observation=np.argsort(merged["time"].values, kind="stable"))
    return out


__all__ = [
    "BASE_URL",
    "EXCLUDED",
    "FIRST_YEAR",
    "INDEX_URL",
    "LICENCE",
    "OceanSITESProvider",
    "SETTLE_DAYS",
    "STORE_PREFIX",
    "batch_table",
    "file_year",
    "open_oceansites",
    "parse_index",
    "read_file",
    "settled",
    "to_dataset",
    "wanted",
]
