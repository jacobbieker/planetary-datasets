"""IMOS moored time series (ANMN and Deep Water Moorings), copied into one ragged store.

Australia's Integrated Marine Observing System (IMOS) publishes its data through the
Australian Ocean Data Network (AODN) in the public bucket ``s3://imos-data`` (region
ap-southeast-2, anonymous). Every instrument deployment on a mooring is one IMOS-convention
NetCDF file (CF, ``featureType = timeSeries``): one ``TIME`` axis, the instrument's
parameters on it, each with a ``<PARAM>_quality_control`` flag (IMOS flags 0-9, 99 fill),
and the mooring's ``LATITUDE``, ``LONGITUDE`` and ``NOMINAL_DEPTH`` as scalars.

Files copied: the quality-controlled (``FV01``) files of

* the Australian National Mooring Network (``IMOS/ANMN/{NRS,NSW,QLD,SA,WA}/<site>/``):
  ``Temperature``, ``CTD_timeseries``, ``Biogeochem_timeseries``, ``Velocity`` and ``Wave``;
* the Deep Water Moorings: the Southern Ocean Time Series (``IMOS/DWM/SOTS/<year>/``,
  every FV01 file, surface meteorology and fluxes included) and the Deep Water Arrays
  (``IMOS/DWM/DA/<site>/``, the same products as ANMN).

Raw (``FV00``) files, ``non-QC`` folders, the per-site aggregated, hourly and gridded
products (FV02, derived from these files), CTD profiles (``Biogeochem_profiles``), the
legacy ``DWM/ASFS`` real-time daily files and the acoustic archives are not copied.

Only variables on ``TIME`` alone are kept (length-one ``LATITUDE``/``LONGITUDE`` axes are
squeezed). An ADCP's velocity profile (``TIME`` x ``HEIGHT_ABOVE_SENSOR``) and a wave
spectrum (``TIME`` x ``FREQUENCY``) are not; their names are listed in the series'
``skipped_variables``. A Velocity file still gives its instrument's 1-D record (single-point
current meters' ``UCUR``/``VCUR``, an ADCP's ``TEMP``, ``PRES_REL``, attitude, ...).

Layout. Like :mod:`~planetary_datasets.providers.observations.globes`, the store is flat,
with three growing dimensions:

* ``observation``: one row per sample of a file: ``time``, ``series_index`` (row on
  ``series``) and the files' parameters, lower-cased (``temp``, ``psal``, ``pres_rel``,
  ``cphl``, ``ucur``, ``wssh``, ...) as float32, NaN where a file lacks the parameter or
  has its fill value; their QC flags (``temp_quality_control``, and SOTS's extra
  ``_quality_control_<test>`` flags) as int8 with 99 for "no flag". Every sample is kept,
  out-of-water ones included: the flags say which are good. Within a commit, rows are
  ordered by time, then series.
* ``series``: one row per file: its name and S3 key, facility, product, site, platform,
  deployment, instrument and serial number, nominal depths, position, the deployment and
  coverage times, ``date_created``, the file's ``license``, ``acknowledgement`` and
  ``citation`` text, which variables it gave and which were skipped.
* ``day``: one row per UTC day of a commit: ``day_date``, ``day_start`` (first row on
  ``observation``) and ``day_count``. A deployment spans months, so a day can have rows in
  several commits; :func:`open_imos_moorings` reads every day row in the window.

Values are float32. The IMOS toolbox writes these parameters as float32; the few float64
sources (some SOTS products) carry far less precision than float32 holds.

Partitions. A partition is a calendar month of deployment starts, read from the file
name's start stamp: all of a file's rows go in with it, whatever months they cover.
Files are appended in batches of about :data:`BATCH_ROWS` rows, one commit each, and a
file already in the store (by name) is never read again, so an interrupted month resumes
where it stopped. Files arrive on the bucket months to years after a deployment starts,
once the mooring has been recovered and the data quality-controlled; a month enters the
ledger (and is skipped from then on) only once :data:`SETTLE_MONTHS` have passed. Until
then running it again appends only the files that appeared since.

Revisions. AODN replaces a file when it is reprocessed; the new file has a new creation
stamp (``_C-...``) in its name. A month run again picks the new file up as a new series
with the same ``file_key``; :func:`open_imos_moorings` keeps only the latest by default.
A settled month is not looked at again unless the provider is made with ``refresh=True``.

Licence: CC BY 4.0 (each file's ``license``). Users must acknowledge IMOS in the form of
each file's ``acknowledgement`` text, kept per series (some sites also name a co-funder,
e.g. Sydney Water for the NSW Ocean Reference Stations).
"""

from __future__ import annotations

import pathlib
import re
from typing import Dict, Iterable, List, Tuple

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_many
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

BUCKET_ROOT = "s3://imos-data"
STORE_PREFIX = "bkr/obs/imos_moorings.icechunk"
#: Prefixes listed for mooring files, relative to the bucket root.
LIST_PREFIXES = (
    "IMOS/ANMN/NRS/",
    "IMOS/ANMN/NSW/",
    "IMOS/ANMN/QLD/",
    "IMOS/ANMN/SA/",
    "IMOS/ANMN/WA/",
    "IMOS/DWM/SOTS/",
    "IMOS/DWM/DA/",
)
#: Product folders copied under ANMN and DWM/DA sites.
PRODUCTS = ("Temperature", "CTD_timeseries", "Biogeochem_timeseries", "Velocity", "Wave")
#: First month with a deployment start (SOTS's 1997 sediment traps).
FIRST_MONTH = "1997-09"
#: Months after a month of deployment starts before it enters the ledger.
SETTLE_MONTHS = 24
#: Rows per commit, roughly: files are added to a batch until it reaches this many.
#: A wide batch (SOTS files bring ~100 columns) of this many rows is ~1 GB in memory.
BATCH_ROWS = 2_000_000
#: Concurrent downloads from the bucket.
WORKERS = 4
#: Seconds a bucket listing is reused before the bucket is listed again.
LISTING_TTL = 24 * 3600
#: IMOS QC fill: no flag.
QC_FILL = 99
NS = "datetime64[ns]"
#: Sample times outside this window are fill values and are dropped.
EARLIEST = "1950-01-01"
LATEST = "2100-01-01"

#: ``IMOS_<facility>_<codes>_<start>_<site>_FV01_<rest>[_END-<end>][_C-<created>][_PARTn].nc``
FILE_RE = re.compile(
    r"^IMOS_(?P<facility>[^_]+)_(?P<codes>[^_]+)_(?P<start>\d{8})(?:T\d{6}Z?)?Z?_"
    r"(?P<site>[^_]+)_FV01_(?P<rest>.+?)"
    r"(?:_END-(?P<end>\d{8})(?:T\d{6}Z?)?Z?)?(?P<created>_C-\d{8}(?:T\d{6}Z?)?Z?)?"
    r"(?:_PART\d+)?\.nc$"
)
#: Global attributes kept on ``series`` as text, by the name stored.
TEXT_ATTRS = {
    "site_code": "site_code",
    "platform_code": "platform_code",
    "deployment_code": "deployment_code",
    "instrument": "instrument",
    "instrument_serial_number": "instrument_serial_number",
    "institution": "institution",
    "principal_investigator": "principal_investigator",
    "title": "title",
    "license": "license",
    "acknowledgement": "acknowledgement",
    "citation": "citation",
    "file_version": "file_version",
}
#: Global attributes kept on ``series`` as numbers.
NUMBER_ATTRS = ("instrument_nominal_depth", "instrument_nominal_height", "site_nominal_depth",
                "instrument_sample_interval")  # fmt: skip
#: Global attributes kept on ``series`` as times.
TIME_ATTRS = (
    "time_coverage_start",
    "time_coverage_end",
    "time_deployment_start",
    "time_deployment_end",
    "date_created",
)
#: Scalar variables kept on ``series``, by the name stored.
SCALARS = {"LATITUDE": "latitude", "LONGITUDE": "longitude", "NOMINAL_DEPTH": "nominal_depth"}
#: Variables never copied to ``observation``.
NOT_COPIED = {"TIME", "TIMESERIES", "LATITUDE", "LONGITUDE", "NOMINAL_DEPTH"}
#: Attributes copied from a source variable.
KEPT_ATTRS = ("units", "long_name", "standard_name", "flag_values", "flag_meanings", "comment")

SERIES_TEXT = (
    "file",
    "file_key",
    "s3_key",
    "facility",
    "product",
    *TEXT_ATTRS.values(),
    "variables",
    "skipped_variables",
    "scalar_variables",
)
SERIES_NUMBERS = ("latitude", "longitude", "nominal_depth", *NUMBER_ATTRS)
SERIES_TIMES = (*TIME_ATTRS, "first_time", "last_time")

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "sample time, UTC"},
    "series_index": {"long_name": "row of this sample's file on the series dimension"},
    "file": {"long_name": "file name on the AODN bucket"},
    "file_key": {"long_name": "file name without its creation stamp: one per deployment"},
    "s3_key": {"long_name": "object key in s3://imos-data"},
    "facility": {"long_name": "IMOS facility and sub-facility, from the file name"},
    "product": {"long_name": "AODN product folder (Temperature, CTD_timeseries, ...)"},
    "variables": {"long_name": "variables of this file copied to observation"},
    "skipped_variables": {"long_name": "variables of this file on more axes than TIME"},
    "scalar_variables": {"long_name": "other scalar variables of the file, name=value"},
    "license": {"long_name": "licence of the file"},
    "acknowledgement": {"long_name": "acknowledgement users of this file must give"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "nominal_depth": {"units": "m", "long_name": "nominal depth of the instrument"},
    "first_time": {"long_name": "first sample time of the file, UTC"},
    "last_time": {"long_name": "last sample time of the file, UTC"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

LICENCE = (
    "CC BY 4.0 (http://creativecommons.org/licenses/by/4.0/). Acknowledge IMOS as each "
    "file's acknowledgement text (series variable acknowledgement) asks."
)
STORE_ATTRS = {
    "title": "IMOS moored time series: ANMN and Deep Water Moorings (FV01)",
    "source": f"{BUCKET_ROOT}/IMOS/ANMN and {BUCKET_ROOT}/IMOS/DWM (AODN)",
    "institution": "Integrated Marine Observing System (IMOS), via AODN",
    "license": LICENCE,
    "acknowledgement": (
        "Data was sourced from Australia's Integrated Marine Observing System (IMOS) - "
        "IMOS is enabled by the National Collaborative Research Infrastructure Strategy "
        "(NCRIS)."
    ),
    "featureType": "timeSeries",
    "Conventions": "CF-1.10",
}


# ---------------------------------------------------------------------------------------
# Listing.


def parse_name(name: str) -> dict | None:
    """The parts of an FV01 file name, or None for a name that is not one.

    Returns:
        ``facility``, ``start`` (the deployment start day), ``end`` (or NaT) and
        ``file_key`` (the name without its ``_C-`` creation stamp).
    """
    match = FILE_RE.match(name)
    if not match:
        return None
    start = pd.to_datetime(match["start"], format="%Y%m%d", errors="coerce")
    if pd.isna(start):
        return None
    end = pd.to_datetime(match["end"], format="%Y%m%d", errors="coerce") if match["end"] else pd.NaT
    key = name.replace(match["created"], "") if match["created"] else name
    return {"facility": match["facility"], "start": start, "end": end, "file_key": key}


def product_of(key: str) -> str | None:
    """The product of an object key if it is a mooring file this store copies, else None.

    ``IMOS/ANMN/<sub>/<site>/<product>/<file>`` and ``IMOS/DWM/DA/<site>/<product>/<file>``
    with a product in :data:`PRODUCTS`, or ``IMOS/DWM/SOTS/<year>/<file>`` (product
    ``SOTS``). Anything deeper (``non-QC``) or elsewhere is not copied.
    """
    parts = key.split("/")
    if not parts[-1].endswith(".nc") or "_FV01_" not in parts[-1]:
        return None
    if len(parts) == 6 and parts[:2] == ["IMOS", "ANMN"] and parts[4] in PRODUCTS:
        return parts[4]
    if len(parts) == 6 and parts[:3] == ["IMOS", "DWM", "DA"] and parts[4] in PRODUCTS:
        return parts[4]
    if len(parts) == 5 and parts[:3] == ["IMOS", "DWM", "SOTS"] and parts[3].isdigit():
        return "SOTS"
    return None


def mooring_files(objects: pd.DataFrame) -> pd.DataFrame:
    """The mooring files among a bucket listing.

    Args:
        objects: ``key`` (relative to the bucket root) and ``size`` per object.

    Returns:
        One row per file copied: ``key``, ``size``, ``file``, ``product``, ``facility``,
        ``start``, ``end``, ``file_key`` and ``month`` (``YYYY-MM`` of ``start``), sorted by
        start and name.
    """
    rows = []
    for key, size in zip(objects["key"], objects["size"]):
        product = product_of(key)
        if product is None:
            continue
        name = key.rsplit("/", 1)[-1]
        parts = parse_name(name)
        if parts is None:
            logger.debug(f"imos_moorings: {key} does not follow the IMOS file naming; skipped")
            continue
        rows.append({"key": key, "size": int(size), "file": name, "product": product, **parts})
    columns = ["key", "size", "file", "product", "facility", "start", "end", "file_key"]
    out = pd.DataFrame(rows, columns=columns)
    out["month"] = pd.to_datetime(out["start"]).dt.strftime("%Y-%m")
    return out.sort_values(["start", "file"], kind="stable").reset_index(drop=True)


def list_objects(root: str, prefixes: Iterable[str] = LIST_PREFIXES) -> pd.DataFrame:
    """Every object under ``prefixes`` of ``root`` (the bucket, or a local copy of it).

    Returns:
        ``key`` (relative to ``root``) and ``size``.
    """
    import fsspec

    if root.startswith("s3://"):
        fs = fsspec.filesystem("s3", anon=True)
        base = root[len("s3://") :].rstrip("/")
    else:
        fs = fsspec.filesystem("file")
        base = str(pathlib.Path(root).resolve())
    rows = []
    for prefix in prefixes:
        path = f"{base}/{prefix}".rstrip("/")
        if not fs.exists(path):
            continue
        for full, info in fs.find(path, detail=True).items():
            rows.append((full[len(base) + 1 :].lstrip("/"), int(info.get("size") or 0)))
    return pd.DataFrame(rows, columns=["key", "size"])


# ---------------------------------------------------------------------------------------
# Reading one file.

_UNIT_SECONDS = {"day": 86400.0, "hour": 3600.0, "minute": 60.0, "second": 1.0}


def decode_time(values: np.ndarray, units: str) -> np.ndarray:
    """CF ``<unit>s since <epoch>`` times as datetime64[ns], rounded to the millisecond.

    Raises:
        ValueError: For units this cannot read.
    """
    match = re.match(r"^\s*(day|hour|minute|second)s?\s+since\s+(.+?)\s*(?:UTC|Z)?\s*$", units)
    if not match:
        raise ValueError(f"time units {units!r} not understood")
    stamp = pd.Timestamp(match.group(2))
    epoch = np.datetime64(stamp.tz_localize(None) if stamp.tzinfo else stamp, "ns")
    seconds = np.asarray(values, dtype="float64") * _UNIT_SECONDS[match.group(1)]
    millis = np.round(seconds * 1000.0)
    out = np.full(millis.shape, np.datetime64("NaT", "ns"), dtype=NS)
    # Fill values (999999 days and the like) fall outside the window and read as NaT.
    epoch_ms = epoch.astype("datetime64[ms]").astype("int64")
    lo = np.datetime64(EARLIEST, "ms").astype("int64") - epoch_ms
    hi = np.datetime64(LATEST, "ms").astype("int64") - epoch_ms
    ok = np.isfinite(millis) & (millis >= lo) & (millis < hi)
    out[ok] = epoch + millis[ok].astype("int64").astype("timedelta64[ms]")
    return out


def _attr_text(value) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace").strip()
    if isinstance(value, np.ndarray):
        return " ".join(str(v) for v in value.ravel())
    return str(value).strip()


def _attr_time(value) -> np.datetime64:
    stamp = pd.to_datetime(_attr_text(value), errors="coerce", utc=True)
    return (
        np.datetime64("NaT", "ns")
        if pd.isna(stamp)
        else np.datetime64(stamp.tz_localize(None), "ns")
    )


def _is_flag(name: str, variable) -> bool:
    return "_quality_control" in name and variable.dtype.kind in "iu"


def _kept_attrs(variable) -> dict:
    out = {}
    for name in KEPT_ATTRS:
        if name in variable.ncattrs():
            value = variable.getncattr(name)
            out[name] = value.tolist() if isinstance(value, np.ndarray) else (
                value.item() if isinstance(value, np.generic) else value
            )  # fmt: skip
    return out


def read_mooring_file(path: str | pathlib.Path) -> Tuple[dict, Dict[str, tuple]]:
    """One IMOS FV01 time-series file as its series metadata and its columns.

    Args:
        path: The NetCDF file.

    Returns:
        ``(series, columns)``: the series row (the :data:`SERIES_TEXT`,
        :data:`SERIES_NUMBERS` and :data:`SERIES_TIMES` fields that come from the file),
        and ``{name: (values, attrs)}`` with ``time`` and every variable on ``TIME`` alone,
        lower-cased: float32 with NaN for fill, flags int8 with :data:`QC_FILL` for fill.
        Rows without a valid time are dropped.

    Raises:
        ValueError: The file has no ``TIME`` axis or its units cannot be read.
    """
    import netCDF4

    with netCDF4.Dataset(str(path)) as nc:
        if "TIME" not in nc.variables or "TIME" not in nc.dimensions:
            raise ValueError("no TIME axis")
        attrs = {k: nc.getncattr(k) for k in nc.ncattrs()}
        time_var = nc.variables["TIME"]
        time_var.set_auto_mask(True)
        raw_times = np.ma.filled(np.ma.asarray(time_var[:], dtype="float64"), np.nan)
        times = decode_time(raw_times.reshape(-1), time_var.getncattr("units"))
        keep = ~np.isnat(times)
        columns: Dict[str, tuple] = {"time": (times[keep], {})}
        series: dict = {name: "" for name in SERIES_TEXT}
        series.update({name: np.nan for name in SERIES_NUMBERS})
        skipped, scalars = [], []
        for name, variable in nc.variables.items():
            dims = tuple(
                d for d in variable.dimensions if len(nc.dimensions[d]) != 1 or d == "TIME"
            )
            if name in SCALARS and not dims:
                variable.set_auto_mask(True)
                value = np.ma.filled(np.ma.asarray(variable[:], dtype="float64"), np.nan)
                series[SCALARS[name]] = float(np.ravel(value)[0]) if value.size else np.nan
                continue
            if name in NOT_COPIED:
                if name in SCALARS and dims == ("TIME",):
                    skipped.append(name)
                continue
            if not dims:
                if variable.dtype.kind in "iuf":
                    value = np.ravel(variable[:])
                    if value.size == 1 and not np.ma.is_masked(value[0]):
                        scalars.append(f"{name}={value[0]}")
                continue
            if dims != ("TIME",):
                if "TIME" in dims and "_quality_control" not in name:
                    skipped.append(name)
                continue
            if variable.dtype.kind not in "iuf":
                skipped.append(name)
                continue
            kept = _kept_attrs(variable)
            if _is_flag(name, variable):
                variable.set_auto_mask(False)
                raw = np.asarray(variable[:]).reshape(-1)
                fill = (
                    variable.getncattr("_FillValue")
                    if "_FillValue" in variable.ncattrs()
                    else QC_FILL
                )
                values = np.where(raw == fill, QC_FILL, raw).astype("int64")
                odd = (values < -128) | (values > 127)
                if odd.any():
                    logger.warning(
                        f"{name}: {int(odd.sum())} flag(s) beyond int8 read as {QC_FILL}"
                    )
                    values[odd] = QC_FILL
                values = values.astype("int8")
                kept["_FillValue"] = QC_FILL
            else:
                variable.set_auto_mask(True)
                data = np.ma.asarray(variable[:]).reshape(-1)
                dtype = "float64" if variable.dtype.kind in "iu" else "float32"
                values = np.ma.filled(data.astype("float64"), np.nan).astype(dtype)
            columns[name.lower()] = (values[keep], kept)
    for key, field in TEXT_ATTRS.items():
        if key in attrs:
            series[field] = _attr_text(attrs[key])
    for key in NUMBER_ATTRS:
        if key in attrs:
            series[key] = pd.to_numeric(_attr_text(attrs[key]), errors="coerce")
    for key in TIME_ATTRS:
        series[key] = _attr_time(attrs[key]) if key in attrs else np.datetime64("NaT", "ns")
    kept_times = columns["time"][0]
    series["first_time"] = kept_times.min() if kept_times.size else np.datetime64("NaT", "ns")
    series["last_time"] = kept_times.max() if kept_times.size else np.datetime64("NaT", "ns")
    series["variables"] = " ".join(n for n in columns if n != "time")
    series["skipped_variables"] = " ".join(skipped)
    series["scalar_variables"] = " ".join(scalars)
    return series, columns


# ---------------------------------------------------------------------------------------
# Assembling a batch.


def _fill_for(values: np.ndarray):
    return QC_FILL if values.dtype.kind in "iu" else np.nan


def batch_dataset(
    files: List[Tuple[dict, Dict[str, tuple]]], series_offset: int, row_offset: int
) -> xr.Dataset:
    """Several read files as one commit's ``observation``, ``series`` and ``day`` rows.

    Args:
        files: :func:`read_mooring_file` results, with the series rows completed (``file``,
            ``s3_key``, ``product``, ...).
        series_offset: The store's length on ``series``, where these files' rows go.
        row_offset: The store's length on ``observation``.

    Returns:
        The rows, ordered by time, then series.
    """
    sizes = [len(columns["time"][0]) for _, columns in files]
    names = list(dict.fromkeys(n for _, columns in files for n in columns))
    data: Dict[str, xr.Variable] = {}
    for name in names:
        like_values, like_attrs = next(c[name] for _, c in files if name in c)
        dtype = np.result_type(*[c[name][0].dtype for _, c in files if name in c])
        pieces = [
            c[name][0].astype(dtype, copy=False) if name in c else
            np.full(size, _fill_for(like_values), dtype=dtype)
            for (_, c), size in zip(files, sizes)
        ]  # fmt: skip
        data[name] = xr.Variable("observation", np.concatenate(pieces), like_attrs)
    index = np.repeat(np.arange(len(files), dtype="int32") + series_offset, sizes)
    order = np.lexsort((index, data["time"].values))
    obs = {name: var[order] for name, var in data.items()}
    obs["series_index"] = xr.Variable("observation", index[order])
    days = obs["time"].values.astype("datetime64[D]").astype(NS)
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    ds = xr.Dataset(obs)
    ds["day_date"] = ("day", day_dates)
    ds["day_start"] = ("day", (row_offset + day_first).astype("int64"))
    ds["day_count"] = ("day", day_counts.astype("int64"))
    table = [s for s, _ in files]
    for name in SERIES_TEXT:
        ds[name] = ("series", np.array([str(s.get(name, "")) for s in table], dtype=object))
    for name in SERIES_NUMBERS:
        ds[name] = ("series", np.array([s.get(name, np.nan) for s in table], dtype="float64"))
    for name in SERIES_TIMES:
        ds[name] = ("series", np.array([s.get(name) for s in table], dtype=NS))
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    return ds


def _stored(repo: icechunk.Repository) -> Tuple[set, int, int]:
    """Files in the store, and its lengths on ``series`` and ``observation``."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return set(), 0, 0
    if "file" not in group or "time" not in group:
        return set(), 0, 0
    files = {str(name) for name in np.asarray(group["file"][:]).tolist()}
    return files, int(group["file"].shape[0]), int(group["time"].shape[0])


def month_settled(month: str, now: pd.Timestamp | None = None) -> bool:
    """Whether :data:`SETTLE_MONTHS` have passed since the start of ``month``."""
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    return pd.Timestamp(f"{month}-01") + pd.DateOffset(months=SETTLE_MONTHS) <= now


class ImosMooringsProvider(BaseProvider):
    """One month of IMOS mooring deployments into ``bkr/obs/imos_moorings.icechunk``.

    :meth:`fetch` downloads the month's files not yet in the store; :meth:`process` lists
    them; :meth:`write_to_icechunk` reads them in batches of about :data:`BATCH_ROWS` rows
    and commits each, so a month of large deployments never sits in memory at once.

    Args:
        config: The configuration; defaults to the process-wide one.
        root: The bucket (:data:`BUCKET_ROOT`) or a local directory laid out like it.
        refresh: Run months already in the ledger again, adding files that have appeared
            (or been reprocessed) since.
        listing: A bucket listing (``key``, ``size``) to use instead of listing ``root``.
    """

    name = "imos_moorings"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    names_in_writer = True
    #: Reading is done by write_to_icechunk, a batch at a time.
    guard_memory = False

    def __init__(
        self,
        config=None,
        root: str = BUCKET_ROOT,
        refresh: bool = False,
        listing: pd.DataFrame | None = None,
    ):
        """A provider reading ``root``."""
        super().__init__(config=config)
        self.root = root.rstrip("/")
        self.refresh = refresh
        self._listing = listing
        self._files: pd.DataFrame | None = None

    def files(self) -> pd.DataFrame:
        """The mooring files of the bucket (:func:`mooring_files`), listed once a day."""
        if self._files is not None:
            return self._files
        if self._listing is not None:
            self._files = mooring_files(self._listing)
            return self._files
        cache = self.config.data_dir / "imos" / "moorings_listing.parquet"
        fresh = cache.is_file() and (
            pd.Timestamp.now().timestamp() - cache.stat().st_mtime < LISTING_TTL
        )
        if fresh and self.root == BUCKET_ROOT:
            objects = pd.read_parquet(cache)
        else:
            objects = list_objects(self.root)
            logger.info(f"{self.name}: listed {len(objects)} object(s) under {self.root}")
            if self.root == BUCKET_ROOT:
                cache.parent.mkdir(parents=True, exist_ok=True)
                objects.to_parquet(cache.with_suffix(".tmp"), index=False)
                cache.with_suffix(".tmp").replace(cache)
        self._files = mooring_files(objects)
        return self._files

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Months not in the ledger (every month with ``refresh``)."""
        if self.refresh:
            return list(desired)
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The month's files not yet in the store, downloaded into ``temp_dir``.

        A settled month with nothing left to add is recorded in the ledger here.
        """
        month = f"{naive_utc(it):%Y-%m}"
        files = self.files()
        files = files[files["month"] == month]
        stored, _, _ = _stored(self.get_icechunk_repo())
        new = files[~files["file"].isin(stored)].drop_duplicates("file")
        self._month_files = new.set_index("file")
        if new.empty:
            if month_settled(month):
                self._close(month)
            logger.info(f"{self.name}: {month}: {len(files)} file(s), none new")
            return []
        logger.info(f"{self.name}: {month}: {len(new)} new file(s) of {len(files)}")
        uris = [f"{self.root}/{key}" for key in new["key"]]
        if not self.root.startswith("s3://"):
            return uris
        if temp_dir is None:
            raise ValueError("fetch needs a temp_dir to download into")
        paths = download_many(
            uris,
            pathlib.Path(temp_dir) / "imos",
            workers=WORKERS,
            retries=5,
            backoff=5.0,
            storage_options={"anon": True},
        )
        if len(paths) != len(uris):
            raise RuntimeError(f"{self.name}: {month}: {len(uris) - len(paths)} download(s) failed")
        return [str(p) for p in paths]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The month's local files, on ``file``: read by :meth:`write_to_icechunk`."""
        ds = xr.Dataset({"path": ("file", np.array(input_files, dtype=object))})
        ds.attrs["imos_month"] = f"{naive_utc(it):%Y-%m}"
        return ds

    def _series_row(self, path: str, series: dict) -> dict:
        name = pathlib.Path(path).name
        row = self._month_files.loc[name]
        series.update(
            file=name,
            file_key=row["file_key"],
            s3_key=row["key"],
            facility=row["facility"],
            product=row["product"],
        )
        return series

    def _batches(self, paths: List[str]) -> Iterable[List[tuple]]:
        batch, rows = [], 0
        for path in paths:
            try:
                series, columns = read_mooring_file(path)
            except (OSError, ValueError, KeyError, IndexError) as exc:
                logger.warning(f"{self.name}: skipped unreadable {pathlib.Path(path).name}: {exc}")
                continue
            batch.append((self._series_row(path, series), columns))
            rows += len(columns["time"][0])
            if rows >= BATCH_ROWS:
                yield batch
                batch, rows = [], 0
        if batch:
            yield batch

    def _close(self, month: str) -> None:
        repo = self.get_icechunk_repo()
        if multidim.ledger(repo) or _stored(repo)[1]:
            multidim.mark_written(repo, month, label=self.name)
            logger.info(f"{self.name}: {month} settled; recorded in the ledger")

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Read the month's files a batch at a time and append each batch in one commit.

        The month enters the ledger once it has settled (:data:`SETTLE_MONTHS`).

        Returns:
            True if rows were written.
        """
        month = processed.attrs["imos_month"]
        paths = [str(p) for p in processed["path"].values]
        wrote = False
        for batch in self._batches(paths):
            _, n_series, n_rows = _stored(repo)
            ds = batch_dataset(batch, n_series, n_rows)
            if n_series == 0:
                ds.attrs.update(STORE_ATTRS)
            flags = [
                n
                for n in ds.data_vars
                if ds[n].dims == ("observation",) and ds[n].dtype.kind in "iu"
            ]
            floats = [
                n
                for n in ds.data_vars
                if ds[n].dims == ("observation",) and ds[n].dtype.kind == "f"
            ]
            multidim.append_partition(
                repo, ds, None, label=f"{self.name} {month}",
                keep_dtypes=[*flags, *floats, "series_index", "day_start", "day_count",
                             *SERIES_NUMBERS],
            )  # fmt: skip
            wrote = True
            rows = ds.sizes["observation"]
            logger.info(f"{self.name}: {month}: wrote {len(batch)} file(s), {rows} row(s)")
        if month_settled(month):
            self._close(month)
        return wrote


def open_imos_moorings(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    variables: Iterable[str] | None = None,
    latest_only: bool = True,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Samples between two times, with their files' attributes, as one table.

    Only the day rows that hold such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only moorings inside ``(west, south, east, north)``, degrees.
        variables: Observation variables to read (with ``time``); default all.
        latest_only: Drop the rows of a file a reprocessed version (same ``file_key``,
            later in the store) replaced.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` ordered by time, with the series' ``file``,
        ``site_code``, ``deployment_code``, ``instrument``, ``latitude``, ``longitude`` and
        ``nominal_depth``.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    group = zarr.open_group(session.store, mode="r")
    # Flags keep their int8 99 fill rather than becoming float NaN.
    store = xr.open_zarr(session.store, consolidated=False, mask_and_scale=False)
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
    first = np.asarray(group["day_start"][:])[wanted]
    count = np.asarray(group["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    obs_names = [n for n in store.data_vars if store[n].dims == ("observation",)]
    if variables is not None:
        wanted_vars = {"time", "series_index", *variables}
        obs_names = [n for n in obs_names if n in wanted_vars]
    obs = store[obs_names]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    meta = ["file", "file_key", "site_code", "deployment_code", "instrument", "latitude",
            "longitude", "nominal_depth"]  # fmt: skip
    series = store[meta].load()
    index = obs["series_index"].values.astype("int64")
    if latest_only:
        keys = [str(key) for key in series["file_key"].values.tolist()]
        latest = pd.Series(np.arange(len(keys))).groupby(keys).transform("max").to_numpy()
        keep &= latest[index] == index
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = series["latitude"].values[index], series["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = series.isel(series=obs["series_index"].values.astype("int64")).rename(
        series="observation"
    )
    out = xr.merge([obs, attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "BUCKET_ROOT",
    "FIRST_MONTH",
    "ImosMooringsProvider",
    "SETTLE_MONTHS",
    "STORE_PREFIX",
    "batch_dataset",
    "decode_time",
    "list_objects",
    "mooring_files",
    "open_imos_moorings",
    "parse_name",
    "product_of",
    "read_mooring_file",
]
