"""Generic ERDDAP tabledap ingest: discovery, polite requests and two ragged layouts.

Many in-situ networks publish through ERDDAP's ``tabledap`` service: the IOOS glider DAC,
the IOOS sensor catalogue, EMODnet Physics, OOI, Saildrone missions on PMEL's server.
Each server lists its datasets in ``allDatasets``; each dataset is a flat table (one row
per observation) with ``time``, ``latitude``, ``longitude``, usually a vertical
coordinate, a platform id and any number of data variables, each with CF attributes and,
often, a QC flag variable named in ``ancillary_variables``. This module does the work
those networks share; a network is a small subclass that names its server, store and
dataset filters (see :class:`ErddapTabledapProvider`).

Requests. A partition is one calendar month. For every dataset whose ``minTime`` /
``maxTime`` overlaps the month, one ``.nc`` request asks for the month
(``time>=start&time<end``); the netCDF carries the dataset's global and variable
attributes, so no separate metadata request is needed. Each server gets at most
:data:`HOST_CONCURRENCY` requests at once from a process, 429 and 5xx answers are retried
after the server's ``Retry-After`` or an exponential backoff, and ERDDAP's "no matching
results" (HTTP 404 with that text) is an empty answer, not an error, as is a 500 that only
wraps the 404 of the server it proxies (:data:`UPSTREAM_NOT_FOUND_MARKERS`). A request the server
refuses as too large (HTTP 413) is split into two halves of its window, recursively down
to :data:`MIN_SPLIT`; the halves are half-open like the month, so a row on a boundary is
in exactly one piece, and a dataset's pieces are read back as one response. A dataset that
still fails after every attempt is skipped with a warning; if more than
:data:`MAX_FAILED_FRACTION` of a batch fails the batch raises, so an outage is retried
rather than recorded as empty.

Point layout (:class:`ErddapTabledapProvider`). For stations, moorings and trajectories.
Datasets hold different variables, so the store is long ("tidy"): one row per value,

* ``observation``: ``time``, ``series_index`` (row on ``series``), ``latitude``,
  ``longitude``, ``z`` (the dataset's vertical coordinate as published, NaN if it has
  none), ``value`` and ``qc`` (the value's QC flag as published, NaN where it has none).
  Missing values (NaN or the variable's fill) are not stored.
* ``series``: one row per (dataset, platform, variable): ``series_dataset_index``,
  ``platform_code`` (the ``timeseries_id`` / ``trajectory_id`` value, or the dataset id),
  ``variable`` (the ERDDAP variable name), ``standard_name``, ``long_name``, ``units`` and
  ``qc_variable``. Written when first seen and never changed.
* ``dataset``: one row per ERDDAP dataset: ``dataset_id``, ``title``, ``institution``,
  ``cdm_data_type``, ``license``, platform attributes and how its vertical coordinate is
  defined (``z_variable``, ``z_standard_name``, ``z_units``, ``z_positive``).
* ``day``: ``day_date``, ``day_start``, ``day_count``: a run of ``observation`` rows of one
  UTC day. A day may have several runs (one per batch, see below);
  :func:`open_points` reads only the runs of the days asked for.

Profile layout (:class:`ErddapProfileProvider`). For gliders and other profilers, with a
fixed set of variables per level, as CF contiguous ragged arrays:

* ``profile``: ``profile_dataset_index``, the profile variables (``time``, ``latitude``,
  ``longitude``, ``profile_id``, ...) and ``profile_level_start`` /
  ``profile_level_count``, its run of rows on ``level``.
* ``level``: the level variables (depth, pressure, temperature, ... and their QC flags),
  NaN where a dataset lacks one.
* ``dataset`` as above, and ``day`` indexing runs of ``profile`` rows.

Batches. A month of a large network does not fit in memory at once (the IOOS sensor
catalogue is ~14,000 active datasets). Its datasets are split into
:attr:`ErddapTabledapProvider.batches` fixed hash buckets of the dataset id, each written
in its own commit and ledgered as ``YYYY-MM/bNN``; the month itself (``YYYY-MM``) is
ledgered once every bucket is. A bucket's members depend only on the dataset id, so a
retried month resumes where it stopped without writing a dataset twice.

Values are kept as published: numeric values as float64 (narrowed losslessly by
:mod:`~planetary_datasets.common.multidim`), QC flags as published, times as naive UTC.
Licences differ per dataset and are kept verbatim in ``license``; each network also
records its overall terms in the store's ``license`` attribute.

Known gap: a dataset published after its months were ledgered (a delayed-mode glider
deployment released a year later, say) is not picked up by those months.
"""

from __future__ import annotations

import csv
import io
import pathlib
import re
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from typing import Dict, Iterable, List, Mapping, Sequence
from urllib.parse import quote, unquote, urlsplit

import icechunk
import numpy as np
import pandas as pd
import requests
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

#: ERDDAP answers a query that matched nothing with HTTP 404 and this in the body.
NO_RESULTS_MARKER = "your query produced no matching results"
#: A proxying ERDDAP (erddap.sensors.ioos.us, for erddap.sensors.axds.co) answers HTTP 500
#: with both of these in the body when the server behind it has no file for the window: an
#: empty answer, not an outage. ism-aoos-backyardbuoys-dease-inl's 2001 months, among
#: others, got it on every attempt and failed their batch on every pass (2026-12-29).
UPSTREAM_NOT_FOUND_MARKERS = ("http status code=404", "filenotfoundexception")
#: Requests in flight to one server from one process.
HOST_CONCURRENCY = 2
#: Statuses worth retrying: rate limiting and server-side trouble.
RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
#: Attempts per request, and the base of the exponential backoff between them, seconds.
ATTEMPTS = 6
BACKOFF = 5.0
#: Longest wait honoured from a ``Retry-After`` header, seconds.
MAX_RETRY_AFTER = 600.0
#: Shortest window a request refused as too large (HTTP 413) is split down to.
MIN_SPLIT = pd.Timedelta(1, "h")
#: Share of a batch's datasets that may fail outright before the batch raises.
MAX_FAILED_FRACTION = 0.1
#: Seconds a server's ``allDatasets`` listing is reused before it is taken again.
CATALOGUE_TTL = 6 * 3600
#: :meth:`ErddapTabledapProvider.fetch`'s input for a settled month with no datasets.
EMPTY_SOURCE = "empty:"
#: Dataset attribute carrying the partition label to the writer.
PARTITION_ATTR = "erddap_partition"

#: Name patterns of QC / ancillary variables, which are never stored as values.
QC_NAME = re.compile(
    r"(_qc|_qc_agg|_qc_tests|_qc_results|_qartod_results|_qartod_executed|_flag|_flags)$"
    r"|^qartod_|_QC$",
    re.IGNORECASE,
)
#: Variables that carry metadata rather than measurements (glider instrument containers).
METADATA_NAME = re.compile(r"^(instrument_.*|platform|crs|station|trajectory|profile)$")
#: Global attributes kept per dataset, as ``dataset`` variables of the same name.
DATASET_ATTRS = (
    "title",
    "institution",
    "cdm_data_type",
    "license",
    "platform",
    "platform_type",
    "wmo_platform_code",
    "wmo_id",
    "creator_name",
)

_SLOTS: Dict[str, threading.BoundedSemaphore] = {}
_SLOTS_LOCK = threading.Lock()


class ErddapRequestError(RuntimeError):
    """A tabledap request that failed after every attempt."""


class ErddapTooLargeError(ErddapRequestError):
    """The server refused a request as too large (HTTP 413, "Payload Too Large")."""


def host_slots(url: str) -> threading.BoundedSemaphore:
    """The semaphore limiting this process to :data:`HOST_CONCURRENCY` requests per host."""
    host = urlsplit(url).hostname or ""
    with _SLOTS_LOCK:
        if host not in _SLOTS:
            _SLOTS[host] = threading.BoundedSemaphore(HOST_CONCURRENCY)
        return _SLOTS[host]


def retry_after(response: requests.Response, default: float) -> float:
    """Seconds to wait before retrying: the server's ``Retry-After`` or ``default``."""
    header = response.headers.get("Retry-After")
    if not header:
        return default
    try:
        seconds = float(header)
    except ValueError:
        try:
            when = parsedate_to_datetime(header)
        except (TypeError, ValueError):
            return default
        seconds = (when - pd.Timestamp.now(tz="UTC").to_pydatetime()).total_seconds()
    return float(min(max(seconds, 0.0), MAX_RETRY_AFTER))


def erddap_get(
    url: str,
    dest: pathlib.Path | None = None,
    timeout: float = 600.0,
    attempts: int = ATTEMPTS,
    backoff: float = BACKOFF,
    session: requests.Session | None = None,
) -> bytes | pathlib.Path | None:
    """GET a tabledap URL politely, to ``dest`` or into memory.

    At most :data:`HOST_CONCURRENCY` requests per host are in flight. 429 and 5xx answers
    and transport errors are retried, after ``Retry-After`` when the server sends one.
    ERDDAP's 404 "no matching results" is an empty answer, and so is a 500 wrapping the 404
    of the server a proxying ERDDAP forwards to. Downloads land on a ``.part``
    file renamed into place once complete.

    Args:
        url: The request.
        dest: File to write the body to; None returns the body.
        timeout: Seconds per attempt.
        attempts: Attempts before giving up.
        backoff: Base seconds of the exponential backoff.
        session: HTTP session to reuse.

    Returns:
        ``dest`` or the body, or None when the query matched nothing.

    Raises:
        ErddapTooLargeError: The server refused the request as too large (HTTP 413).
        ErddapRequestError: Every attempt failed, or the server refused the request (any
            other 4xx).
    """
    http = session or requests
    last = ""
    for attempt in range(1, attempts + 1):
        wait = backoff * 2 ** (attempt - 1)
        try:
            with host_slots(url), http.get(url, timeout=timeout, stream=True) as response:
                if response.status_code == 404 and NO_RESULTS_MARKER in response.text.lower():
                    return None
                if response.status_code == 500 and all(
                    marker in response.text.lower() for marker in UPSTREAM_NOT_FOUND_MARKERS
                ):
                    logger.debug(f"erddap: {url}: the proxied server has no file; empty")
                    return None
                if response.status_code in RETRY_STATUSES:
                    last = f"HTTP {response.status_code}: {response.text[:200]!r}"
                    wait = retry_after(response, wait)
                elif response.status_code == 413:
                    raise ErddapTooLargeError(f"{url}: HTTP 413: {response.text[:300]!r}")
                elif response.status_code != 200:
                    raise ErddapRequestError(
                        f"{url}: HTTP {response.status_code}: {response.text[:300]!r}"
                    )
                elif dest is None:
                    return response.content
                else:
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    part = dest.with_name(dest.name + ".part")
                    with open(part, "wb") as handle:
                        for chunk in response.iter_content(chunk_size=1 << 20):
                            handle.write(chunk)
                    part.replace(dest)
                    return dest
        except requests.RequestException as exc:
            last = repr(exc)
        if attempt < attempts:
            logger.debug(f"erddap: attempt {attempt}/{attempts} for {url}: {last}; {wait:.0f} s")
            time.sleep(wait)
    raise ErddapRequestError(f"{url}: failed after {attempts} attempts: {last}")


# ---------------------------------------------------------------------- discovery


@dataclass(frozen=True)
class ErddapDataset:
    """One tabledap dataset as ``allDatasets`` lists it."""

    dataset_id: str
    title: str = ""
    institution: str = ""
    cdm_data_type: str = ""
    min_time: pd.Timestamp | None = None
    max_time: pd.Timestamp | None = None

    def overlaps(self, start: pd.Timestamp, end: pd.Timestamp) -> bool:
        """Whether the dataset's time range meets ``[start, end)``.

        A dataset that states no range at all has no ``time`` axis to request by and is
        left out; one open at either end is taken to run on.
        """
        if self.min_time is None and self.max_time is None:
            return False
        lo_ok = self.min_time is None or self.min_time < end
        hi_ok = self.max_time is None or self.max_time >= start
        return lo_ok and hi_ok


CATALOGUE_COLUMNS = ("datasetID", "title", "institution", "cdm_data_type", "minTime", "maxTime")


def catalogue_url(server: str) -> str:
    """``allDatasets`` request for every table dataset on ``server``."""
    return (
        f"{server.rstrip('/')}/tabledap/allDatasets.csv?{','.join(CATALOGUE_COLUMNS)}"
        f"&dataStructure=%22table%22"
    )


def _time_or_none(text: str) -> pd.Timestamp | None:
    if not text or text.lower() == "nan":
        return None
    try:
        return naive_utc(pd.Timestamp(text))
    except ValueError:
        return None


def parse_catalogue(text: str) -> List[ErddapDataset]:
    """Datasets from an ``allDatasets.csv`` answer (header, units row, rows)."""
    rows = list(csv.reader(io.StringIO(text)))
    if not rows:
        return []
    header = rows[0]
    out = []
    for row in rows[2:]:
        record = dict(zip(header, row))
        dataset_id = record.get("datasetID", "")
        if not dataset_id or dataset_id == "allDatasets":
            continue
        out.append(
            ErddapDataset(
                dataset_id=dataset_id,
                title=record.get("title", ""),
                institution=record.get("institution", ""),
                cdm_data_type=record.get("cdm_data_type", ""),
                min_time=_time_or_none(record.get("minTime", "")),
                max_time=_time_or_none(record.get("maxTime", "")),
            )
        )
    return out


def list_datasets(server: str) -> List[ErddapDataset]:
    """Every table dataset on ``server``."""
    body = erddap_get(catalogue_url(server), timeout=300)
    return parse_catalogue(body.decode("utf-8") if body else "")


def select_datasets(
    catalogue: Iterable[ErddapDataset],
    start: pd.Timestamp,
    end: pd.Timestamp,
    cdm_data_types: Sequence[str] | None = None,
    include: str | None = None,
    exclude: str | None = None,
) -> List[ErddapDataset]:
    """The datasets of ``catalogue`` to request for ``[start, end)``.

    Args:
        catalogue: From :func:`list_datasets`.
        start: Window start, inclusive.
        end: Window end, exclusive.
        cdm_data_types: Keep only these ``cdm_data_type`` values; None keeps all.
        include: Keep only dataset ids matching this regular expression (``re.search``).
        exclude: Drop dataset ids matching this regular expression.

    Returns:
        The datasets, sorted by id.
    """
    inc = re.compile(include) if include else None
    exc = re.compile(exclude) if exclude else None
    out = [
        d
        for d in catalogue
        if (cdm_data_types is None or d.cdm_data_type in cdm_data_types)
        and (inc is None or inc.search(d.dataset_id))
        and (exc is None or not exc.search(d.dataset_id))
        and d.overlaps(start, end)
    ]
    return sorted(out, key=lambda d: d.dataset_id)


def tabledap_url(
    server: str,
    dataset_id: str,
    start: pd.Timestamp,
    end: pd.Timestamp,
    variables: Sequence[str] | None = None,
    fmt: str = ".nc",
) -> str:
    """A tabledap request for ``[start, end)`` of one dataset, every variable by default."""
    names = quote(",".join(variables), safe=",") if variables else ""
    lo = quote(f"{naive_utc(start):%Y-%m-%dT%H:%M:%SZ}")
    hi = quote(f"{naive_utc(end):%Y-%m-%dT%H:%M:%SZ}")
    return (
        f"{server.rstrip('/')}/tabledap/{quote(dataset_id)}{fmt}?{names}&time%3E={lo}&time%3C{hi}"
    )


_WINDOW = re.compile(r"&time%3E=([^&]*)&time%3C([^&]*)")


def window_of(url: str) -> tuple[pd.Timestamp, pd.Timestamp]:
    """The ``[start, end)`` a :func:`tabledap_url` asks for."""
    match = _WINDOW.search(url)
    if match is None:
        raise ValueError(f"no time window in {url}")
    lo, hi = (naive_utc(pd.Timestamp(unquote(g))) for g in match.groups())
    return lo, hi


def with_window(url: str, start: pd.Timestamp, end: pd.Timestamp) -> str:
    """``url`` asking for ``[start, end)`` instead of its own window."""
    lo = quote(f"{naive_utc(start):%Y-%m-%dT%H:%M:%SZ}")
    hi = quote(f"{naive_utc(end):%Y-%m-%dT%H:%M:%SZ}")
    return _WINDOW.sub(lambda _: f"&time%3E={lo}&time%3C{hi}", url, count=1)


def dataset_id_of(url: str) -> str:
    """The dataset id a :func:`tabledap_url` asks for."""
    path = urlsplit(url).path
    name = path.rsplit("/", 1)[-1]
    return unquote(name.rsplit(".", 1)[0])


def bucket_of(dataset_id: str, batches: int) -> int:
    """The fixed batch a dataset is written in: a hash of its id."""
    return zlib.crc32(dataset_id.encode()) % max(1, batches)


# ---------------------------------------------------------------------- reading


def open_response(paths: str | pathlib.Path | Sequence[str | pathlib.Path]) -> xr.Dataset:
    """A tabledap ``.nc`` answer, loaded, every variable a data variable on ``row``.

    Several paths are pieces of one dataset's window in time order (see
    :meth:`ErddapTabledapProvider._download`); their rows are concatenated.
    """
    if isinstance(paths, (str, pathlib.Path)):
        paths = [paths]
    pieces = []
    for path in paths:
        with xr.open_dataset(path) as handle:
            ds = handle.load()
        ds = ds.reset_coords()
        if "row" not in ds.dims and ds.dims:
            ds = ds.rename({next(iter(ds.dims)): "row"})
        pieces.append(ds)
    if len(pieces) == 1:
        return pieces[0]
    return xr.concat(
        pieces,
        dim="row",
        data_vars="minimal",
        coords="minimal",
        compat="override",
        join="outer",
        combine_attrs="override",
    )


def _attr(ds: xr.Dataset, name: str, key: str) -> str:
    value = ds[name].attrs.get(key, "") if name in ds else ""
    return str(value) if value is not None else ""


def find_axis(ds: xr.Dataset, axis: str, names: Sequence[str], standard: Sequence[str]) -> str:
    """The variable serving as one axis: by ``axis``, then standard name, then name."""
    for name in ds.data_vars:
        if str(ds[name].attrs.get("axis", "")).upper() == axis:
            return str(name)
    for name in ds.data_vars:
        if ds[name].attrs.get("standard_name") in standard:
            return str(name)
    for name in names:
        if name in ds:
            return name
    return ""


def roles(ds: xr.Dataset) -> Dict[str, str]:
    """Which variables are ``time``, ``latitude``, ``longitude``, ``z`` and ``platform``.

    ``platform`` is the ``timeseries_id`` or ``trajectory_id`` variable; a missing role
    maps to an empty string.
    """
    platform = ""
    for cf_role in ("timeseries_id", "trajectory_id"):
        found = [n for n in ds.data_vars if ds[n].attrs.get("cf_role") == cf_role]
        if found:
            platform = str(found[0])
            break
    return {
        "time": "time" if "time" in ds else find_axis(ds, "T", ("TIME",), ("time",)),
        "latitude": find_axis(ds, "Y", ("latitude", "LATITUDE"), ("latitude",)),
        "longitude": find_axis(ds, "X", ("longitude", "LONGITUDE"), ("longitude",)),
        "z": find_axis(ds, "Z", ("z", "depth", "altitude", "DEPTH"), ("altitude", "depth")),
        "platform": platform,
    }


def qc_variables(ds: xr.Dataset) -> set[str]:
    """Every variable that is a QC flag or other ancillary of another."""
    named = {
        a
        for name in ds.data_vars
        for a in str(ds[name].attrs.get("ancillary_variables", "")).split()
        if a in ds
    }
    patterned = {str(n) for n in ds.data_vars if QC_NAME.search(str(n))}
    flagged = {
        str(n)
        for n in ds.data_vars
        if str(ds[n].attrs.get("standard_name", "")).endswith(("quality_flag", "status_flag"))
    }
    return named | patterned | flagged


def qc_for(ds: xr.Dataset, name: str) -> str:
    """The QC flag variable of ``name``: its aggregate flag where it has several."""
    named = [a for a in str(ds[name].attrs.get("ancillary_variables", "")).split() if a in ds]
    candidates = named + [f"{name}_qc_agg", f"{name}_qc", f"{name}_QC"]
    for suffix in ("_qc_agg", "_qc", "_QC", ""):
        for candidate in candidates:
            if candidate in ds and candidate.endswith(suffix) and candidate != name:
                if ds[candidate].dtype.kind in "iuf" and not candidate.endswith("_qc_tests"):
                    return candidate
    return ""


def value_variables(ds: xr.Dataset, exclude: Iterable[str] = ()) -> List[str]:
    """Numeric measurement variables: not an axis, a platform id, QC or metadata."""
    taken = {v for v in roles(ds).values() if v} | qc_variables(ds) | set(exclude)
    return [
        str(n)
        for n in ds.data_vars
        if str(n) not in taken
        and not METADATA_NAME.match(str(n))
        and ds[n].dtype.kind in "iuf"
        and not ds[n].attrs.get("cf_role")
    ]


def _float(values: np.ndarray, attrs: Mapping | None = None) -> np.ndarray:
    """Values as float64, with any fill the decoder left in place as NaN."""
    out = np.asarray(values).astype("float64")
    for key in ("_FillValue", "missing_value"):
        fill = (attrs or {}).get(key)
        if fill is not None:
            for f in np.atleast_1d(fill):
                out[out == float(f)] = np.nan
    return out


def _strings(values: np.ndarray) -> np.ndarray:
    out = []
    for v in np.asarray(values).ravel():
        if isinstance(v, bytes):
            v = v.decode("utf-8", "replace")
        out.append("" if v is None or (isinstance(v, float) and np.isnan(v)) else str(v))
    return np.array(out, dtype=object)


def _times(values: np.ndarray) -> np.ndarray:
    values = np.asarray(values)
    if values.dtype.kind == "M":
        return values.astype("datetime64[ns]")
    return pd.to_datetime(values, utc=True).tz_convert(None).to_numpy("datetime64[ns]")


def dataset_record(ds: xr.Dataset, dataset_id: str, attrs: Sequence[str]) -> Dict[str, str]:
    """A dataset's row on ``dataset``: chosen global attributes and its vertical axis."""
    found = roles(ds)
    z = found["z"]
    record = {"dataset_id": dataset_id}
    for key in attrs:
        value = ds.attrs.get(key, "")
        record[key] = str(value) if value is not None else ""
    record.update(
        z_variable=z,
        z_standard_name=_attr(ds, z, "standard_name"),
        z_units=_attr(ds, z, "units"),
        z_positive=_attr(ds, z, "positive"),
    )
    return record


def platform_codes(ds: xr.Dataset, name: str, dataset_id: str) -> np.ndarray:
    """Each row's platform id, from the ``name`` variable, else the dataset id.

    A numeric id is written without a fractional part when it is whole, and is used only
    when it tells platforms apart (differs between rows): the IOOS sensor catalogue's
    ``station`` is a byte holding 127 on every row, which the dataset id names better.
    Missing ids (empty, or the variable's fill) fall back to the dataset id.
    """
    n = ds.sizes.get("row", 0)
    if not name:
        return np.full(n, dataset_id, dtype=object)
    values = ds[name].values
    if values.dtype.kind in "iuf":
        numbers = _float(values, ds[name].attrs)
        if np.unique(numbers[~np.isnan(numbers)]).size <= 1:
            return np.full(n, dataset_id, dtype=object)
        out = np.array(
            ["" if np.isnan(v) else (str(int(v)) if v == int(v) else repr(v)) for v in numbers],
            dtype=object,
        )
    else:
        out = _strings(values)
    out[out == ""] = dataset_id
    return out


#: Columns of a response in the point layout, before series are numbered.
POINT_COLUMNS = ("time", "latitude", "longitude", "z", "value", "qc")
SERIES_COLUMNS = ("platform_code", "variable", "standard_name", "long_name", "units",
                  "qc_variable")  # fmt: skip


def to_long(
    ds: xr.Dataset, dataset_id: str, exclude: Iterable[str] = ()
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """One response as long rows and the series they belong to.

    Returns:
        ``(rows, series)``: rows carry :data:`POINT_COLUMNS` plus ``series_key`` (row on
        ``series``); ``series`` carries ``dataset_id`` and :data:`SERIES_COLUMNS`.
    """
    found = roles(ds)
    n = ds.sizes.get("row", 0)
    empty = (
        pd.DataFrame({c: pd.Series(dtype="float64") for c in (*POINT_COLUMNS, "series_key")}),
        pd.DataFrame({c: pd.Series(dtype=object) for c in ("dataset_id", *SERIES_COLUMNS)}),
    )
    if n == 0 or not found["time"]:
        return empty
    times = _times(ds[found["time"]].values)

    def column(role: str) -> np.ndarray:
        name = found[role]
        if not name:
            return np.full(n, np.nan)
        return _float(ds[name].values, ds[name].attrs)

    lat, lon, z = column("latitude"), column("longitude"), column("z")
    platforms = platform_codes(ds, found["platform"], dataset_id)
    codes, uniques = pd.factorize(platforms)
    frames, series = [], []
    for name in value_variables(ds, exclude):
        values = _float(ds[name].values, ds[name].attrs)
        keep = ~np.isnan(values) & ~np.isnat(times)
        if not keep.any():
            continue
        qc_name = qc_for(ds, name)
        qc = _float(ds[qc_name].values, ds[qc_name].attrs) if qc_name else np.full(n, np.nan)
        attrs = ds[name].attrs
        base = len(series)
        present = np.unique(codes[keep])
        for code in present:
            series.append(
                {
                    "dataset_id": dataset_id,
                    "platform_code": str(uniques[code]),
                    "variable": name,
                    "standard_name": str(attrs.get("standard_name", "")),
                    "long_name": str(attrs.get("long_name", "")),
                    "units": str(attrs.get("units", "")),
                    "qc_variable": qc_name,
                }
            )
        key = np.full(len(uniques), -1, dtype="int64")
        key[present] = base + np.arange(len(present))
        frames.append(
            pd.DataFrame(
                {
                    "time": times[keep],
                    "latitude": lat[keep],
                    "longitude": lon[keep],
                    "z": z[keep],
                    "value": values[keep],
                    "qc": qc[keep],
                    "series_key": key[codes[keep]],
                }
            )
        )
    if not frames:
        return empty
    return pd.concat(frames, ignore_index=True), pd.DataFrame(series)


# ---------------------------------------------------------------------- store state


def stored_column(repo: icechunk.Repository, name: str, dtype=object) -> np.ndarray:
    """One stored array, whole; empty when the store or the array does not exist."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return np.array([], dtype=dtype)
    if name not in group:
        return np.array([], dtype=dtype)
    return np.asarray(group[name][:]).astype(dtype)


def stored_length(repo: icechunk.Repository, name: str) -> int:
    """Length of one stored array along its first dimension; 0 when absent."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return 0
    return int(group[name].shape[0]) if name in group else 0


def _index_rows(known: Sequence, incoming: Sequence) -> tuple[np.ndarray, np.ndarray]:
    """Rows of ``incoming`` in ``known`` extended by its new entries, and which are new."""
    index = pd.Index(list(known))
    seen = pd.Index(list(incoming))
    new = np.flatnonzero(~seen.isin(index))
    # A key may repeat in ``incoming``: only its first appearance is new.
    first = ~pd.Index(seen[new]).duplicated()
    new = new[first]
    full = index.append(seen[new])
    return full.get_indexer(seen), new


def series_keys(dataset_index, platform_code, variable) -> List[str]:
    """One string per series identifying it: dataset row, platform and variable."""
    return [
        f"{int(d)}\x1f{p}\x1f{v}"
        for d, p, v in zip(np.asarray(dataset_index), platform_code, variable)
    ]


def _dataset_table(records: List[Dict[str, str]], new: np.ndarray, attrs: Sequence[str]):
    columns = ("dataset_id", *attrs, "z_variable", "z_standard_name", "z_units", "z_positive")
    return {
        c: ("dataset", np.array([str(records[i].get(c, "")) for i in new], dtype=object))
        for c in columns
    }


def day_runs(days: np.ndarray, start: int) -> Dict[str, tuple]:
    """``day`` index rows for rows ordered by day, starting at ``start`` in the store."""
    if days.size == 0:
        dates = np.array([], dtype="datetime64[ns]")
        return {
            "day_date": ("day", dates),
            "day_start": ("day", np.array([], "int64")),
            "day_count": ("day", np.array([], "int64")),
        }
    change = np.flatnonzero(np.diff(days.astype("int64"))) + 1
    starts = np.concatenate([[0], change])
    counts = np.diff(np.concatenate([starts, [days.size]]))
    return {
        "day_date": ("day", days[starts].astype("datetime64[ns]")),
        "day_start": ("day", (starts + start).astype("int64")),
        "day_count": ("day", counts.astype("int64")),
    }


POINT_DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "observation time, UTC"},
    "series_index": {"long_name": "row of this value's series on the series dimension"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "z": {"long_name": "vertical coordinate as the dataset publishes it (see z_* on dataset)"},
    "value": {"long_name": "measured value, in its series' units"},
    "qc": {"long_name": "QC flag of the value as published (see qc_variable); NaN if none"},
    "series_dataset_index": {"long_name": "row of this series' dataset on the dataset dimension"},
    "platform_code": {"long_name": "platform id: the timeseries/trajectory id, or dataset id"},
    "variable": {"long_name": "ERDDAP variable name"},
    "qc_variable": {"long_name": "ERDDAP variable the qc column was read from"},
    "dataset_id": {"long_name": "ERDDAP datasetID"},
    "license": {"long_name": "the dataset's licence, verbatim"},
    "day_date": {"long_name": "UTC day of this run of rows"},
    "day_start": {"long_name": "first row of this run"},
    "day_count": {"long_name": "rows in this run"},
}


# ---------------------------------------------------------------------- provider


def month_start(it) -> pd.Timestamp:
    """The first instant of ``it``'s calendar month."""
    return naive_utc(it).normalize().replace(day=1)


class ErddapTabledapProvider(BaseProvider):
    """One month of a network's ERDDAP tabledap datasets, in the point layout.

    A network subclass sets :attr:`name`, :attr:`store_prefix`, :attr:`server`,
    :attr:`license` and, as needed, the discovery filters and :attr:`batches`.

    Attributes:
        server: ERDDAP base URL, ending ``/erddap``.
        license: The network's terms, recorded in the store's ``license`` attribute.
        cdm_data_types: ``cdm_data_type`` values requested; None for every one.
        include: Regular expression a dataset id must match; None for any.
        exclude: Regular expression a dataset id must not match; None for none.
        exclude_variables: Variable names never stored as values.
        batches: Hash buckets a month's datasets are written in; see the module notes.
        settle_days: Days after a month ends before it is requested.
        workers: Threads requesting at once; each server still sees at most
            :data:`HOST_CONCURRENCY`.
        request_timeout: Seconds per request attempt.
        dataset_attrs: Global attributes kept on ``dataset``.
    """

    append_dim = "observation"
    names_in_writer = True
    server: str = ""
    license: str = ""
    cdm_data_types: Sequence[str] | None = None
    include: str | None = None
    exclude: str | None = None
    exclude_variables: Sequence[str] = ()
    batches: int = 1
    settle_days: int = 7
    workers: int = HOST_CONCURRENCY
    request_timeout: float = 900.0
    dataset_attrs: Sequence[str] = DATASET_ATTRS
    #: Dimension the ``day`` index points into.
    indexed_dim = "observation"

    def __init__(self, config=None):
        """A provider whose server listing is taken on first use."""
        super().__init__(config=config)
        self._catalogue: tuple[float, List[ErddapDataset]] | None = None

    # ------------------------------------------------------------ bookkeeping

    @staticmethod
    def label(it) -> str:
        """The ledger label of ``it``'s month, ``YYYY-MM``."""
        return f"{month_start(it):%Y-%m}"

    def settled(self, it, now: pd.Timestamp | None = None) -> bool:
        """Whether ``it``'s month ended :attr:`settle_days` ago."""
        now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
        end = month_start(it) + pd.offsets.MonthBegin(1)
        return now - end >= pd.Timedelta(self.settle_days, "D")

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Months not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if self.label(it) not in done]

    # ------------------------------------------------------------ discovery

    def catalogue(self) -> List[ErddapDataset]:
        """The server's table datasets, listed at most every :data:`CATALOGUE_TTL` s."""
        now = time.monotonic()
        if self._catalogue is None or now - self._catalogue[0] > CATALOGUE_TTL:
            self._catalogue = (now, list_datasets(self.server))
            logger.info(f"{self.name}: {len(self._catalogue[1])} table dataset(s) listed")
        return self._catalogue[1]

    def datasets_for(self, it) -> List[ErddapDataset]:
        """Datasets of this network whose time range meets ``it``'s month."""
        start = month_start(it)
        end = start + pd.offsets.MonthBegin(1)
        return select_datasets(
            self.catalogue(), start, end, self.cdm_data_types, self.include, self.exclude
        )

    def request_variables(self, dataset: ErddapDataset) -> Sequence[str] | None:
        """Variables requested from ``dataset``; None asks for every one."""
        return None

    # ------------------------------------------------------------ contract

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The month's request URLs, one per dataset, once it has settled.

        Nothing is downloaded here: :meth:`process` requests the URLs, so that a month too
        large for memory can be processed a batch at a time.
        """
        if not self.settled(it):
            logger.debug(f"{self.name}: {self.label(it)} has not settled yet")
            return []
        start = month_start(it)
        end = start + pd.offsets.MonthBegin(1)
        urls = [
            tabledap_url(self.server, d.dataset_id, start, end, self.request_variables(d))
            for d in self.datasets_for(it)
        ]
        return urls or [EMPTY_SOURCE]

    def _download(self, url: str, temp_dir: pathlib.Path) -> tuple[str, List[pathlib.Path]]:
        """One dataset's window as files in time order; none if it has no rows.

        A request refused as too large is split in two halves of its window, recursively
        down to :data:`MIN_SPLIT`. The halves are half-open, ``[start, mid)`` and
        ``[mid, end)``, so every row is in exactly one piece.

        Raises:
            ErddapRequestError: A request failed, or a piece of :data:`MIN_SPLIT` or
                less was still too large.
        """
        dataset_id = dataset_id_of(url)
        stem = re.sub(r"[^A-Za-z0-9_.-]", "_", dataset_id)
        paths: List[pathlib.Path] = []

        def get(piece: str, start: pd.Timestamp, end: pd.Timestamp, tag: str) -> None:
            try:
                path = erddap_get(piece, temp_dir / f"{stem}{tag}.nc", timeout=self.request_timeout)
            except ErddapTooLargeError:
                if end - start <= MIN_SPLIT:
                    raise
                mid = (start + (end - start) / 2).floor("s")
                logger.info(f"{self.name}: {dataset_id} {start} to {end} too large; split")
                get(with_window(piece, start, mid), start, mid, f"{tag}@0")
                get(with_window(piece, mid, end), mid, end, f"{tag}@1")
                return
            if path is not None:
                paths.append(path)

        try:
            get(url, *window_of(url), "")
        except ErddapRequestError:
            for path in paths:
                path.unlink(missing_ok=True)
            raise
        return dataset_id, paths

    def download_all(
        self, urls: Sequence[str], temp_dir: pathlib.Path
    ) -> List[tuple[str, List[pathlib.Path]]]:
        """Request every URL, at most :data:`HOST_CONCURRENCY` per server at once.

        Returns:
            ``(dataset_id, paths)`` for each dataset that has rows in the window: one
            file, or the pieces of a request split for being too large, in time order.

        Raises:
            ErddapRequestError: More than :data:`MAX_FAILED_FRACTION` of them failed.
        """
        urls = [u for u in urls if u != EMPTY_SOURCE]
        done: List[tuple[str, List[pathlib.Path]]] = []
        failed: List[str] = []

        def one(url: str):
            try:
                return self._download(url, temp_dir)
            except ErddapRequestError as exc:
                logger.warning(f"{self.name}: {exc}")
                failed.append(dataset_id_of(url))
                return None

        with ThreadPoolExecutor(max(1, self.workers)) as pool:
            for result in pool.map(one, urls):
                if result is not None and result[1]:
                    done.append(result)
        if failed and len(failed) > MAX_FAILED_FRACTION * len(urls):
            raise ErddapRequestError(
                f"{self.name}: {len(failed)} of {len(urls)} request(s) failed: {failed[:10]}"
            )
        if failed:
            logger.warning(f"{self.name}: skipped {len(failed)} failed dataset(s): {failed}")
        return done

    def read_one(self, dataset_id: str, paths: Sequence[pathlib.Path]):
        """One response, as :func:`to_long` makes it, with its dataset record."""
        ds = open_response(paths)
        rows, series = to_long(ds, dataset_id, self.exclude_variables)
        return rows, series, dataset_record(ds, dataset_id, self.dataset_attrs)

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Request the URLs and gather them into one batch table.

        The table is in the store's layout save for indices into ``series`` and
        ``dataset``, which depend on the store and are set by :meth:`write_to_icechunk`.
        Each response is read and released as it arrives.
        """
        temp_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.config.scratch_dir
        start = month_start(it)
        end = start + pd.offsets.MonthBegin(1)
        rows, series, records = [], [], []
        for dataset_id, paths in self.download_all(input_files, temp_dir):
            try:
                r, s, record = self.read_one(dataset_id, paths)
            except (OSError, ValueError, KeyError) as exc:
                logger.warning(f"{self.name}: skipped unreadable {dataset_id}: {exc}")
                continue
            finally:
                for path in paths:
                    path.unlink(missing_ok=True)
            if r.empty:
                continue
            times = r["time"].to_numpy("datetime64[ns]")
            r = r[(times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))]
            r = r.assign(series_key=r["series_key"] + sum(len(x) for x in series))
            rows.append(r)
            series.append(s)
            records.append(record)
        table = self.point_table(rows, series, records)
        table.attrs[PARTITION_ATTR] = self.label(it)
        logger.info(
            f"{self.name}: {table.sizes.get('row', 0)} value(s) of {len(records)} "
            f"dataset(s) for {self.label(it)}"
        )
        return table

    def point_table(
        self, rows: List[pd.DataFrame], series: List[pd.DataFrame], records: List[Dict]
    ) -> xr.Dataset:
        """Batch rows on ``row``, their series on ``seen``, dataset records on ``seen_ds``."""
        if rows:
            obs = pd.concat(rows, ignore_index=True)
            seen = pd.concat(series, ignore_index=True)
        else:
            obs = pd.DataFrame({c: pd.Series(dtype="float64") for c in POINT_COLUMNS})
            obs["time"] = obs["time"].astype("datetime64[ns]")
            obs["series_key"] = pd.Series(dtype="int64")
            columns = ("dataset_id", *SERIES_COLUMNS)
            seen = pd.DataFrame({c: pd.Series(dtype=object) for c in columns})
        obs["day"] = obs["time"].dt.floor("D") if len(obs) else obs["time"]
        obs = obs.sort_values(["day", "series_key", "time"], kind="stable")
        obs = obs.drop_duplicates(["series_key", "time", "z"], keep="first")
        ds = xr.Dataset(
            {
                **{c: ("row", obs[c].to_numpy()) for c in (*POINT_COLUMNS, "day")},
                "series_key": ("row", obs["series_key"].to_numpy("int64")),
                **{f"seen_{c}": ("seen", seen[c].to_numpy(object)) for c in seen.columns},
            }
        )
        ds["time"] = ds["time"].astype("datetime64[ns]")
        ds["day"] = ds["day"].astype("datetime64[ns]")
        ds.attrs["records"] = records
        return ds

    # ------------------------------------------------------------ writing

    def store_attrs(self) -> Dict[str, str]:
        """Attributes of a new store."""
        return {
            "title": f"{self.name}: ERDDAP tabledap datasets from {self.server}",
            "source": self.server,
            "license": self.license,
            "layout": "erddap point layout; see planetary_datasets.providers.observations.erddap",
        }

    def _stored_datasets(self, repo) -> np.ndarray:
        return stored_column(repo, "dataset_id")

    def to_store_layout(self, table: xr.Dataset, repo: icechunk.Repository) -> xr.Dataset:
        """A batch table with indices into what ``repo`` already holds."""
        records = table.attrs.get("records", [])
        ds_ids, ds_new = _index_rows(
            self._stored_datasets(repo), [r["dataset_id"] for r in records]
        )
        dataset_of = dict(zip([r["dataset_id"] for r in records], ds_ids))
        seen_ds = np.array([dataset_of[d] for d in table["seen_dataset_id"].values], "int64")
        stored_keys = series_keys(
            stored_column(repo, "series_dataset_index", "int64"),
            stored_column(repo, "platform_code"),
            stored_column(repo, "variable"),
        )
        keys = series_keys(
            seen_ds, table["seen_platform_code"].values, table["seen_variable"].values
        )
        series_rows, series_new = _index_rows(stored_keys, keys)
        start = stored_length(repo, "time")
        obs = "observation"
        ds = xr.Dataset(
            {
                "time": (obs, table["time"].values),
                "series_index": (obs, series_rows[table["series_key"].values].astype("int32")),
                **{c: (obs, table[c].values.astype("float64")) for c in POINT_COLUMNS[1:]},
                "series_dataset_index": ("series", seen_ds[series_new].astype("int32")),
                **{
                    c: ("series", table[f"seen_{c}"].values[series_new].astype(object))
                    for c in SERIES_COLUMNS
                },
                **_dataset_table(records, ds_new, self.dataset_attrs),
                **day_runs(table["day"].values, start),
            }
        )
        for name, attrs in POINT_DESCRIPTIONS.items():
            if name in ds:
                ds[name].attrs.update(attrs)
        ds.attrs = self.store_attrs()
        return ds

    def rows_in(self, table: xr.Dataset) -> int:
        """Rows a batch table would append."""
        return int(table.sizes.get("row", 0))

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append one batch (or month) and ledger it; an empty one is only ledgered.

        Returns:
            True if rows were written.
        """
        label = processed.attrs[PARTITION_ATTR]
        if self.rows_in(processed) == 0:
            # A ledger on a store with no arrays would be replaced by its first append.
            if multidim.ledger(repo):
                multidim.mark_written(repo, label, label=self.name)
            return False
        return multidim.append_partition(
            repo, self.to_store_layout(processed, repo), label, label=self.name
        )

    def run_partition(self, it: pd.Timestamp, check_present: bool = True) -> bool:
        """Request, read and write one month, a hash bucket of datasets at a time.

        Each bucket is ledgered as ``YYYY-MM/bNN`` when written, and the month as
        ``YYYY-MM`` once every bucket is, so an interrupted month resumes at its first
        unwritten bucket.

        Returns:
            True if any rows were written.
        """
        repo = self.get_icechunk_repo()
        month = self.label(it)
        done = multidim.ledger(repo)
        if check_present and month in done:
            logger.debug(f"{self.name}: {month} already in {self.store_path}")
            return False
        with self.local_tempdir() as temp_dir:
            urls = self.fetch(it, temp_dir=temp_dir)
            if not urls:
                return False
            by_bucket: Dict[int, List[str]] = {}
            for url in urls:
                if url != EMPTY_SOURCE:
                    by_bucket.setdefault(bucket_of(dataset_id_of(url), self.batches), []).append(
                        url
                    )
            written = False
            empty: List[str] = []
            for bucket in range(self.batches):
                part = f"{month}/b{bucket:02d}" if self.batches > 1 else month
                if part in done:
                    continue
                members = by_bucket.get(bucket, [])
                logger.info(f"{self.name}: {part}: {len(members)} dataset(s)")
                table = self.process(members, it, temp_dir=temp_dir)
                table.attrs[PARTITION_ATTR] = part
                if self.write_to_icechunk(repo, table):
                    written = True
                elif part not in multidim.ledger(repo):
                    empty.append(part)
            # Empty buckets met before the store existed could not be ledgered then.
            if multidim.ledger(repo):
                for part in empty:
                    multidim.mark_written(repo, part, label=self.name)
                if self.batches > 1:
                    multidim.mark_written(repo, month, label=self.name)
            return written


# ---------------------------------------------------------------------- profile layout


class ErddapProfileProvider(ErddapTabledapProvider):
    """One month of profile datasets (gliders, profilers) in the profile layout.

    Attributes:
        profile_variables: Variables constant over a profile, stored on ``profile``. The
            first that is present of ``profile_id`` names the profile key.
        level_variables: Variables stored on ``level``; absent ones are NaN.
    """

    append_dim = "profile"
    indexed_dim = "profile"
    profile_variables: Sequence[str] = ("profile_id", "time", "latitude", "longitude")
    level_variables: Sequence[str] = ("depth", "pressure", "temperature", "salinity")

    def request_variables(self, dataset: ErddapDataset) -> Sequence[str] | None:
        """Every variable: a dataset lacking one of the listed ones would refuse the query."""
        return None

    def read_one(self, dataset_id: str, paths: Sequence[pathlib.Path]):
        """One response as profile rows and level rows, with its dataset record."""
        ds = open_response(paths)
        return (*to_profiles(ds, self.profile_variables, self.level_variables),
                dataset_record(ds, dataset_id, self.dataset_attrs))  # fmt: skip

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Request the URLs and gather their profiles, in time order, into one table."""
        temp_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.config.scratch_dir
        start = month_start(it)
        end = start + pd.offsets.MonthBegin(1)
        profiles, levels, records = [], [], []
        for dataset_id, paths in self.download_all(input_files, temp_dir):
            try:
                p, lv, record = self.read_one(dataset_id, paths)
            except (OSError, ValueError, KeyError) as exc:
                logger.warning(f"{self.name}: skipped unreadable {dataset_id}: {exc}")
                continue
            finally:
                for path in paths:
                    path.unlink(missing_ok=True)
            times = p["time"].to_numpy("datetime64[ns]")
            inside = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
            if not inside.any():
                continue
            p = p[inside].assign(dataset_key=len(records))
            profiles.append(p)
            levels.append(lv)
            records.append(record)
        table = self.profile_table(profiles, levels, records)
        table.attrs[PARTITION_ATTR] = self.label(it)
        logger.info(
            f"{self.name}: {table.sizes.get('prow', 0)} profile(s), "
            f"{table.sizes.get('lrow', 0)} level(s) of {len(records)} dataset(s) "
            f"for {self.label(it)}"
        )
        return table

    def profile_table(
        self, profiles: List[pd.DataFrame], levels: List[Dict[str, np.ndarray]], records
    ) -> xr.Dataset:
        """Profiles on ``prow`` (time order) and their levels, contiguous, on ``lrow``."""
        if profiles:
            prof = pd.concat(profiles, ignore_index=True)
        else:
            prof = pd.DataFrame(
                {
                    **{c: pd.Series(dtype="float64") for c in self.profile_variables},
                    "time": pd.Series(dtype="datetime64[ns]"),
                    "src_start": pd.Series(dtype="int64"),
                    "src_count": pd.Series(dtype="int64"),
                    "dataset_key": pd.Series(dtype="int64"),
                }
            )
        offsets = np.cumsum([0] + [len(next(iter(lv.values()))) for lv in levels])
        prof["src_start"] = (
            prof["src_start"].to_numpy("int64") + offsets[prof["dataset_key"].to_numpy("int64")]
            if len(prof)
            else prof["src_start"]
        )
        prof = prof.sort_values(["time", "dataset_key"], kind="stable").reset_index(drop=True)
        take = (
            np.concatenate(
                [np.arange(s, s + c) for s, c in zip(prof["src_start"], prof["src_count"])]
            )
            if len(prof)
            else np.array([], "int64")
        )
        level_cols = {}
        for name in self.level_variables:
            parts = [lv[name] for lv in levels]
            if any(part.dtype.kind == "M" for part in parts):
                # A dataset lacking a time variable gave NaN for it; make that NaT.
                parts = [
                    part
                    if part.dtype.kind == "M"
                    else np.full(part.size, np.datetime64("NaT", "ns"))
                    for part in parts
                ]
            whole = np.concatenate(parts) if parts else np.array([], "float64")
            level_cols[name] = ("lrow", whole[take])
        counts = prof["src_count"].to_numpy("int64")
        data = {
            **{c: ("prow", prof[c].to_numpy()) for c in self.profile_variables},
            "dataset_key": ("prow", prof["dataset_key"].to_numpy("int64")),
            "level_start": (
                "prow",
                np.concatenate([[0], np.cumsum(counts)[:-1]]).astype("int64")
                if counts.size
                else np.array([], "int64"),
            ),
            "level_count": ("prow", counts),
            **level_cols,
        }
        ds = xr.Dataset(data)
        ds["time"] = ds["time"].astype("datetime64[ns]")
        ds.attrs["records"] = records
        return ds

    def rows_in(self, table: xr.Dataset) -> int:
        """Profiles a batch table would append."""
        return int(table.sizes.get("prow", 0))

    def to_store_layout(self, table: xr.Dataset, repo: icechunk.Repository) -> xr.Dataset:
        """A batch table with dataset indices and level offsets into ``repo``."""
        records = table.attrs.get("records", [])
        ds_ids, ds_new = _index_rows(
            self._stored_datasets(repo), [r["dataset_id"] for r in records]
        )
        profile_start = stored_length(repo, "profile_level_start")
        level_start = stored_length(repo, self.level_variables[0])
        days = table["time"].values.astype("datetime64[D]").astype("datetime64[ns]")
        ds = xr.Dataset(
            {
                **{c: ("profile", table[c].values) for c in self.profile_variables},
                "profile_dataset_index": (
                    "profile",
                    ds_ids[table["dataset_key"].values].astype("int32"),
                ),
                "profile_level_start": ("profile", table["level_start"].values + level_start),
                "profile_level_count": ("profile", table["level_count"].values.astype("int32")),
                **{c: ("level", table[c].values) for c in self.level_variables},
                **_dataset_table(records, ds_new, self.dataset_attrs),
                **day_runs(days, profile_start),
            }
        )
        for name, attrs in POINT_DESCRIPTIONS.items():
            if name in ds and name not in self.profile_variables:
                ds[name].attrs.update(attrs)
        ds["profile_level_start"].attrs["long_name"] = "first row of this profile on level"
        ds["profile_level_count"].attrs["long_name"] = "rows of this profile on level"
        ds["day_start"].attrs["long_name"] = "first row of this run on profile"
        ds.attrs = {**self.store_attrs(), "layout": "erddap profile layout (CF contiguous ragged)"}
        return ds


def to_profiles(
    ds: xr.Dataset, profile_variables: Sequence[str], level_variables: Sequence[str]
) -> tuple[pd.DataFrame, Dict[str, np.ndarray]]:
    """One response's profiles and its level columns, in the response's row order.

    A profile is a run of rows sharing the ``profile_id`` (cf_role) value, or failing
    that the profile ``time``. Its profile variables are taken from its first row.

    Returns:
        ``(profiles, levels)``: one row per profile with ``profile_variables``,
        ``src_start`` and ``src_count`` (its rows in ``levels``); ``levels`` maps each
        level variable to an array over the response's rows (float64, or datetime64 for
        times), NaN where the dataset lacks it.
    """
    n = ds.sizes.get("row", 0)
    key_name = next((str(v) for v in ds.data_vars if ds[v].attrs.get("cf_role") == "profile_id"),
                    "profile_id" if "profile_id" in ds else "time")  # fmt: skip
    if n == 0 or key_name not in ds or "time" not in ds:
        empty = pd.DataFrame(
            {
                **{c: pd.Series(dtype="float64") for c in profile_variables},
                "time": pd.Series(dtype="datetime64[ns]"),
                "src_start": pd.Series(dtype="int64"),
                "src_count": pd.Series(dtype="int64"),
            }
        )
        return empty, {c: np.array([], "float64") for c in level_variables}
    keys = ds[key_name].values
    times = _times(ds["time"].values)
    # Rows are grouped by profile (stable), keeping their order within it.
    codes, _ = pd.factorize(pd.Series(keys).astype(str) + "|" + pd.Series(times).astype(str))
    order = np.argsort(codes, kind="stable")
    sorted_codes = codes[order]
    starts = np.flatnonzero(np.concatenate([[True], sorted_codes[1:] != sorted_codes[:-1]]))
    counts = np.diff(np.concatenate([starts, [n]]))
    first_rows = order[starts]

    def as_column(name: str, rows: np.ndarray) -> np.ndarray:
        if name not in ds:
            return np.full(rows.size, np.nan)
        values = ds[name].values[rows]
        if values.dtype.kind == "M" or name == "time" or name.endswith("time"):
            try:
                return _times(values)
            except (TypeError, ValueError):
                pass
        if values.dtype.kind in "OSU":
            return _strings(values)
        return _float(values, ds[name].attrs)

    profiles = pd.DataFrame({c: as_column(c, first_rows) for c in profile_variables})
    profiles["time"] = times[first_rows]
    profiles["src_start"] = starts.astype("int64")
    profiles["src_count"] = counts.astype("int64")
    levels = {c: as_column(c, order) for c in level_variables}
    return profiles, levels


# ---------------------------------------------------------------------- readers


def _runs_for(store: xr.Dataset, start: pd.Timestamp, end: pd.Timestamp) -> np.ndarray:
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
    first = store["day_start"].values[wanted]
    count = store["day_count"].values[wanted]
    return np.concatenate(
        [np.arange(a, a + c, dtype="int64") for a, c in zip(first, count)]
        or [np.array([], "int64")]
    )


def _repo_for(store_prefix: str, repo: icechunk.Repository | None) -> icechunk.Repository:
    if repo is not None:
        return repo
    from planetary_datasets.config import get_config

    return get_config().icechunk_repo(store_prefix)


def _in_bbox(lat: np.ndarray, lon: np.ndarray, bbox) -> np.ndarray:
    west, south, east, north = bbox
    return (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)


def open_points(
    store_prefix: str,
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    standard_name: str | Iterable[str] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Values of a point-layout store between two times, with their series and dataset.

    Only the days that can hold such times are read, through the ``day`` index.

    Args:
        store_prefix: The store, e.g. ``bkr/obs/ioos_sensors.icechunk``.
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only values inside ``(west, south, east, north)``, degrees.
        standard_name: Keep only series with these CF standard names.
        repo: The store; defaults to ``store_prefix`` under the configured bucket.

    Returns:
        A dataset on ``observation``, sorted by time, with the observation columns, the
        series' columns and the dataset's ``dataset_id``, ``title`` and ``license``.
    """
    repo = _repo_for(store_prefix, repo)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    rows = _runs_for(store, start, end)
    obs = store[["time", "series_index", "latitude", "longitude", "z", "value", "qc"]]
    obs = obs.isel(observation=rows).load()
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    if bbox is not None:
        keep &= _in_bbox(obs["latitude"].values, obs["longitude"].values, bbox)
    series = store[["series_dataset_index", *SERIES_COLUMNS]].load()
    index = obs["series_index"].values
    if standard_name is not None:
        names = {standard_name} if isinstance(standard_name, str) else set(standard_name)
        keep &= np.isin(series["standard_name"].values[index], list(names))
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = series.isel(series=obs["series_index"].values).rename(series="observation")
    datasets = store[["dataset_id", "title", "license"]].load()
    meta = datasets.isel(dataset=attrs["series_dataset_index"].values).rename(dataset="observation")
    out = xr.merge([obs, attrs, meta], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


def open_profiles(
    store_prefix: str,
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Profiles of a profile-layout store between two times, with their levels.

    Args:
        store_prefix: The store, e.g. ``bkr/obs/ioos_gliders.icechunk``.
        start: First profile time, UTC, inclusive.
        end: Last profile time, UTC, exclusive.
        bbox: Keep only profiles inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to ``store_prefix`` under the configured bucket.

    Returns:
        A dataset on ``profile`` (time order, ``profile_level_start`` renumbered into the
        returned ``level``) and ``level``, with each profile's ``dataset_id``.
    """
    repo = _repo_for(store_prefix, repo)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    rows = _runs_for(store, start, end)
    profile_vars = [n for n in store.data_vars if store[n].dims == ("profile",)]
    prof = store[profile_vars].isel(profile=rows).load()
    times = prof["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    if bbox is not None:
        keep &= _in_bbox(prof["latitude"].values, prof["longitude"].values, bbox)
    prof = prof.isel(profile=np.flatnonzero(keep))
    prof = prof.isel(profile=np.argsort(prof["time"].values, kind="stable"))
    first = prof["profile_level_start"].values.astype("int64")
    count = prof["profile_level_count"].values.astype("int64")
    take = np.concatenate(
        [np.arange(a, a + c, dtype="int64") for a, c in zip(first, count)]
        or [np.array([], "int64")]
    )
    level_vars = [n for n in store.data_vars if store[n].dims == ("level",)]
    levels = store[level_vars].isel(level=take).load()
    prof["profile_level_start"] = (
        "profile",
        np.concatenate([[0], np.cumsum(count)[:-1]]).astype("int64") if count.size else first,
    )
    ids = store["dataset_id"].load().values
    prof["dataset_id"] = ("profile", ids[prof["profile_dataset_index"].values.astype("int64")])
    return xr.merge([prof, levels], combine_attrs="override")


__all__ = [
    "ErddapDataset",
    "ErddapProfileProvider",
    "ErddapRequestError",
    "ErddapTabledapProvider",
    "ErddapTooLargeError",
    "bucket_of",
    "erddap_get",
    "list_datasets",
    "open_points",
    "open_profiles",
    "parse_catalogue",
    "select_datasets",
    "tabledap_url",
    "to_long",
    "to_profiles",
]
