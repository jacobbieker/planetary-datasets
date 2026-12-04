"""UHSLC tide-gauge sea level: research-quality and fast-delivery, hourly and daily.

The University of Hawaii Sea Level Center (https://uhslc.soest.hawaii.edu) publishes two
products, each hourly and daily, for ~500 gauges:

* **Research Quality (RQDS)**, the Joint Archive for Sea Level: level-2 checked (datum
  stability, benchmark ties), released annually, 1846 onwards. One NetCDF per record (a
  station and version, ``h001a.nc``, ``h001b.nc``, ...) under :data:`RQDS_URL`.
* **Fast Delivery (FD)**: level-1 checked, available 4-6 weeks after collection. UHSLC's
  fast files hold each station's RQ series with the FD data appended after
  ``last_rq_date``; only that FD tail is new, so only it is kept here. It is read from the
  center's ERDDAP (:data:`ERDDAP_URL`), which answers a month of every station at once.

Both are the same quantity (relative sea level, integer mm above the station's
``reference_datum``, with a ``quality`` level where higher is better) but they differ in
checking, cadence and how they are revised, so they are kept apart, in groups of one
store, :data:`STORE_PREFIX`:

* ``hourly_rqds`` and ``daily_rqds``: written a calendar year per partition from the
  RQDS files, downloaded once into the data directory. A one-shot copy of the release:
  UHSLC extends and revises RQ series once a year, so a new release is taken by
  rebuilding these groups.
* ``hourly_fast`` and ``daily_fast``: FD rows only (time after the record's
  ``last_rq_date``), a calendar month per partition, written :data:`SETTLE_MONTHS` whole
  months after the month ends. FD values that arrive later than that are not picked up,
  and FD values are not replaced when RQ data for the same hours is released.

Each group is laid out like
:mod:`~planetary_datasets.providers.observations.openaq`:

* ``observation``: ``time`` (UTC; daily values are stamped at 12:00 as published),
  ``record_index`` (row on ``record``), ``sea_level`` (mm) and ``quality``. Missing
  values are dropped. Within a partition rows are ordered by time, then record.
* ``record``: one row per record, written when first seen: ``record_id``, ``uhslc_id``,
  ``version``, ``station_name``, ``station_country``, ``station_country_code``,
  ``gloss_id``, ``ssc_id``, ``reference_datum``, ``latitude``, ``longitude``
  (-180..180; UHSLC publishes 0..360) and ``last_rq_date`` (as at first sight; NaT for
  RQ records).
* ``day``: ``day_date``, ``day_start`` and ``day_count`` per UTC day, so
  :func:`open_uhslc` reads only the days asked for.

:func:`open_uhslc` with ``product="hourly"`` (or ``"daily"``) returns the RQ rows and the
FD rows together, with a ``fast_delivery`` flag.
"""

from __future__ import annotations

import io
import json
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
from planetary_datasets.common.download import download_many, read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

STORE_PREFIX = "bkr/obs/uhslc.icechunk"
BASE_URL = "https://uhslc.soest.hawaii.edu"
RQDS_URL = f"{BASE_URL}/data/netcdf/rqds/global"
FAST_URL = f"{BASE_URL}/data/netcdf/fast"
ERDDAP_URL = f"{BASE_URL}/erddap/tabledap"
#: ERDDAP datasets of the fast-delivery product, by cadence.
FAST_DATASETS = {"hourly": "global_hourly_fast", "daily": "global_daily_fast"}
CADENCES = ("hourly", "daily")
#: The RQDS's first year.
FIRST_YEAR = 1846
#: The first month with FD data after its record's RQ end (record 900, July 1959).
FIRST_FAST_MONTH = "1959-07-01"
#: Whole months after a month ends that its FD data is taken (September in December):
#: FD arrives 4-6 weeks after collection, and some operators are slower.
SETTLE_MONTHS = 2
#: Concurrent downloads from the UHSLC server.
WORKERS = 4
#: UHSLC's fill value for sea_level and quality.
FILL = -32767
#: Times are days since this epoch in the NetCDF files.
EPOCH = np.datetime64("1800-01-01T00:00:00", "ns")
#: :meth:`fetch`'s input for a partition with no rows.
EMPTY_SOURCE = "empty:"

RECORD_COLUMNS = (
    "record_id",
    "uhslc_id",
    "version",
    "station_name",
    "station_country",
    "station_country_code",
    "gloss_id",
    "ssc_id",
    "reference_datum",
    "latitude",
    "longitude",
    "last_rq_date",
)
_RECORD_DTYPES = {
    "record_id": "int32",
    "uhslc_id": "int32",
    "version": object,
    "station_name": object,
    "station_country": object,
    "station_country_code": "int32",
    "gloss_id": "int32",
    "ssc_id": object,
    "reference_datum": object,
    "latitude": "float64",
    "longitude": "float64",
    "last_rq_date": "datetime64[ns]",
}
ROW_COLUMNS = ("time", "record_id", "sea_level", "quality")

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "time of the hourly or daily value, UTC"},
    "record_index": {"long_name": "row of this value's record on the record dimension"},
    "sea_level": {
        "units": "mm",
        "long_name": "relative sea level above the record's reference_datum",
    },
    "quality": {"long_name": "UHSLC data quality level; higher values are better quality"},
    "record_id": {"long_name": "UHSLC record id (one station and version)"},
    "uhslc_id": {"long_name": "UHSLC station id"},
    "version": {
        "long_name": "station version: segments of one station that cannot be linked to a "
        "common benchmark (empty where the source does not give it)"
    },
    "station_name": {"long_name": "station name"},
    "station_country": {"long_name": "station country (ISO 3166-1)"},
    "station_country_code": {"long_name": "ISO 3166-1 numeric country code"},
    "gloss_id": {"long_name": "GLOSS station id (0 if none)"},
    "ssc_id": {"long_name": "IOC Sea Level Station Catalog id"},
    "reference_datum": {"long_name": "datum the sea level values are relative to"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east", "comment": "-180..180; UHSLC publishes 0..360"},
    "last_rq_date": {
        "long_name": "last research-quality time of the record when first written; FD "
        "values follow it"
    },
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

LICENSE = (
    "Free to use and redistribute; not intended for legal use (UHSLC ERDDAP licence). "
    "Cite: Caldwell, P. C., M. A. Merrifield, P. R. Thompson (2015), Sea level measured by "
    "tide gauges from global oceans - the Joint Archive for Sea Level holdings (NCEI "
    "Accession 0019568), Version 5.5, NOAA NCEI, doi:10.7289/V5V40S7W."
)
STORE_ATTRS = {
    "rqds": {
        "title": "JASL/UHSLC Research Quality tide gauge sea level",
        "source": RQDS_URL,
        "institution": "University of Hawaii Sea Level Center (UHSLC)",
        "license": LICENSE,
    },
    "fast": {
        "title": "UHSLC Fast Delivery tide gauge sea level (FD values after the RQ end only)",
        "source": f"{ERDDAP_URL}/{FAST_DATASETS['hourly']}, {ERDDAP_URL}/{FAST_DATASETS['daily']}",
        "institution": "University of Hawaii Sea Level Center (UHSLC)",
        "license": LICENSE,
    },
}


def group_name(cadence: str, product: str) -> str:
    """The store group of a cadence (``hourly``/``daily``) and product (``rqds``/``fast``)."""
    return f"{cadence}_{product}"


def wrap_longitude(lon: np.ndarray) -> np.ndarray:
    """Longitudes in -180..180 from UHSLC's 0..360."""
    lon = np.asarray(lon, dtype="float64")
    return np.where(lon > 180.0, lon - 360.0, lon)


def days_to_times(days: np.ndarray) -> np.ndarray:
    """``days since 1800-01-01`` as datetime64[ns], to the nearest second."""
    seconds = np.round(np.asarray(days, dtype="float64") * 86400.0).astype("int64")
    return EPOCH + seconds.astype("timedelta64[s]").astype("timedelta64[ns]")


def _text(value) -> str:
    """A NetCDF char array (or bytes) as a stripped string."""
    array = np.asarray(value)
    if array.dtype.kind == "S" and array.ndim:
        raw = b"".join(array.ravel().tolist())
    elif array.dtype.kind == "S":
        raw = array.item()
    else:
        return str(array.item() if array.ndim == 0 else array.ravel()[0]).strip()
    return raw.decode("utf-8", errors="replace").replace("\x00", "").strip()


def _int(value) -> int:
    number = float(np.asarray(value).ravel()[0])
    return 0 if not np.isfinite(number) or number == FILL else int(number)


# ----------------------------------------------------------------------------- RQDS files


def file_index(path: pathlib.Path) -> Dict[str, object]:
    """A record file's metadata and time span, for :func:`build_index`."""
    import netCDF4

    with netCDF4.Dataset(path) as nc:
        nc.set_auto_mask(False)
        times = nc["time"][:]
        record = {
            "record_id": _int(nc["record_id"][:]),
            "uhslc_id": _int(nc["uhslc_id"][:]),
            "version": _text(nc["version"][:]),
            "station_name": _text(nc["station_name"][:]),
            "station_country": _text(nc["station_country"][:]),
            "station_country_code": _int(nc["station_country_code"][:]),
            "gloss_id": _int(nc["gloss_id"][:]),
            "ssc_id": _text(nc["ssc_id"][:]),
            "reference_datum": _text(nc["reference_datum"][:]),
            "latitude": float(np.asarray(nc["lat"][:]).ravel()[0]),
            "longitude": float(wrap_longitude(np.asarray(nc["lon"][:]).ravel()[:1])[0]),
        }
    first = str(days_to_times(times[:1])[0]) if len(times) else None
    last = str(days_to_times(times[-1:])[0]) if len(times) else None
    return {"file": path.name, "first": first, "last": last, **record}


def read_file_window(path: pathlib.Path, start, end) -> pd.DataFrame:
    """A record file's values with ``start <= time < end``, missing values dropped.

    Returns:
        ``time``, ``sea_level`` (int32) and ``quality`` (int16).
    """
    import netCDF4

    with netCDF4.Dataset(path) as nc:
        nc.set_auto_mask(False)
        times = days_to_times(nc["time"][:])
        lo, hi = np.searchsorted(times, [np.datetime64(start, "ns"), np.datetime64(end, "ns")])
        sea_level = np.asarray(nc["sea_level"][0, lo:hi]).astype("float64")
        quality = np.asarray(nc["quality"][0, lo:hi]).astype("float64")
    keep = np.isfinite(sea_level) & (sea_level != FILL)
    quality = np.where(np.isfinite(quality) & (quality != FILL), quality, -1)
    return pd.DataFrame(
        {
            "time": times[lo:hi][keep],
            "sea_level": sea_level[keep].astype("int32"),
            "quality": quality[keep].astype("int16"),
        }
    )


def list_files(url: str) -> List[str]:
    """The ``.nc`` file names of an Apache directory listing."""
    raw = read_bytes(url + "/", retries=5, backoff=5.0)
    if raw is None:
        raise RuntimeError(f"uhslc: could not list {url}")
    return sorted(set(re.findall(r'href="([^"/]+\.nc)"', raw.decode("utf-8", "replace"))))


def build_index(directory: pathlib.Path) -> List[Dict[str, object]]:
    """Every file's :func:`file_index` entry, kept in ``index.json`` once computed."""
    path = directory / "index.json"
    if path.exists():
        return json.loads(path.read_text())
    entries = [file_index(f) for f in sorted(directory.glob("*.nc"))]
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(entries))
    tmp.rename(path)
    return entries


# ----------------------------------------------------------------------------- ERDDAP


def erddap_csv_url(dataset: str, columns: Iterable[str], constraints: Iterable[str]) -> str:
    """An ERDDAP tabledap ``.csv`` request URL, percent-encoded."""
    from urllib.parse import quote

    query = ",".join(columns)
    for constraint in constraints:
        query += "&" + quote(constraint, safe="=")
    return f"{ERDDAP_URL}/{dataset}.csv?{query}"


def read_erddap_csv(raw: bytes) -> pd.DataFrame:
    """An ERDDAP ``.csv`` response (names, then a units row) as strings."""
    frame = pd.read_csv(io.BytesIO(raw), dtype=str, keep_default_na=False, skiprows=[1])
    return frame


def _erddap_time(texts: pd.Series) -> np.ndarray:
    times = pd.to_datetime(texts.where(texts != ""), utc=True, format="ISO8601")
    return times.dt.tz_convert(None).to_numpy("datetime64[ns]")


def fast_rows(raw: bytes) -> pd.DataFrame:
    """FD values from an ERDDAP response, with a value and after the RQ end.

    The response holds ``time, record_id, sea_level, quality, last_rq_date``; rows at or
    before their record's ``last_rq_date`` are research quality and are dropped.
    """
    frame = read_erddap_csv(raw) if raw else pd.DataFrame()
    if frame.empty:
        return pd.DataFrame({c: pd.Series(dtype=d) for c, d in _ROW_DTYPES.items()})
    time = _erddap_time(frame["time"])
    last_rq = _erddap_time(frame["last_rq_date"])
    sea_level = pd.to_numeric(frame["sea_level"], errors="coerce").to_numpy("float64")
    quality = pd.to_numeric(frame["quality"], errors="coerce").to_numpy("float64")
    keep = np.isfinite(sea_level) & (sea_level != FILL)
    keep &= np.isnat(last_rq) | (time > last_rq)
    quality = np.where(np.isfinite(quality) & (quality != FILL), quality, -1)
    return pd.DataFrame(
        {
            "time": time[keep],
            "record_id": pd.to_numeric(frame["record_id"]).to_numpy("int32")[keep],
            "sea_level": sea_level[keep].astype("int32"),
            "quality": quality[keep].astype("int16"),
        }
    )


def fast_records(raw: bytes) -> pd.DataFrame:
    """The record table from an ERDDAP ``distinct()`` response of the record columns."""
    frame = read_erddap_csv(raw)
    out = pd.DataFrame(
        {
            "record_id": pd.to_numeric(frame["record_id"]).astype("int32"),
            "uhslc_id": pd.to_numeric(frame["uhslc_id"]).astype("int32"),
            "version": "",
            "station_name": frame["station_name"].str.strip(),
            "station_country": frame["station_country"].str.strip(),
            "station_country_code": pd.to_numeric(frame["station_country_code"], errors="coerce")
            .fillna(0)
            .astype("int32"),
            "gloss_id": pd.to_numeric(frame["gloss_id"], errors="coerce").fillna(0).astype("int32"),
            "ssc_id": frame["ssc_id"].str.strip(),
            "reference_datum": frame["reference_datum"].str.strip(),
            "latitude": pd.to_numeric(frame["latitude"]).astype("float64"),
            "longitude": wrap_longitude(pd.to_numeric(frame["longitude"]).to_numpy()),
            "last_rq_date": _erddap_time(frame["last_rq_date"]),
        }
    )
    return out.drop_duplicates("record_id", keep="first").reset_index(drop=True)


# ----------------------------------------------------------------------------- the layout

_ROW_DTYPES = {
    "time": "datetime64[ns]",
    "record_id": "int32",
    "sea_level": "int32",
    "quality": "int16",
}


def to_dataset(
    rows: pd.DataFrame,
    records: pd.DataFrame,
    stored_ids: np.ndarray,
    start: int,
    attrs: Dict[str, str] | None = None,
) -> xr.Dataset:
    """A partition's rows in the store's layout.

    Args:
        rows: ``time``, ``record_id``, ``sea_level``, ``quality``.
        records: Metadata (:data:`RECORD_COLUMNS`) of at least every record in ``rows``.
        stored_ids: ``record_id`` as the group stores it, in order.
        start: The group's length on ``observation``.
        attrs: Group attributes, for its first write.

    Returns:
        Variables on ``observation`` (ordered by time, then record), on ``record``
        (records new to the group) and on ``day``.

    Raises:
        ValueError: A row's record has no metadata.
    """
    rows = rows.sort_values(["time", "record_id"], kind="stable").drop_duplicates(
        ["record_id", "time"], keep="first"
    )
    known = pd.Index(np.asarray(stored_ids, dtype="int64"))
    present = np.unique(rows["record_id"].to_numpy("int64"))
    new_ids = present[~np.isin(present, known)]
    meta = records.drop_duplicates("record_id").set_index("record_id")
    missing = new_ids[~np.isin(new_ids, meta.index.to_numpy("int64"))]
    if missing.size:
        raise ValueError(f"uhslc: no metadata for record(s) {missing.tolist()}")
    new = meta.loc[new_ids].reset_index()
    index = known.append(pd.Index(new_ids))
    record_index = index.get_indexer(rows["record_id"].to_numpy("int64"))
    obs = "observation"
    times = rows["time"].to_numpy("datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    dates, first, counts = np.unique(days, return_index=True, return_counts=True)
    data = {
        "time": (obs, times),
        "record_index": (obs, record_index.astype("int32")),
        "sea_level": (obs, rows["sea_level"].to_numpy("int32")),
        "quality": (obs, rows["quality"].to_numpy("int16")),
        "day_date": ("day", dates),
        "day_start": ("day", (start + first).astype("int64")),
        "day_count": ("day", counts.astype("int64")),
    }
    for column in RECORD_COLUMNS:
        dtype = _RECORD_DTYPES[column]
        values = new[column].to_numpy(str if dtype is object else dtype)
        data[column] = ("record", values)
    ds = xr.Dataset(data)
    for name, described in DESCRIPTIONS.items():
        ds[name].attrs.update(described)
    if attrs:
        ds.attrs.update(attrs)
    return ds


def _stored(repo: icechunk.Repository, group: str) -> Tuple[np.ndarray, int]:
    """A group's ``record_id`` and length on ``observation``; empty if not created."""
    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError, KeyError):
        return np.array([], dtype="int64"), 0
    if "record_id" not in node:
        return np.array([], dtype="int64"), 0
    return np.asarray(node["record_id"][:], dtype="int64"), int(node["time"].shape[0])


def _write_groups(
    repo: icechunk.Repository,
    processed: xr.Dataset,
    product: str,
    partition: str,
    label: str,
) -> bool:
    """Append each cadence's rows of ``processed`` to its group, with the ledger."""
    wrote = False
    for cadence in CADENCES:
        group = group_name(cadence, product)
        if partition in multidim.ledger(repo, group):
            continue
        rows_dim, rec_dim = f"{cadence}_row", f"{cadence}_rec"
        rows = pd.DataFrame(
            {c: processed[f"{cadence}_{c}"].values for c in ROW_COLUMNS}
            if rows_dim in processed.dims
            else {c: pd.Series(dtype=d) for c, d in _ROW_DTYPES.items()}
        )
        if rows.empty:
            # Recorded only once the group exists: a ledger on a group with no arrays
            # would be replaced by its first append.
            if multidim.ledger(repo, group):
                multidim.mark_written(repo, partition, label=label, group=group)
            continue
        records = pd.DataFrame(
            {c: processed[f"{cadence}_rec_{c}"].values for c in RECORD_COLUMNS}
            if rec_dim in processed.dims
            else {}
        )
        stored_ids, start = _stored(repo, group)
        attrs = STORE_ATTRS[product] if start == 0 else None
        ds = to_dataset(rows, records, stored_ids, start, attrs)
        wrote |= multidim.append_partition(repo, ds, partition, label=label, group=group)
    return wrote


def _pack(frames: Dict[str, Tuple[pd.DataFrame, pd.DataFrame]], attrs: dict) -> xr.Dataset:
    """Rows and records of each cadence as one dataset for :meth:`write_to_icechunk`."""
    data = {}
    for cadence, (rows, records) in frames.items():
        for column in ROW_COLUMNS:
            data[f"{cadence}_{column}"] = (f"{cadence}_row", rows[column].to_numpy())
        for column in RECORD_COLUMNS:
            dtype = _RECORD_DTYPES[column]
            values = records[column].to_numpy(str if dtype is object else dtype)
            data[f"{cadence}_rec_{column}"] = (f"{cadence}_rec", values)
    return xr.Dataset(data, attrs=attrs)


class UHSLCResearchQualityProvider(BaseProvider):
    """One calendar year of every RQDS record, hourly and daily.

    The RQDS files are downloaded once into ``<data_dir>/uhslc/rqds/<cadence>/`` (about
    260 MB) and read a year at a time.
    """

    name = "uhslc_rqds"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    @property
    def cache_dir(self) -> pathlib.Path:
        """Where the RQDS files are kept."""
        return self.config.data_dir / "uhslc" / "rqds"

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Years not in both RQDS groups' ledgers."""
        repo = self.get_icechunk_repo()
        done = [multidim.ledger(repo, group_name(c, "rqds")) for c in CADENCES]
        return [it for it in desired if any(f"{naive_utc(it):%Y}" not in d for d in done)]

    def download(self) -> Dict[str, pathlib.Path]:
        """The RQDS files of each cadence, downloaded unless already there.

        Raises:
            RuntimeError: Some files could not be downloaded.
        """
        out = {}
        for cadence in CADENCES:
            directory = self.cache_dir / cadence
            if not (directory / "index.json").exists():
                names = list_files(f"{RQDS_URL}/{cadence}")
                urls = [f"{RQDS_URL}/{cadence}/{n}" for n in names]
                got = download_many(urls, directory, workers=WORKERS, retries=5, backoff=5.0)
                if len(got) != len(urls):
                    raise RuntimeError(
                        f"uhslc: downloaded {len(got)} of {len(urls)} RQDS {cadence} files"
                    )
                build_index(directory)
            out[cadence] = directory
        return out

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The cached RQDS directories (one per cadence), downloading them first if needed."""
        return [str(p) for p in self.download().values()]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Every record's values in the year, per cadence."""
        year = naive_utc(it).year
        start, end = pd.Timestamp(f"{year}-01-01"), pd.Timestamp(f"{year + 1}-01-01")
        frames = {}
        for cadence, directory in zip(CADENCES, input_files):
            directory = pathlib.Path(directory)
            entries = [
                e
                for e in build_index(directory)
                if e["first"] is not None
                and pd.Timestamp(e["first"]) < end
                and pd.Timestamp(e["last"]) >= start
            ]
            parts = []
            for entry in entries:
                rows = read_file_window(directory / entry["file"], start, end)
                rows.insert(1, "record_id", np.int32(entry["record_id"]))
                parts.append(rows)
            rows = (
                pd.concat(parts, ignore_index=True)
                if parts
                else pd.DataFrame({c: pd.Series(dtype=d) for c, d in _ROW_DTYPES.items()})
            )
            records = pd.DataFrame(
                [{c: e.get(c) for c in RECORD_COLUMNS} for e in entries],
                columns=list(RECORD_COLUMNS),
            )
            records["last_rq_date"] = pd.NaT
            records = records.astype({k: v for k, v in _RECORD_DTYPES.items() if v is not object})
            frames[cadence] = (rows[list(ROW_COLUMNS)], records)
            logger.info(
                f"{self.name}: {len(rows)} {cadence} value(s) of {len(entries)} records in {year}"
            )
        return _pack(frames, {"uhslc_partition": f"{year}"})

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the year to ``hourly_rqds`` and ``daily_rqds``."""
        return _write_groups(repo, processed, "rqds", processed.attrs["uhslc_partition"], self.name)


def settled(month: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether :data:`SETTLE_MONTHS` whole months have passed since ``month`` ended."""
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    ready = naive_utc(month).to_period("M").to_timestamp() + pd.DateOffset(months=1 + SETTLE_MONTHS)
    return now >= ready


class UHSLCFastDeliveryProvider(BaseProvider):
    """One calendar month of FD values (after each record's RQ end), hourly and daily."""

    name = "uhslc_fast"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Months not in both FD groups' ledgers."""
        repo = self.get_icechunk_repo()
        done = [multidim.ledger(repo, group_name(c, "fast")) for c in CADENCES]
        return [it for it in desired if any(f"{naive_utc(it):%Y-%m}" not in d for d in done)]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """ERDDAP requests for the month's values and the record table, once settled."""
        month = naive_utc(it).to_period("M").to_timestamp()
        if not settled(month):
            logger.debug(f"{self.name}: {month:%Y-%m} has not settled yet")
            return []
        end = month + pd.offsets.MonthBegin(1)
        urls = []
        for cadence in CADENCES:
            dataset = FAST_DATASETS[cadence]
            urls.append(
                erddap_csv_url(
                    dataset,
                    ["time", "record_id", "sea_level", "quality", "last_rq_date"],
                    [f"time>={month:%Y-%m-%dT%H:%M:%SZ}", f"time<{end:%Y-%m-%dT%H:%M:%SZ}"],
                )
            )
            # ERDDAP has no station version; record_id tells versions apart.
            columns = [c for c in RECORD_COLUMNS if c != "version"]
            urls.append(erddap_csv_url(dataset, columns, ["distinct()"]))
        return urls

    def _get(self, url: str) -> bytes:
        """An ERDDAP response; an empty body when ERDDAP finds no rows (404)."""
        raw = read_bytes(url, retries=5, backoff=10.0, timeout=600.0)
        return raw if raw is not None else b""

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The month's FD rows and the record table, per cadence."""
        month = f"{naive_utc(it):%Y-%m}"
        frames = {}
        for cadence, (rows_url, records_url) in zip(
            CADENCES, zip(input_files[0::2], input_files[1::2])
        ):
            rows = fast_rows(self._get(rows_url))
            records = fast_records(self._get(records_url)) if len(rows) else _empty_records()
            frames[cadence] = (rows[list(ROW_COLUMNS)], records)
            logger.info(f"{self.name}: {len(rows)} {cadence} FD value(s) in {month}")
        return _pack(frames, {"uhslc_partition": month})

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the month to ``hourly_fast`` and ``daily_fast``."""
        return _write_groups(repo, processed, "fast", processed.attrs["uhslc_partition"], self.name)


def _empty_records() -> pd.DataFrame:
    return pd.DataFrame({c: pd.Series(dtype=d) for c, d in _RECORD_DTYPES.items()})


def _open_group(session, group: str, start, end, bbox) -> xr.Dataset | None:
    try:
        node = zarr.open_group(session.store, path=group, mode="r")
    except (zarr.errors.GroupNotFoundError, KeyError):
        return None
    if "day_date" not in node:
        return None
    store = xr.open_zarr(session.store, group=group, consolidated=False)
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
    first = np.asarray(node["day_start"][:])[wanted]
    count = np.asarray(node["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    obs = store[["time", "record_index", "sea_level", "quality"]]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    records = store[
        ["record_id", "uhslc_id", "station_name", "latitude", "longitude", "reference_datum"]
    ].load()
    index = obs["record_index"].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = records["latitude"].values[index], records["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = records.isel(record=obs["record_index"].values.astype("int64")).rename(
        record="observation"
    )
    return xr.merge([obs.drop_vars("record_index"), attrs], combine_attrs="override")


def open_uhslc(
    start,
    end,
    product: str = "hourly",
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """RQ and FD values between two times, with their records' attributes, as one table.

    Only the days that hold such times are read, through each group's ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        product: ``"hourly"`` or ``"daily"``.
        bbox: Keep only records inside ``(west, south, east, north)``, degrees, -180..180.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, ``sea_level``, ``quality``,
        ``fast_delivery`` (True for FD rows) and the record's ``record_id``,
        ``uhslc_id``, ``station_name``, ``latitude``, ``longitude`` and
        ``reference_datum``, ordered by time.
    """
    if product not in CADENCES:
        raise ValueError(f"uhslc: product must be one of {CADENCES}, not {product!r}")
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    parts = []
    for kind in ("rqds", "fast"):
        part = _open_group(session, group_name(product, kind), start, end, bbox)
        if part is not None:
            n = part.sizes["observation"]
            parts.append(part.assign(fast_delivery=("observation", np.full(n, kind == "fast"))))
    if not parts:
        raise FileNotFoundError(f"uhslc: no {product} groups in the store")
    out = xr.concat(parts, dim="observation", combine_attrs="drop_conflicts")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable")).compute()


__all__ = [
    "FIRST_FAST_MONTH",
    "FIRST_YEAR",
    "SETTLE_MONTHS",
    "STORE_PREFIX",
    "UHSLCFastDeliveryProvider",
    "UHSLCResearchQualityProvider",
    "days_to_times",
    "fast_records",
    "fast_rows",
    "file_index",
    "open_uhslc",
    "read_file_window",
    "settled",
    "to_dataset",
]
