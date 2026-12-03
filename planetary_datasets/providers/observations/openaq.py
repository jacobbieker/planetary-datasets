"""OpenAQ air-quality measurements, materialised from the public S3 archive.

OpenAQ publishes every measurement it has aggregated (government monitors, research
networks and low-cost sensors, ~60,000 locations) to ``s3://openaq-data-archive`` as one
gzipped CSV per location and local day::

    records/csv.gz/locationid=<id>/year=<YYYY>/month=<MM>/location-<id>-<YYYYMMDD>.csv.gz

with the columns ``location_id, sensors_id, location, datetime, lat, lon, parameter,
units, value``. A file for day ``D`` is exported once, about four days later (06-07Z),
and is not rewritten. Gzipped CSV cannot be referenced by VirtualiZarr, so the rows are
copied into one Icechunk store, ``bkr/obs/openaq.icechunk``.

Layout. The store is flat, with three growing dimensions, all written in one commit per
day:

* ``observation`` -- one row per measurement: ``time`` (UTC), ``utc_offset_minutes`` (the
  offset the source stated, so local time can be recovered), ``sensor_index`` (row on
  ``sensor``), ``latitude``, ``longitude`` and ``value``. Within a day the rows are
  ordered by sensor, then time, which keeps each sensor's run contiguous and compresses
  well.
* ``sensor`` -- one row per OpenAQ sensor (one parameter at one location): ``sensor_id``,
  ``location_id``, ``location_name``, ``parameter`` and ``units``. A sensor's row is
  written when it is first seen and never changed.
* ``day`` -- one row per day written: ``day_date``, ``day_start`` (its first row on
  ``observation``) and ``day_count``. :func:`open_openaq` uses it to read only the rows of
  the days asked for rather than the whole time column.

A day is the local date the file is named for, so its rows span about a day either side of
that UTC day; the store is therefore ordered by day, not strictly by ``time``.

Values are as published, in each sensor's ``units`` (``µg/m³``, ``ppm``, ``ppb``, ``c``,
``%``, ``particles/cm³``, ...); nothing is converted or quality-filtered, and negative
values from low-cost sensors are kept.

Bookkeeping. The days written are listed in the store's ledger
(:data:`planetary_datasets.common.multidim.LEDGER_ATTR`), committed with the rows. A day
is attempted only once :func:`settled` (:data:`SETTLE_DAYS` after it), when its files are
final; a settled day with no files at all is added to the ledger without rows.

Listing. Which locations have files for a day is found by listing the bucket: the
location prefixes (~60,000), the years each holds, and then, for one year at a time, every
key of the locations active that year. The listings are cached on the provider, so a
backfill walking through a year lists it once; a listing is redone only when it was taken
before the day being processed had settled.
"""

from __future__ import annotations

import gzip
import io
import pathlib
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Iterable, List

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

BUCKET = "openaq-data-archive"
PREFIX = "records/csv.gz"
STORE_PREFIX = "bkr/obs/openaq.icechunk"
STORAGE_OPTIONS = {"anon": True}
#: Days after its date that a day's files are final. They are exported once, about four
#: days on; the fifth leaves a margin for the export running late.
SETTLE_DAYS = 5
#: :meth:`OpenAQProvider.fetch`'s input for a settled day with no files.
EMPTY_SOURCE = "empty:"
#: Concurrent S3 requests, for listing and reading. The files are a few kB each.
S3_WORKERS = 64
#: Seconds after which a listing of the location prefixes is taken again even if it was
#: final when taken, to pick up locations added since.
LOCATIONS_TTL = 24 * 3600

KEY_RE = re.compile(r"locationid=(\d+)/year=(\d{4})/month=\d\d/location-\d+-(\d{8})\.csv\.gz$")
OFFSET_RE = re.compile(r"(Z|[+-]\d\d:?\d\d)$")
COLUMNS = ("location_id", "sensors_id", "location", "datetime", "lat", "lon", "parameter",
           "units", "value")  # fmt: skip

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "measurement time (end of the averaging period), UTC"},
    "utc_offset_minutes": {
        "long_name": "UTC offset the source gave the measurement time in",
        "units": "minutes",
    },
    "sensor_index": {"long_name": "row of this measurement's sensor on the sensor dimension"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "value": {"long_name": "measured value, in the sensor's units"},
    "sensor_id": {"long_name": "OpenAQ sensor id"},
    "location_id": {"long_name": "OpenAQ location id"},
    "location_name": {"long_name": "OpenAQ location name"},
    "parameter": {"long_name": "OpenAQ parameter name, e.g. pm25, o3, no2"},
    "units": {"long_name": "units of value for this sensor"},
    "day_date": {"long_name": "local date of the files written in this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

_LOCAL = threading.local()


def settled(day: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether every file for ``day`` has been exported.

    Args:
        day: The file date.
        now: The current time; defaults to now.

    Returns:
        True once :data:`SETTLE_DAYS` have passed since the day.
    """
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    return now - naive_utc(day).normalize() >= pd.Timedelta(SETTLE_DAYS, "D")


def file_uri(location_id: int, day: pd.Timestamp) -> str:
    """The archive object for one location and day."""
    return (
        f"s3://{BUCKET}/{PREFIX}/locationid={location_id}/year={day:%Y}/month={day:%m}/"
        f"location-{location_id}-{day:%Y%m%d}.csv.gz"
    )


def _s3fs():
    """One anonymous S3 filesystem per thread, never served from fsspec's cache.

    ``use_listings_cache=False``: a listing has to see files exported since the last one.
    """
    fs = getattr(_LOCAL, "fs", None)
    if fs is None:
        import s3fs

        fs = s3fs.S3FileSystem(anon=True, skip_instance_cache=True, use_listings_cache=False)
        _LOCAL.fs = fs
    return fs


def _retry(call, *args, attempts: int = 5):
    for attempt in range(1, attempts + 1):
        try:
            return call(*args)
        except FileNotFoundError:
            return []
        except OSError:
            if attempt == attempts:
                raise
            time.sleep(2**attempt)
    raise AssertionError("unreachable")


def _ls(path: str) -> List[str]:
    return _retry(lambda p: _s3fs().ls(p, detail=False, refresh=True), path)


def _find(path: str) -> List[str]:
    return _retry(lambda p: _s3fs().find(p), path)


def list_locations() -> List[int]:
    """Every location id with a prefix in the archive."""
    ids = []
    for path in _ls(f"{BUCKET}/{PREFIX}/"):
        match = re.search(r"locationid=(\d+)$", path.rstrip("/"))
        if match:
            ids.append(int(match.group(1)))
    return sorted(ids)


def _location_years(location_id: int) -> tuple[int, List[int]]:
    years = []
    for path in _ls(f"{BUCKET}/{PREFIX}/locationid={location_id}/"):
        match = re.search(r"year=(\d{4})$", path.rstrip("/"))
        if match:
            years.append(int(match.group(1)))
    return location_id, years


def _year_keys(location_id: int, year: int) -> List[str]:
    return _find(f"{BUCKET}/{PREFIX}/locationid={location_id}/year={year}/")


def keys_by_day(keys: Iterable[str]) -> Dict[str, List[int]]:
    """``{"YYYY-MM-DD": [location ids]}`` from archive keys; other keys are ignored."""
    days: Dict[str, List[int]] = {}
    for key in keys:
        match = KEY_RE.search(key)
        if match:
            day = match.group(3)
            days.setdefault(f"{day[:4]}-{day[4:6]}-{day[6:]}", []).append(int(match.group(1)))
    return {day: sorted(set(ids)) for day, ids in days.items()}


class ArchiveIndex:
    """Which locations have a file for which day, listed from the bucket and cached.

    Attributes:
        workers: Concurrent listing requests.
    """

    def __init__(self, workers: int = S3_WORKERS):
        """An empty index; the bucket is listed on first use."""
        self.workers = workers
        #: (listed at, {location id: [years]}).
        self._years: tuple[pd.Timestamp, Dict[int, List[int]]] | None = None
        #: {year: (listed at, {"YYYY-MM-DD": [location ids]})}.
        self._days: Dict[int, tuple[pd.Timestamp, Dict[str, List[int]]]] = {}

    @staticmethod
    def _final_for(listed_at: pd.Timestamp, day: pd.Timestamp) -> bool:
        return settled(day, now=listed_at)

    def location_years(self, day: pd.Timestamp) -> Dict[int, List[int]]:
        """Years each location holds, from a listing taken after ``day`` settled."""
        now = naive_utc(pd.Timestamp.now(tz="UTC"))
        if self._years is not None:
            listed_at, years = self._years
            fresh = (now - listed_at).total_seconds() < LOCATIONS_TTL
            if fresh and self._final_for(listed_at, day):
                return years
        started = time.monotonic()
        locations = list_locations()
        with ThreadPoolExecutor(self.workers) as pool:
            years = dict(pool.map(_location_years, locations))
        logger.info(
            f"openaq: listed the years of {len(locations)} locations "
            f"in {time.monotonic() - started:.0f} s"
        )
        self._years = (now, years)
        return years

    def locations_for(self, day: pd.Timestamp) -> List[int]:
        """Locations with a file for ``day``."""
        day = naive_utc(day).normalize()
        cached = self._days.get(day.year)
        if cached is None or not self._final_for(cached[0], day):
            now = naive_utc(pd.Timestamp.now(tz="UTC"))
            active = [loc for loc, ys in self.location_years(day).items() if day.year in ys]
            started = time.monotonic()
            with ThreadPoolExecutor(self.workers) as pool:
                keys = [k for ks in pool.map(lambda loc: _year_keys(loc, day.year), active)
                        for k in ks]  # fmt: skip
            logger.info(
                f"openaq: listed {len(keys)} file(s) of {len(active)} location(s) for "
                f"{day.year} in {time.monotonic() - started:.0f} s"
            )
            # Only the year being walked is kept: a year's index is ~4 million entries.
            self._days = {day.year: (now, keys_by_day(keys))}
            cached = self._days[day.year]
        return cached[1].get(f"{day:%Y-%m-%d}", [])


def _first_nonempty(frame: pd.DataFrame, column: str) -> pd.Series:
    """``column``, filled from its duplicates (``lat.1``, ...) where it is empty.

    Some 2016 files repeat ``lat`` and ``lon`` with one copy empty.
    """
    dupes = [c for c in frame.columns if c == column or re.fullmatch(rf"{column}\.\d+", c)]
    if not dupes:
        return pd.Series("", index=frame.index)
    out = frame[dupes[0]]
    for other in dupes[1:]:
        out = out.where(out != "", frame[other])
    return out


def parse_csv(raw: bytes) -> pd.DataFrame:
    """One archive file's rows, every column as a string, empty for missing."""
    data = gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
    frame = pd.read_csv(io.BytesIO(data), dtype=str, keep_default_na=False)
    frame.columns = [c.strip() for c in frame.columns]
    return pd.DataFrame({c: _first_nonempty(frame, c).str.strip() for c in COLUMNS})


def utc_offset_minutes(stamps: pd.Series) -> np.ndarray:
    """The UTC offset each ISO-8601 string states, in minutes; 0 for ``Z`` or none."""
    out = np.zeros(len(stamps), dtype="int16")
    suffix = stamps.str.extract(OFFSET_RE, expand=False).fillna("Z")
    for text in suffix.unique():
        if text == "Z":
            continue
        digits = text[1:].replace(":", "")
        minutes = int(digits[:2]) * 60 + int(digits[2:])
        out[(suffix == text).to_numpy()] = -minutes if text[0] == "-" else minutes
    return out


def _float(text: str) -> float:
    try:
        return float(text)
    except ValueError:
        return np.nan


def exact_floats(texts: pd.Series) -> np.ndarray:
    """Decimal strings as float64, exactly; NaN for empty or unreadable ones.

    ``pd.to_numeric`` is not exact: it reads OpenAQ's ``0.030100000000000002`` as
    ``0.0301``. Python's ``float`` is, and the distinct strings are few.
    """
    codes, uniques = pd.factorize(texts, use_na_sentinel=False)
    return np.array([_float(t) for t in uniques], dtype="float64")[codes]


def rows_to_columns(frame: pd.DataFrame) -> pd.DataFrame:
    """Typed columns from the raw strings of :func:`parse_csv`.

    Rows whose time, sensor or location cannot be read are dropped (and counted in the
    log); a value or position that cannot be read becomes NaN.
    """
    out = pd.DataFrame(
        {
            "time": pd.to_datetime(frame["datetime"], utc=True, format="ISO8601", errors="coerce"),
            "utc_offset_minutes": utc_offset_minutes(frame["datetime"]),
            "sensor_id": pd.to_numeric(frame["sensors_id"], errors="coerce"),
            "location_id": pd.to_numeric(frame["location_id"], errors="coerce"),
            "location_name": frame["location"],
            "latitude": exact_floats(frame["lat"]),
            "longitude": exact_floats(frame["lon"]),
            "parameter": frame["parameter"],
            "units": frame["units"],
            "value": exact_floats(frame["value"]),
        }
    )
    bad = out["time"].isna() | out["sensor_id"].isna() | out["location_id"].isna()
    if bad.any():
        logger.warning(f"openaq: dropped {int(bad.sum())} row(s) without a time or sensor")
        out = out[~bad]
    out["time"] = out["time"].dt.tz_convert(None).astype("datetime64[ns]")
    out["sensor_id"] = out["sensor_id"].astype("int64")
    out["location_id"] = out["location_id"].astype("int64")
    return out


def to_dataset(rows: pd.DataFrame, stored_ids: np.ndarray, start: int, day: str) -> xr.Dataset:
    """One day's rows in the store's layout, given the sensor ids the store already has.

    Args:
        rows: The typed rows of :func:`rows_to_columns`.
        stored_ids: ``sensor_id`` as stored, in order.
        start: The store's length on ``observation``, where the day's rows will begin.
        day: The day, ``YYYY-MM-DD``.

    Returns:
        Variables on ``observation``, on ``sensor`` (sensors new to the store only) and on
        ``day`` (one row).
    """
    rows = rows.sort_values(["sensor_id", "time"], kind="stable").drop_duplicates(
        ["sensor_id", "time"], keep="first"
    )
    known = pd.Index(stored_ids)
    sensors = rows.drop_duplicates("sensor_id", keep="first")
    new = sensors[~sensors["sensor_id"].isin(known)]
    index = known.append(pd.Index(new["sensor_id"].to_numpy()))
    if not index.is_unique:
        raise ValueError(f"openaq: duplicate sensor ids in the store's sensor table ({day})")
    sensor_index = index.get_indexer(rows["sensor_id"]).astype("int32")
    obs = "observation"
    ds = xr.Dataset(
        {
            "time": (obs, rows["time"].to_numpy()),
            "utc_offset_minutes": (obs, rows["utc_offset_minutes"].to_numpy("int16")),
            "sensor_index": (obs, sensor_index),
            "latitude": (obs, rows["latitude"].to_numpy("float64")),
            "longitude": (obs, rows["longitude"].to_numpy("float64")),
            "value": (obs, rows["value"].to_numpy("float64")),
            "sensor_id": ("sensor", new["sensor_id"].to_numpy("int64")),
            "location_id": ("sensor", new["location_id"].to_numpy("int64")),
            "location_name": ("sensor", new["location_name"].to_numpy(object)),
            "parameter": ("sensor", new["parameter"].to_numpy(object)),
            "units": ("sensor", new["units"].to_numpy(object)),
            "day_date": ("day", np.array([np.datetime64(day, "ns")])),
            "day_start": ("day", np.array([start], dtype="int64")),
            "day_count": ("day", np.array([len(rows)], dtype="int64")),
        }
    )
    for name, attrs in DESCRIPTIONS.items():
        ds[name].attrs.update(attrs)
    return ds


def _stored(repo: icechunk.Repository) -> tuple[np.ndarray, int]:
    """The store's ``sensor_id`` and its length on ``observation``; empty if not created."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return np.array([], dtype="int64"), 0
    if "sensor_id" not in group:
        return np.array([], dtype="int64"), 0
    return np.asarray(group["sensor_id"][:], dtype="int64"), int(group["time"].shape[0])


class OpenAQProvider(BaseProvider):
    """One day of OpenAQ measurements, every location, into ``bkr/obs/openaq.icechunk``.

    Attributes:
        workers: Concurrent S3 requests for listing and reading.
    """

    name = "openaq"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, with names and values as published.
    names_in_writer = True
    workers = S3_WORKERS

    def __init__(self, config=None, index: ArchiveIndex | None = None):
        """A provider listing the bucket through ``index``, or a fresh :class:`ArchiveIndex`."""
        super().__init__(config=config)
        self.index = index if index is not None else ArchiveIndex(self.workers)

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Days not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m-%d}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The day's files, once it has settled; :data:`EMPTY_SOURCE` if it has none."""
        day = naive_utc(it).normalize()
        if not settled(day):
            logger.debug(f"{self.name}: {day:%Y-%m-%d} has not settled yet")
            return []
        uris = [file_uri(loc, day) for loc in self.index.locations_for(day)]
        return uris or [EMPTY_SOURCE]

    def _read(self, uri: str) -> pd.DataFrame | None:
        raw = read_bytes(uri, retries=5, backoff=2.0, storage_options=STORAGE_OPTIONS)
        if raw is None:
            logger.warning(f"{self.name}: {uri} listed but not readable")
            return None
        try:
            return parse_csv(raw)
        except (OSError, EOFError, ValueError, pd.errors.ParserError) as exc:
            logger.warning(f"{self.name}: skipped unreadable {uri}: {exc}")
            return None

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Read every file of the day; the rows, typed, with the day in ``attrs``.

        The sensor table is not built here: which sensors are new depends on the store,
        which :meth:`write_to_icechunk` reads.
        """
        day = f"{naive_utc(it):%Y-%m-%d}"
        uris = [u for u in input_files if u != EMPTY_SOURCE]
        started = time.monotonic()
        with ThreadPoolExecutor(self.workers) as pool:
            frames = [f for f in pool.map(self._read, uris) if f is not None]
        if uris and not frames:
            raise RuntimeError(f"{self.name}: none of the {len(uris)} file(s) for {day} read")
        raw = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=COLUMNS)
        rows = rows_to_columns(raw)
        logger.info(
            f"{self.name}: {len(rows)} measurement(s) from {len(frames)} file(s) for {day} "
            f"in {time.monotonic() - started:.0f} s"
        )
        # Carried to the writer as a table: the observation/sensor split needs the store.
        ds = xr.Dataset.from_dataframe(rows.reset_index(drop=True)).rename(index="row")
        ds.attrs["openaq_day"] = day
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the day's rows, its new sensors and its index row, with the ledger.

        Returns:
            True if rows were written; False for an empty day, recorded or not.
        """
        day = processed.attrs["openaq_day"]
        if processed.sizes.get("row", 0) == 0:
            if multidim.ledger(repo):
                multidim.mark_written(repo, day, label=self.name)
                logger.info(f"{self.name}: {day} has no files; recorded as empty")
            return False
        rows = processed.to_dataframe().reset_index(drop=True)
        stored_ids, start = _stored(repo)
        return multidim.append_partition(
            repo, to_dataset(rows, stored_ids, start, day), day, label=self.name
        )


def open_openaq(
    start,
    end,
    parameter: str | Iterable[str] | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Measurements between two times, with their sensors' attributes, as one table.

    Only the days that can hold such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        parameter: Keep only these parameters (``"pm25"``, ``["o3", "no2"]``).
        bbox: Keep only measurements inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, ``value``, ``latitude``,
        ``longitude``, ``utc_offset_minutes`` and the sensor's ``sensor_id``,
        ``location_id``, ``location_name``, ``parameter`` and ``units``, sorted by time.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    days = store["day_date"].values
    # A file's local day spans UTC from up to 14 hours before it to 12 after.
    wanted = (days >= np.datetime64(start - pd.Timedelta(1, "D"), "ns")) & (
        days < np.datetime64(end + pd.Timedelta(1, "D"), "ns")
    )
    first = np.asarray(group["day_start"][:])[wanted]
    count = np.asarray(group["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    obs = store[["time", "value", "latitude", "longitude", "utc_offset_minutes", "sensor_index"]]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = obs["latitude"].values, obs["longitude"].values
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    sensors = store[["sensor_id", "location_id", "location_name", "parameter", "units"]].load()
    index = obs["sensor_index"].values
    if parameter is not None:
        wanted_params = {parameter} if isinstance(parameter, str) else set(parameter)
        keep &= np.isin(sensors["parameter"].values[index], list(wanted_params))
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = sensors.isel(sensor=obs["sensor_index"].values).rename(sensor="observation")
    out = xr.merge([obs.drop_vars("sensor_index"), attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "ArchiveIndex",
    "OpenAQProvider",
    "SETTLE_DAYS",
    "STORE_PREFIX",
    "open_openaq",
    "parse_csv",
    "rows_to_columns",
    "settled",
    "to_dataset",
]
