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
  ``location_id``, ``location_name``, ``parameter``, ``units`` and ``source_units``. A
  sensor's row is written when it is first seen and never changed.
* ``day`` -- one row per day written: ``day_date``, ``day_start`` (its first row on
  ``observation``) and ``day_count``. :func:`open_openaq` uses it to read only the rows of
  the days asked for rather than the whole time column.

A day is the local date the file is named for, so its rows span about a day either side of
that UTC day; the store is therefore ordered by day, not strictly by ``time``.

Units. Each parameter is stored in one unit (:data:`CANONICAL_UNITS`): particulate mass
and gases in ``µg/m³``, particle counts in ``particles/cm³``, temperature in ``°C``,
pressure in ``hPa``, wind speed in ``m/s``, CO2 and CH4 in ``ppm``. Gases published as
mixing ratios (``ppm``, ``ppb``) are converted at 25 °C and 1 atm, the US EPA reference
under which those networks report. ``source_units`` keeps the unit a sensor published in;
a value already in the stored unit is kept bit for bit, and a parameter or unit with no
known conversion is kept as published, its ``units`` then naming the source unit. Nothing
is quality-filtered, and negative values from low-cost sensors are kept.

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

import asyncio
import gzip
import io
import pathlib
import re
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
#: Concurrent S3 reads; the files are tens of kB each.
S3_WORKERS = 64
#: The shared client's pool must be as large as the reads in flight; s3fs's default is 10.
STORAGE_OPTIONS = {"anon": True, "config_kwargs": {"max_pool_connections": S3_WORKERS}}
#: Concurrent listing requests, and the listing client's connection pool.
LIST_CONCURRENCY = 256
LIST_ATTEMPTS = 5
#: Days after its date that a day's files are final. They are exported once, about four
#: days on; the fifth leaves a margin for the export running late.
SETTLE_DAYS = 5
#: The archive's first file day (five locations; the rest start in 2007 or later).
FIRST_DAY = "2006-11-13"
#: :meth:`OpenAQProvider.fetch`'s input for a settled day with no files.
EMPTY_SOURCE = "empty:"
#: Seconds after which a listing of the location prefixes is taken again even if it was
#: final when taken, to pick up locations added since.
LOCATIONS_TTL = 24 * 3600

#: Other spellings of a column: some 2022 files head ``parameter`` as ``measurand``.
ALIASES = {"measurand": "parameter"}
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
    "value": {"long_name": "measured value, in the sensor's units (see units)"},
    "sensor_id": {"long_name": "OpenAQ sensor id"},
    "location_id": {"long_name": "OpenAQ location id"},
    "location_name": {"long_name": "OpenAQ location name"},
    "parameter": {"long_name": "OpenAQ parameter name, e.g. pm25, o3, no2"},
    "units": {"long_name": "units of value for this sensor: one per parameter where known"},
    "source_units": {"long_name": "units the sensor's values were published in"},
    "day_date": {"long_name": "local date of the files written in this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}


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


def list_many(paths: List[str], recursive: bool = False) -> List[List[str]]:
    """Each path's child prefixes, or with ``recursive`` every key under it, concurrently.

    One asynchronous client with a pool of :data:`LIST_CONCURRENCY` connections: through
    s3fs's default pool of 10, listing ran at ~75 prefixes a second; with 256, ~870. A
    path that does not exist lists as empty. Listings are never cached, so a day's files
    exported since the last listing are seen.
    """
    import s3fs

    async def run() -> List[List[str]]:
        fs = s3fs.S3FileSystem(
            anon=True,
            asynchronous=True,
            skip_instance_cache=True,
            use_listings_cache=False,
            config_kwargs={"max_pool_connections": LIST_CONCURRENCY},
        )
        session = await fs.set_session()
        slots = asyncio.Semaphore(LIST_CONCURRENCY)

        async def one(path: str) -> List[str]:
            async with slots:
                for attempt in range(1, LIST_ATTEMPTS + 1):
                    try:
                        if recursive:
                            return await fs._find(path)
                        return await fs._ls(path, detail=False, refresh=True)
                    except FileNotFoundError:
                        return []
                    except OSError:
                        if attempt == LIST_ATTEMPTS:
                            raise
                        await asyncio.sleep(2**attempt)
            raise AssertionError("unreachable")

        try:
            return list(await asyncio.gather(*(one(p) for p in paths)))
        finally:
            await session.close()

    return asyncio.run(run())


def list_locations() -> List[int]:
    """Every location id with a prefix in the archive."""
    ids = []
    for path in list_many([f"{BUCKET}/{PREFIX}/"])[0]:
        match = re.search(r"locationid=(\d+)$", path.rstrip("/"))
        if match:
            ids.append(int(match.group(1)))
    return sorted(ids)


def location_years(locations: List[int]) -> Dict[int, List[int]]:
    """The years each location has files for."""
    listings = list_many([f"{BUCKET}/{PREFIX}/locationid={loc}/" for loc in locations])
    return {
        loc: sorted(
            int(m.group(1))
            for path in paths
            if (m := re.search(r"year=(\d{4})$", path.rstrip("/")))
        )
        for loc, paths in zip(locations, listings)
    }


def year_keys(locations: List[int], year: int) -> List[str]:
    """Every key of ``year`` under each of ``locations``."""
    listings = list_many(
        [f"{BUCKET}/{PREFIX}/locationid={loc}/year={year}/" for loc in locations], recursive=True
    )
    return [key for keys in listings for key in keys]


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
    """Which locations have a file for which day, listed from the bucket and cached."""

    def __init__(self):
        """An empty index; the bucket is listed on first use."""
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
        years = location_years(locations)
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
            keys = year_keys(active, day.year)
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
    frame.columns = [ALIASES.get(c.strip(), c.strip()) for c in frame.columns]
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


#: Molar volume of an ideal gas at 25 °C and 1 atm (the US EPA's reference conditions),
#: L/mol, for converting a mixing ratio to a mass concentration. EU stations report gases
#: in µg/m³ already (at 20 °C) and are left as they are.
MOLAR_VOLUME = 24.45
#: g/mol. NOx is reported as NO2.
MOLAR_MASS = {
    "o3": 47.997,
    "no2": 46.0055,
    "nox": 46.0055,
    "no": 30.006,
    "so2": 64.066,
    "co": 28.010,
    "nh3": 17.031,
    "h2s": 34.08,
    "co2": 44.009,
    "ch4": 16.043,
}
MASS = "µg/m³"
COUNT = "particles/cm³"
#: The unit each parameter is stored in. A parameter not listed, or given in a unit with
#: no conversion below, keeps its source unit (``units`` then equals ``source_units``).
CANONICAL_UNITS: Dict[str, str] = {
    **{p: MASS for p in ("pm1", "pm25", "pm4", "pm10", "bc")},
    **{p: COUNT for p in ("um003", "um005", "um010", "um025", "um050", "um100")},
    **{p: MASS for p in ("o3", "no2", "nox", "no", "so2", "co", "nh3", "h2s")},
    "co2": "ppm",
    "ch4": "ppm",
    "temperature": "°C",
    "humidity": "%",
    "relativehumidity": "%",
    "rh": "%",
    "pressure": "hPa",
    "wind_speed": "m/s",
    "wind_direction": "deg",
}
#: (scale, offset) into the canonical unit, by canonical unit and source-unit key.
_LINEAR: Dict[str, Dict[str, tuple[float, float]]] = {
    MASS: {"µg/m3": (1.0, 0.0), "mg/m3": (1000.0, 0.0), "ng/m3": (1e-3, 0.0)},
    COUNT: {"particles/cm3": (1.0, 0.0)},
    "°C": {"c": (1.0, 0.0), "f": (5 / 9, -32 * 5 / 9), "k": (1.0, -273.15)},
    "%": {"%": (1.0, 0.0)},
    "hPa": {
        "hpa": (1.0, 0.0),
        "mb": (1.0, 0.0),
        "mbar": (1.0, 0.0),
        "pa": (0.01, 0.0),
        "kpa": (10.0, 0.0),
    },  # fmt: skip
    "m/s": {
        "m/s": (1.0, 0.0),
        "km/h": (1 / 3.6, 0.0),
        "mph": (0.44704, 0.0),
        "knots": (0.514444, 0.0),
        "kt": (0.514444, 0.0),
    },  # fmt: skip
    "deg": {"deg": (1.0, 0.0), "degrees": (1.0, 0.0)},
    "ppm": {"ppm": (1.0, 0.0), "ppb": (1e-3, 0.0)},
}
#: Mixing ratios, as parts per billion.
_PPB = {"ppb": 1.0, "ppm": 1e3, "ppt": 1e-3}


def unit_key(units: str) -> str:
    """A source unit spelled one way: ``μg/m³``, ``ug/m3`` and ``µg/m³`` are one unit."""
    key = units.strip().lower().replace("μ", "µ").replace("³", "3").replace("°", "")
    return "µ" + key[1:] if key.startswith("ug/") else key


def conversion(parameter: str, units: str) -> tuple[float, float, str] | None:
    """``(scale, offset, unit)`` taking ``parameter`` in ``units`` to its stored unit.

    None when the parameter has no stored unit or ``units`` has no conversion to it.
    """
    target = CANONICAL_UNITS.get(parameter)
    if target is None:
        return None
    key = unit_key(units)
    if key in _LINEAR.get(target, {}):
        return (*_LINEAR[target][key], target)
    mass = MOLAR_MASS.get(parameter)
    if target == MASS and mass is not None and key in _PPB:
        return _PPB[key] * mass / MOLAR_VOLUME, 0.0, target
    if target == "ppm" and mass is not None and key == "µg/m3":
        return MOLAR_VOLUME / mass / 1e3, 0.0, target
    return None


_UNCONVERTED: set[tuple[str, str]] = set()


def to_canonical_units(rows: pd.DataFrame) -> pd.DataFrame:
    """``rows`` with each value in its parameter's stored unit.

    ``units`` becomes the stored unit and ``source_units`` keeps the published one. A
    value already in the stored unit is left bit for bit as published.
    """
    rows = rows.assign(source_units=rows["units"])
    for (parameter, units), index in rows.groupby(["parameter", "units"]).groups.items():
        found = conversion(parameter, units)
        if found is None:
            if (parameter, units) not in _UNCONVERTED:
                _UNCONVERTED.add((parameter, units))
                logger.warning(f"openaq: no conversion for {parameter} in {units!r}; kept")
            continue
        scale, offset, target = found
        if (scale, offset) != (1.0, 0.0):
            rows.loc[index, "value"] = rows.loc[index, "value"] * scale + offset
        rows.loc[index, "units"] = target
    return rows


#: Columns kept per measurement, and per sensor.
OBS_COLUMNS = ("time", "utc_offset_minutes", "sensor_id", "latitude", "longitude", "value")
SENSOR_COLUMNS = ("sensor_id", "location_id", "location_name", "parameter", "units", "source_units")


_OBS_DTYPES = {
    "time": "datetime64[ns]",
    "utc_offset_minutes": "int16",
    "sensor_id": "int64",
    "latitude": "float64",
    "longitude": "float64",
    "value": "float64",
}
_SENSOR_DTYPES = {
    "sensor_id": "int64",
    "location_id": "int64",
    "location_name": object,
    "parameter": object,
    "units": object,
    "source_units": object,
}


def read_file(raw: bytes) -> tuple[pd.DataFrame, pd.DataFrame]:
    """One archive file as its typed measurements and its distinct sensors.

    The strings naming a sensor are kept once per sensor, not once per row: a day of the
    current archive is ~25 million rows.
    """
    rows = to_canonical_units(rows_to_columns(parse_csv(raw)))
    sensors = rows.drop_duplicates("sensor_id", keep="first")[list(SENSOR_COLUMNS)]
    return rows[list(OBS_COLUMNS)], sensors


def day_table(
    measurements: List[pd.DataFrame], sensors: List[pd.DataFrame], day: str
) -> xr.Dataset:
    """A day's files as one table: measurements on ``row``, sensors on ``seen``.

    Measurements are ordered by sensor, then time; a repeat of a sensor's time keeps the
    first. Every sensor is listed once, with the first metadata seen for it.
    """
    obs = (
        pd.concat(measurements, ignore_index=True)
        if measurements
        else pd.DataFrame({c: pd.Series(dtype=d) for c, d in _OBS_DTYPES.items()})
    )
    obs = obs.sort_values(["sensor_id", "time"], kind="stable").drop_duplicates(
        ["sensor_id", "time"], keep="first"
    )
    seen = (
        pd.concat(sensors, ignore_index=True).drop_duplicates("sensor_id", keep="first")
        if sensors
        else pd.DataFrame({c: pd.Series(dtype=d) for c, d in _SENSOR_DTYPES.items()})
    )
    ds = xr.Dataset(
        {
            **{c: ("row", obs[c].to_numpy(_OBS_DTYPES[c])) for c in OBS_COLUMNS},
            **{f"seen_{c}": ("seen", seen[c].to_numpy(_SENSOR_DTYPES[c])) for c in SENSOR_COLUMNS},
        }
    )
    ds.attrs["openaq_day"] = day
    return ds


def to_dataset(table: xr.Dataset, stored_ids: np.ndarray, start: int) -> xr.Dataset:
    """A :func:`day_table` in the store's layout, given the sensor ids the store has.

    Args:
        table: The day, from :func:`day_table`.
        stored_ids: ``sensor_id`` as stored, in order.
        start: The store's length on ``observation``, where the day's rows will begin.

    Returns:
        Variables on ``observation``, on ``sensor`` (sensors new to the store only) and on
        ``day`` (one row).
    """
    day = table.attrs["openaq_day"]
    known = pd.Index(stored_ids)
    seen_ids = table["seen_sensor_id"].values
    new = np.flatnonzero(~pd.Index(seen_ids).isin(known))
    index = known.append(pd.Index(seen_ids[new]))
    if not index.is_unique:
        raise ValueError(f"openaq: duplicate sensor ids in the store's sensor table ({day})")
    sensor_index = index.get_indexer(table["sensor_id"].values)
    if (sensor_index < 0).any():
        raise ValueError(f"openaq: measurements of a sensor not in the day's sensors ({day})")
    obs = "observation"
    ds = xr.Dataset(
        {
            "time": (obs, table["time"].values),
            "utc_offset_minutes": (obs, table["utc_offset_minutes"].values),
            "sensor_index": (obs, sensor_index.astype("int32")),
            "latitude": (obs, table["latitude"].values),
            "longitude": (obs, table["longitude"].values),
            "value": (obs, table["value"].values),
            **{c: ("sensor", table[f"seen_{c}"].values[new]) for c in SENSOR_COLUMNS},
            "day_date": ("day", np.array([np.datetime64(day, "ns")])),
            "day_start": ("day", np.array([start], dtype="int64")),
            "day_count": ("day", np.array([table.sizes["row"]], dtype="int64")),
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
        workers: Concurrent S3 reads; at most :data:`S3_WORKERS`, the client's pool.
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
        self.index = index if index is not None else ArchiveIndex()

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

    def _read(self, uri: str) -> tuple[pd.DataFrame, pd.DataFrame] | None:
        """One file, or None if it is gone or still unreadable after a second read.

        A transient failure to fetch raises (``read_bytes`` retries first), so the day is
        retried. A file that is listed but absent (404), or whose content cannot be
        parsed twice running, is broken upstream: failing the day for it would stop the
        lane at that day for good, so it is skipped with a warning instead.
        """
        for attempt in (1, 2):
            raw = read_bytes(uri, retries=5, backoff=2.0, storage_options=STORAGE_OPTIONS)
            if raw is None:
                logger.warning(f"{self.name}: {uri} listed but not readable; skipped")
                return None
            try:
                return read_file(raw)
            except (OSError, EOFError, ValueError, pd.errors.ParserError) as exc:
                if attempt == 2:
                    logger.warning(f"{self.name}: skipped unparseable {uri}: {exc}")
        return None

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Read every file of the day into a :func:`day_table`.

        Which sensors are new depends on the store, so the sensor table is finished by
        :meth:`write_to_icechunk`.
        """
        day = f"{naive_utc(it):%Y-%m-%d}"
        uris = [u for u in input_files if u != EMPTY_SOURCE]
        started = time.monotonic()
        with ThreadPoolExecutor(self.workers) as pool:
            files = [f for f in pool.map(self._read, uris) if f is not None]
        if uris and not files:
            raise RuntimeError(f"{self.name}: none of the {len(uris)} file(s) for {day} read")
        table = day_table([f[0] for f in files], [f[1] for f in files], day)
        logger.info(
            f"{self.name}: {table.sizes['row']} measurement(s) from {len(files)} file(s) "
            f"for {day} in {time.monotonic() - started:.0f} s"
        )
        return table

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the day's rows, its new sensors and its index row, with the ledger.

        Returns:
            True if rows were written; False for an empty day, recorded or not.
        """
        day = processed.attrs["openaq_day"]
        if processed.sizes.get("row", 0) == 0:
            # Recorded only once the store exists: a ledger on an empty group would be
            # replaced by the first append. The partitions start at the archive's first
            # day (:data:`FIRST_DAY`), so no empty day precedes the store.
            if multidim.ledger(repo):
                multidim.mark_written(repo, day, label=self.name)
                logger.info(f"{self.name}: {day} has no files; recorded as empty")
            return False
        stored_ids, start = _stored(repo)
        return multidim.append_partition(
            repo, to_dataset(processed, stored_ids, start), day, label=self.name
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
        ``location_id``, ``location_name``, ``parameter``, ``units`` and ``source_units``,
        sorted by time.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    # One snapshot for the day index and the rows it points at.
    session = repo.readonly_session("main")
    group = zarr.open_group(session.store, mode="r")
    store = xr.open_zarr(session.store, consolidated=False)
    days = store["day_date"].values
    # Local day D spans UTC from D - 14 h (UTC+14) to D + 36 h (UTC-12), so its file can
    # hold times in [start, end) only if D lies in (start - 36 h, end + 14 h).
    lowest = (start - pd.Timedelta(36, "h")).floor("D")
    wanted = (days >= np.datetime64(lowest, "ns")) & (
        days < np.datetime64(end + pd.Timedelta(14, "h"), "ns")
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
    sensors = store[list(SENSOR_COLUMNS)].load()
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
    "FIRST_DAY",
    "SETTLE_DAYS",
    "STORE_PREFIX",
    "open_openaq",
    "parse_csv",
    "rows_to_columns",
    "settled",
    "to_dataset",
]
