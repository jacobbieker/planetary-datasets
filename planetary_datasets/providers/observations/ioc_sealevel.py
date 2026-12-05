"""IOC Sea Level Station Monitoring Facility: raw real-time tide-gauge data.

The facility (https://www.ioc-sealevelmonitoring.org, run by VLIZ for UNESCO/IOC) collects
real-time sea level from ~1,350 tide gauges worldwide over the GTS, FTP, HTTP and BGAN, most
sampling every minute, and serves it as received, without quality control. A station has
one or more sensors, each named by its type: ``rad`` (radar), ``prs`` (pressure), ``flt``
(float), ``bub`` (bubbler), ``enc`` (encoder), ``ra2``/``ra3``/``pr1``/``pr2``... (second
instruments), and also ``bat`` (battery voltage), ``atm`` (air pressure) and ``sw1``/``sw2``
(switch states). All of them are kept.

This provider copies one UTC day of every station at a time into
``bkr/obs/ioc_slsmf.icechunk`` through the version 1 web service (``service.php``):

* ``query=stationlist`` and ``query=sensorlist`` once per provider (refreshed daily) for the
  roster and each sensor's id, units, sampling rate and last report time;
* ``query=data&code=<station>&timestart=<day>T00:00&timestop=<day+1>T00:00&format=json``
  per station and day, which answers ``[{"slevel": 2.444, "stime": "2015-01-01 00:01:00",
  "sensor": "rad"}, ...]`` for every sensor. The window is inclusive at both ends, so the
  next midnight's values are dropped. One request may cover at most 30 days or 150,000
  records; a day of the busiest station is ~12,000. ``-999`` (missing) is left out by the
  service.

A station whose sensors all last reported before the day is not asked for it.

Terms (flagged: non-commercial; registration asked for). The facility's disclaimer
(https://www.ioc-sealevelmonitoring.org/disclaimer.php) says:

    "The data and products available through this web-site are made available in
    accordance with the IOC Oceanographic Data Exchange Policy as adopted by the 22nd
    session of IOC Assembly in Resolution 6. Data and products available on this web-site
    may not be used for any commercial purposes. Commercial users should contact the
    relevant data originators."

    "The data presented under this service has not undergone any quality control and data
    is provided as received."

Its services page (https://www.ioc-sealevelmonitoring.org/service.php) says of the web
service: "Most of the station descriptive metadata and the station real-time data is
accessible through a REST web service. Users are required to register for this service.
Having your contact details will enable us to keep track of the use of this facility,
solve performance problems at network level and contact you in case of changes or
maintenance activities." The version 1 endpoint used here answers without a key; register
(and say who is running it) before any bulk download. The version 2 API's OpenAPI document
gives its licence as "CC-BY 4.0" pointing at the same exchange policy; the stricter,
non-commercial wording of the disclaimer is recorded in the store's attributes. Cite as:
Flanders Marine Institute (VLIZ); Intergovernmental Oceanographic Commission (IOC):
Sea level station monitoring facility. DOI 10.14284/482.

Layout. Flat and ragged, like :mod:`.openaq`, with four growing dimensions written in one
commit per day:

* ``observation`` -- one row per value: ``time`` (UTC), ``station_index`` (row on
  ``station``), ``sensor_index`` (row on ``sensor``) and ``value`` (as published, in the
  sensor's units; float64). Within a day the rows are ordered by station, sensor, time.
* ``station`` -- ``station_code``, ``station_name``, ``country`` (the facility's
  three-letter code), ``country_name``, ``latitude``, ``longitude``, ``gloss_id``,
  ``wmo_header``, ``dcp_id``, ``transmission`` and ``station_sensors`` (the sensor types
  listed when the station was first written). Written when first seen, never changed.
* ``sensor`` -- one row per (station, sensor type): ``sensor_station_index``,
  ``sensor_type``, ``sensor_id`` (the facility's id; -1 if the sensor is no longer
  listed), ``sensor_units``, ``sensor_rate`` (minutes) and ``sensor_samples``.
* ``day`` -- ``day_date``, ``day_start`` and ``day_count``, so :func:`open_ioc_sealevel`
  reads only the days asked for.

Settling. Values arrive within minutes but late GTS bulletins trickle in, so a day is read
:data:`SETTLE_DAYS` after it. A settled day with no values (or one the service rejects as
"Invalid date provided", before its archive) is recorded in the ledger without rows once
the store exists.
"""

from __future__ import annotations

import json
import pathlib
import re
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Iterable, List, Sequence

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

SERVICE_URL = "https://www.ioc-sealevelmonitoring.org/service.php"
STORE_PREFIX = "bkr/obs/ioc_slsmf.icechunk"
#: Days after a UTC day that it is read.
SETTLE_DAYS = 2
#: First day the Dagster partitions offer. The service rejects 2000 as an invalid date and
#: serves 2008; the archive's exact start is not documented.
FIRST_DAY = "2007-01-01"
#: Concurrent data requests. The facility is one server run for monitoring, not bulk use.
WORKERS = 2
#: Seconds after which the station and sensor lists are fetched again.
ROSTER_TTL = 24 * 3600
#: Sent with every request, so the facility can tell who is calling.
HEADERS = {"User-Agent": "planetary-datasets (+https://github.com/jacobbieker/planetary-datasets)"}
STORAGE_OPTIONS = {"headers": HEADERS}
#: :meth:`IOCSeaLevelProvider.fetch`'s input for a settled day with no station to ask.
EMPTY_SOURCE = "empty:"
#: The error the service gives for a day outside its archive.
INVALID_DATE = "invalid date"
#: Share of a day's stations allowed to fail before the day is failed instead.
MAX_FAILED_SHARE = 0.5

STORE_ATTRS = {
    "title": "IOC Sea Level Station Monitoring Facility: raw real-time sea level",
    "source": f"{SERVICE_URL} (version 1 web service; VLIZ for UNESCO/IOC)",
    "references": "https://doi.org/10.14284/482",
    "comment": "Not quality controlled: data as received by the facility.",
    "license": (
        "IOC Oceanographic Data Exchange Policy (IOC Assembly Resolution XXII-6). The "
        "facility's disclaimer: data and products may not be used for any commercial "
        "purposes; commercial users should contact the data originators. "
        "https://www.ioc-sealevelmonitoring.org/disclaimer.php"
    ),
    "terms_flags": "non-commercial, registration-requested",
}

STATION_COLUMNS = (
    "station_code",
    "station_name",
    "country",
    "country_name",
    "latitude",
    "longitude",
    "gloss_id",
    "wmo_header",
    "dcp_id",
    "transmission",
    "station_sensors",
)
_STATION_DTYPES = {c: object for c in STATION_COLUMNS} | {
    "latitude": "float64",
    "longitude": "float64",
}
SENSOR_COLUMNS = (
    "sensor_type",
    "sensor_id",
    "sensor_units",
    "sensor_rate",
    "sensor_samples",
)
_SENSOR_DTYPES = {
    "sensor_type": object,
    "sensor_id": "int64",
    "sensor_units": object,
    "sensor_rate": "float64",
    "sensor_samples": "float64",
}

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "measurement time, UTC"},
    "station_index": {"long_name": "row of this value's station on the station dimension"},
    "sensor_index": {"long_name": "row of this value's sensor on the sensor dimension"},
    "value": {
        "long_name": "value as received (sea level for level sensors), unquality-controlled",
        "comment": "relative to the gauge's own datum; units per sensor (sensor_units)",
    },
    "station_code": {"long_name": "IOC SLSMF station code"},
    "station_name": {"long_name": "station name"},
    "country": {"long_name": "country code as the facility gives it"},
    "country_name": {"long_name": "country name"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "gloss_id": {"long_name": "GLOSS station number; empty if none"},
    "wmo_header": {"long_name": "WMO bulletin header the station reports under; empty if none"},
    "dcp_id": {"long_name": "data collection platform id; empty if none"},
    "transmission": {"long_name": "facility transmission type code (SL, SW, SF, SB, SS, SD)"},
    "station_sensors": {
        "long_name": "sensor types listed when the station was first written, comma separated",
        "comment": "the sensor dimension is authoritative",
    },
    "sensor_station_index": {"long_name": "row of this sensor's station on the station dimension"},
    "sensor_type": {"long_name": "sensor type code: rad, prs, flt, bub, enc, ra2, bat, atm, ..."},
    "sensor_id": {"long_name": "facility sensor id; -1 if not listed when first written"},
    "sensor_units": {"long_name": "units of value for this sensor, as the facility gives them"},
    "sensor_rate": {"long_name": "sampling interval", "units": "minutes"},
    "sensor_samples": {"long_name": "samples averaged per value"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}


def settled(day: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether ``day`` (UTC) is at least :data:`SETTLE_DAYS` old."""
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    return now - naive_utc(day).normalize() >= pd.Timedelta(SETTLE_DAYS, "D")


def data_url(code: str, day: pd.Timestamp) -> str:
    """The data query for one station and UTC day (both midnights, inclusive)."""
    end = day + pd.Timedelta(1, "D")
    return (
        f"{SERVICE_URL}?query=data&code={code}&timestart={day:%Y-%m-%dT%H:%M}"
        f"&timestop={end:%Y-%m-%dT%H:%M}&format=json"
    )


def code_of(url: str) -> str:
    """The station code of a :func:`data_url`."""
    match = re.search(r"[?&]code=([^&]+)", url)
    if match is None:
        raise ValueError(f"not a data query: {url}")
    return match.group(1)


def _text(value, first_word: bool = False) -> str:
    """``value`` as plain text: HTML removed, whitespace collapsed; "" for None."""
    if value is None:
        return ""
    words = re.sub(r"<[^>]*>.*?</[^>]*>|<[^>]*>|&nbsp;", " ", str(value)).split()
    if first_word:
        return words[0] if words else ""
    return " ".join(words)


def _number(value) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return np.nan


def parse_stationlist(raw: bytes) -> pd.DataFrame:
    """``query=stationlist`` JSON as one row per station code.

    The list has a row per station and listed sensor; the first is kept.
    """
    rows = {}
    for item in json.loads(raw):
        code = str(item.get("Code") or item.get("code") or "").strip()
        if not code or code in rows:
            continue
        rows[code] = {
            "station_code": code,
            "station_name": str(item.get("Location") or "").strip(),
            "country": str(item.get("country") or "").strip(),
            "country_name": str(item.get("countryname") or "").strip(),
            "latitude": _number(item.get("Lat", item.get("lat"))),
            "longitude": _number(item.get("Lon", item.get("lon"))),
            "gloss_id": _text(item.get("GlossID"), first_word=True),
            "wmo_header": _text(item.get("WMO")),
            "dcp_id": _text(item.get("DCP_ID")),
            "transmission": _text(item.get("type")),
        }
    return pd.DataFrame(
        list(rows.values()), columns=[c for c in STATION_COLUMNS if c != "station_sensors"]
    )


def parse_sensorlist(raw: bytes) -> pd.DataFrame:
    """``query=sensorlist`` JSON as one row per (station code, sensor type).

    Returns:
        Columns ``station_code``, the :data:`SENSOR_COLUMNS` and ``last_time`` (the
        sensor's last value, UTC; NaT if not given).
    """
    rows = []
    for item in json.loads(raw):
        code = str(item.get("code") or "").strip()
        kind = str(item.get("sensortype") or "").strip()
        if not code or not kind:
            continue
        sensor_id = _number(item.get("sensorid"))
        rows.append(
            {
                "station_code": code,
                "sensor_type": kind,
                "sensor_id": -1 if np.isnan(sensor_id) else int(sensor_id),
                "sensor_units": str(item.get("units") or "").strip(),
                "sensor_rate": _number(item.get("rate")),
                "sensor_samples": _number(item.get("samples")),
                "last_time": pd.to_datetime(item.get("lasttime"), errors="coerce"),
            }
        )
    frame = pd.DataFrame(rows, columns=["station_code", *SENSOR_COLUMNS, "last_time"])
    frame["last_time"] = pd.to_datetime(frame["last_time"]).astype("datetime64[ns]")
    return frame.drop_duplicates(["station_code", "sensor_type"], keep="first")


class StationRoster:
    """The facility's station and sensor lists, fetched on first use and daily after.

    Args:
        stations: A :func:`parse_stationlist` table to use instead of fetching.
        sensors: A :func:`parse_sensorlist` table to use instead of fetching.
    """

    def __init__(self, stations: pd.DataFrame | None = None, sensors: pd.DataFrame | None = None):
        """A roster, fixed if both tables are given, else fetched when needed."""
        self._fixed = stations is not None and sensors is not None
        self._stations = stations
        self._sensors = sensors
        self._fetched_at = 0.0

    def _refresh(self) -> None:
        if self._fixed or (
            self._stations is not None and time.monotonic() - self._fetched_at < ROSTER_TTL
        ):
            return
        stations = read_bytes(
            f"{SERVICE_URL}?query=stationlist&showall=all&format=json",
            retries=5,
            backoff=5.0,
            storage_options=STORAGE_OPTIONS,
        )
        sensors = read_bytes(
            f"{SERVICE_URL}?query=sensorlist&showall=all&format=json",
            retries=5,
            backoff=5.0,
            storage_options=STORAGE_OPTIONS,
        )
        if stations is None or sensors is None:
            raise RuntimeError("ioc_sealevel: the station or sensor list is unavailable")
        self._stations = parse_stationlist(stations)
        self._sensors = parse_sensorlist(sensors)
        self._fetched_at = time.monotonic()
        logger.info(
            f"ioc_sealevel: roster of {len(self._stations)} station(s), "
            f"{len(self._sensors)} sensor(s)"
        )

    @property
    def stations(self) -> pd.DataFrame:
        """One row per station (:func:`parse_stationlist`)."""
        self._refresh()
        return self._stations

    @property
    def sensors(self) -> pd.DataFrame:
        """One row per station and sensor type (:func:`parse_sensorlist`)."""
        self._refresh()
        return self._sensors

    def codes_for(self, day: pd.Timestamp) -> List[str]:
        """Stations that may have values on ``day``: all but those last heard before it."""
        last = self.sensors.groupby("station_code")["last_time"].max()
        codes = self.stations["station_code"]
        heard = last.reindex(codes.values).to_numpy("datetime64[ns]")
        keep = np.isnat(heard) | (heard >= np.datetime64(naive_utc(day).normalize(), "ns"))
        return sorted(codes.values[keep].tolist())


class ServiceError(RuntimeError):
    """The data service answered a station's query with an error."""


def parse_data(raw: bytes, day: pd.Timestamp) -> pd.DataFrame:
    """A ``query=data`` JSON answer as ``sensor``, ``time`` and ``value`` within ``day``.

    Returns:
        The rows from ``day`` 00:00 up to (not including) the next midnight; empty for a
        day the service calls an invalid date (outside its archive).

    Raises:
        ServiceError: The answer is an error other than an invalid date.
        ValueError: The answer is not JSON.
    """
    items = json.loads(raw)
    if isinstance(items, dict):
        items = [items]
    errors = [i["error"] for i in items if isinstance(i, dict) and "error" in i]
    if errors:
        if all(INVALID_DATE in str(e).lower() for e in errors):
            items = []
        else:
            raise ServiceError("; ".join(str(e) for e in errors))
    frame = pd.DataFrame(
        {
            "sensor": [str(i.get("sensor") or "") for i in items],
            "time": pd.to_datetime([i.get("stime") for i in items], errors="coerce"),
            "value": [_number(i.get("slevel")) for i in items],
        }
    )
    start = naive_utc(day).normalize()
    within = (frame["time"] >= start) & (frame["time"] < start + pd.Timedelta(1, "D"))
    frame = frame[within & (frame["sensor"] != "")]
    frame["time"] = frame["time"].astype("datetime64[ns]")
    return frame.reset_index(drop=True)


def day_table(values: Dict[str, pd.DataFrame], roster: StationRoster, day: str) -> xr.Dataset:
    """A day's values on ``row``, with the stations (``st_``) and sensors (``se_``) seen.

    Rows are ordered by station, sensor and time; a repeated time keeps the first value.
    """
    frames = [
        frame.assign(station_code=code) for code, frame in sorted(values.items()) if len(frame)
    ]
    obs = (
        pd.concat(frames, ignore_index=True)
        if frames
        else pd.DataFrame(
            {
                "sensor": pd.Series(dtype=object),
                "time": pd.Series(dtype="datetime64[ns]"),
                "value": pd.Series(dtype="float64"),
                "station_code": pd.Series(dtype=object),
            }
        )
    )
    obs = obs.sort_values(["station_code", "sensor", "time"], kind="stable").drop_duplicates(
        ["station_code", "sensor", "time"], keep="first"
    )
    codes = sorted(set(obs["station_code"]))
    listed = roster.sensors
    stations = roster.stations.set_index("station_code").reindex(codes)
    types = listed.groupby("station_code")["sensor_type"].agg(lambda s: ",".join(s))
    stations["station_sensors"] = types.reindex(codes).fillna("").values
    stations = stations.reset_index()
    for column, dtype in _STATION_DTYPES.items():
        stations[column] = stations[column].fillna("" if dtype is object else np.nan)
    pairs = obs[["station_code", "sensor"]].drop_duplicates()
    sensors = pairs.merge(
        listed.rename(columns={"sensor_type": "sensor"}), on=["station_code", "sensor"], how="left"
    )
    sensors["sensor_id"] = sensors["sensor_id"].fillna(-1).astype("int64")
    sensors["sensor_units"] = sensors["sensor_units"].fillna("")
    ds = xr.Dataset(
        {
            "time": ("row", obs["time"].to_numpy("datetime64[ns]")),
            "value": ("row", obs["value"].to_numpy("float64")),
            "row_station": ("row", obs["station_code"].to_numpy(object)),
            "row_sensor": ("row", obs["sensor"].to_numpy(object)),
            **{
                f"st_{c}": ("st", stations[c].to_numpy(_STATION_DTYPES[c])) for c in STATION_COLUMNS
            },
            "se_station_code": ("se", sensors["station_code"].to_numpy(object)),
            "se_sensor_type": ("se", sensors["sensor"].to_numpy(object)),
            **{
                f"se_{c}": ("se", sensors[c].to_numpy(_SENSOR_DTYPES[c]))
                for c in SENSOR_COLUMNS
                if c != "sensor_type"
            },
        }
    )
    ds.attrs["ioc_day"] = day
    return ds


def to_dataset(
    table: xr.Dataset,
    stored_codes: np.ndarray,
    stored_sensors: pd.MultiIndex,
    start: int,
) -> xr.Dataset:
    """A :func:`day_table` in the store's layout, given what the store already holds.

    Args:
        table: The day.
        stored_codes: ``station_code`` as stored, in order.
        stored_sensors: (station code, sensor type) of each stored sensor, in order.
        start: The store's length on ``observation``.

    Returns:
        Variables on ``observation``, ``station`` and ``sensor`` (new rows only) and
        ``day`` (one row). The store's attributes are set on its first write.
    """
    day = table.attrs["ioc_day"]
    known = pd.Index(stored_codes)
    seen = table["st_station_code"].values
    new_st = np.flatnonzero(~pd.Index(seen).isin(known))
    st_index = known.append(pd.Index(seen[new_st]))
    if not st_index.is_unique:
        raise ValueError(f"ioc_sealevel: duplicate station codes in the store ({day})")

    pairs = pd.MultiIndex.from_arrays(
        [table["se_station_code"].values, table["se_sensor_type"].values]
    )
    new_se = np.flatnonzero(~pairs.isin(stored_sensors))
    se_index = stored_sensors.append(pairs[new_se])
    if not se_index.is_unique:
        raise ValueError(f"ioc_sealevel: duplicate sensors in the store ({day})")

    station_index = st_index.get_indexer(table["row_station"].values)
    sensor_index = se_index.get_indexer(
        pd.MultiIndex.from_arrays([table["row_station"].values, table["row_sensor"].values])
    )
    if (station_index < 0).any() or (sensor_index < 0).any():
        raise ValueError(f"ioc_sealevel: values of a station or sensor not in the day ({day})")
    obs = "observation"
    ds = xr.Dataset(
        {
            "time": (obs, table["time"].values),
            "station_index": (obs, station_index.astype("int32")),
            "sensor_index": (obs, sensor_index.astype("int32")),
            "value": (obs, table["value"].values),
            **{c: ("station", table[f"st_{c}"].values[new_st]) for c in STATION_COLUMNS},
            "sensor_station_index": (
                "sensor",
                st_index.get_indexer(table["se_station_code"].values[new_se]).astype("int32"),
            ),
            **{c: ("sensor", table[f"se_{c}"].values[new_se]) for c in SENSOR_COLUMNS},
            "day_date": ("day", np.array([np.datetime64(day, "ns")])),
            "day_start": ("day", np.array([start], dtype="int64")),
            "day_count": ("day", np.array([table.sizes["row"]], dtype="int64")),
        }
    )
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    ds.attrs.update(STORE_ATTRS)
    return ds


def _stored(repo: icechunk.Repository) -> tuple[np.ndarray, pd.MultiIndex, int]:
    """Stored station codes, sensor keys and ``observation`` length; empty if none."""
    empty = (np.array([], dtype=object), pd.MultiIndex.from_arrays([[], []]), 0)
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return empty
    if "station_code" not in group:
        return empty
    codes = np.asarray(group["station_code"][:], dtype=object)
    owner = np.asarray(group["sensor_station_index"][:], dtype="int64")
    kinds = np.asarray(group["sensor_type"][:], dtype=object)
    sensors = pd.MultiIndex.from_arrays([codes[owner], kinds])
    return codes, sensors, int(group["time"].shape[0])


class IOCSeaLevelProvider(BaseProvider):
    """One UTC day of every IOC SLSMF station into ``bkr/obs/ioc_slsmf.icechunk``.

    Non-commercial use only; see the module docstring for the facility's terms.

    Attributes:
        workers: Concurrent data requests.
    """

    name = "ioc_sealevel"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, with names and values as published.
    names_in_writer = True
    workers = WORKERS

    def __init__(self, config=None, roster: StationRoster | None = None):
        """A provider reading stations from ``roster``, or a fresh :class:`StationRoster`."""
        super().__init__(config=config)
        self.roster = roster if roster is not None else StationRoster()

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Days not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m-%d}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The day's data queries, one per station, once it has settled."""
        day = naive_utc(it).normalize()
        if not settled(day):
            logger.debug(f"{self.name}: {day:%Y-%m-%d} has not settled yet")
            return []
        return [data_url(code, day) for code in self.roster.codes_for(day)] or [EMPTY_SOURCE]

    def _read(self, url: str, day: pd.Timestamp) -> pd.DataFrame | Exception:
        """One station's values, or the error that stopped them (logged)."""
        for attempt in (1, 2):
            try:
                raw = read_bytes(url, retries=4, backoff=5.0, storage_options=STORAGE_OPTIONS)
            except Exception as exc:  # noqa: BLE001 - counted against the day below
                logger.warning(f"{self.name}: {url} failed: {exc!r}")
                return exc
            if raw is None:
                return pd.DataFrame({"sensor": [], "time": [], "value": []})
            try:
                return parse_data(raw, day)
            except ServiceError as exc:
                logger.warning(f"{self.name}: {code_of(url)} answered {exc}; skipped")
                return exc
            except ValueError as exc:
                if attempt == 2:
                    logger.warning(f"{self.name}: unparseable answer for {url}: {exc}")
                    return exc
        raise AssertionError("unreachable")

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Query every station for the day into a :func:`day_table`.

        Raises:
            RuntimeError: More than :data:`MAX_FAILED_SHARE` of the stations failed; a
                station failing alone is skipped with a warning.
        """
        day = naive_utc(it).normalize()
        urls = [u for u in input_files if u != EMPTY_SOURCE]
        started = time.monotonic()
        with ThreadPoolExecutor(self.workers) as pool:
            answers = list(pool.map(lambda u: self._read(u, day), urls))
        failed = [u for u, a in zip(urls, answers) if isinstance(a, Exception)]
        if urls and len(failed) > MAX_FAILED_SHARE * len(urls):
            raise RuntimeError(
                f"{self.name}: {len(failed)} of {len(urls)} station(s) failed for {day:%Y-%m-%d}"
            )
        values = {code_of(u): a for u, a in zip(urls, answers) if not isinstance(a, Exception)}
        table = day_table(values, self.roster, f"{day:%Y-%m-%d}")
        logger.info(
            f"{self.name}: {table.sizes['row']} value(s) from {table.sizes['st']} of "
            f"{len(urls)} station(s) for {day:%Y-%m-%d} in {time.monotonic() - started:.0f} s"
            + (f"; {len(failed)} failed" if failed else "")
        )
        return table

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the day's rows, new stations and sensors, and its index row.

        Returns:
            True if rows were written; False for an empty day, recorded or not.
        """
        day = processed.attrs["ioc_day"]
        if processed.sizes.get("row", 0) == 0:
            # A ledger on an empty group would be replaced by the first append.
            if multidim.ledger(repo):
                multidim.mark_written(repo, day, label=self.name)
                logger.info(f"{self.name}: no values on {day}; recorded as empty")
            return False
        codes, sensors, start = _stored(repo)
        return multidim.append_partition(
            repo, to_dataset(processed, codes, sensors, start), day, label=self.name
        )


def open_ioc_sealevel(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    sensor_types: str | Iterable[str] | None = None,
    station_codes: Sequence[str] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Values between two times, with their station's and sensor's attributes.

    Only the days holding such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only stations inside ``(west, south, east, north)``, degrees.
        sensor_types: Keep only these sensor types (``"rad"``, ``["prs", "flt"]``).
        station_codes: Keep only these stations.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, ``value``, the station columns and the
        sensor columns, ordered by station, sensor and time.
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
    obs = store[["time", "value", "station_index", "sensor_index"]]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    stations = store[list(STATION_COLUMNS)].load()
    sensors = store[list(SENSOR_COLUMNS)].load()
    st = obs["station_index"].values.astype("int64")
    se = obs["sensor_index"].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = stations["latitude"].values[st], stations["longitude"].values[st]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    if sensor_types is not None:
        kinds = [sensor_types] if isinstance(sensor_types, str) else list(sensor_types)
        keep &= np.isin(sensors["sensor_type"].values[se], kinds)
    if station_codes is not None:
        keep &= np.isin(stations["station_code"].values[st], list(station_codes))
    picked = np.flatnonzero(keep)
    obs = obs.isel(observation=picked)
    out = xr.merge(
        [
            obs.drop_vars(["station_index", "sensor_index"]),
            stations.isel(station=st[picked]).rename(station="observation"),
            sensors.isel(sensor=se[picked]).rename(sensor="observation"),
        ],
        combine_attrs="override",
    )
    return out


__all__ = [
    "EMPTY_SOURCE",
    "FIRST_DAY",
    "IOCSeaLevelProvider",
    "SETTLE_DAYS",
    "STORE_PREFIX",
    "ServiceError",
    "StationRoster",
    "data_url",
    "open_ioc_sealevel",
    "parse_data",
    "parse_sensorlist",
    "parse_stationlist",
    "settled",
]
