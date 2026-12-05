"""NOAA CO-OPS water levels and meteorology from the Tides and Currents data API.

NOAA's Center for Operational Oceanographic Products and Services (CO-OPS) runs the
National Water Level Observation Network: ~300 active water-level stations on the US
coasts, the Great Lakes and the Pacific and Caribbean islands, most with meteorological
sensors too. Their data comes from the data API (:data:`API_URL`) a station and product
at a time, at most 31 days of 6-minute data (a year of hourly) per request, so a calendar
month of one station and product is one request.

Products kept, each in its own group of one store, :data:`STORE_PREFIX`:

* ``water_level``: 6-minute water level (``product=water_level``), verified where CO-OPS
  has verified it, preliminary otherwise (``verified`` says which), with ``sigma`` (the
  standard deviation of the 1-second samples) and the four data flags. From 1995.
* ``hourly_height``: verified hourly heights (``product=hourly_height``), back to the
  1850s at the oldest stations, with ``sigma`` and the inferred and limit flags.
* ``met``: 6-minute air and water temperature, air pressure, relative humidity and wind
  speed, direction and gust, one row per station and time, each with its flags packed
  into one byte. From 1995.

Water levels are requested in metres above station datum (``STND``), the one datum every
station has and that does not change between datum epochs. The station's tidal and
geodetic datums (MSL, MLLW, MHHW, NAVD88, IGLD, LWD) above STND are kept on its
``station`` row, fetched once when the station is first written, so a reader can convert.
Values are kept as the API prints them (float64). Times are UTC (``time_zone=gmt``).

Each group is laid out like :mod:`~planetary_datasets.providers.observations.openaq`:
``observation`` (``time``, ``station_index`` and the values, ordered by time, then
station), ``station`` (id, name, position, state, affiliations, ... written when first
seen) and ``day`` (``day_date``, ``day_start``, ``day_count``), which
:func:`open_coops` uses to read only the days asked for.

Stations are those the metadata API lists now (``type=waterlevels`` for the water-level
groups, ``type=met`` for ``met``), each asked for only from its ``established`` date on.
Discontinued stations are not in those lists and are not read.

Requests are spaced :data:`REQUEST_INTERVAL` apart. The API answers "no data" with a JSON
error and status 200, so a refused request (401/403/404/410, which :func:`read_bytes`
returns as None) is never taken for an empty month: it is retried after a long wait, and
then fails the month (:class:`COOPSRefused`) so nothing is recorded in the ledger.

CO-OPS data are public domain (US Government work); see
https://tidesandcurrents.noaa.gov/disclaimers.html.
"""

from __future__ import annotations

import json
import threading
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
from planetary_datasets.common.download import read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

STORE_PREFIX = "bkr/obs/coops.icechunk"
API_URL = "https://api.tidesandcurrents.noaa.gov/api/prod/datagetter"
MDAPI_URL = "https://api.tidesandcurrents.noaa.gov/mdapi/prod/webapi"
#: Identifies these requests to CO-OPS, as the API asks.
APPLICATION = "planetary_datasets"
#: Concurrent API requests. CO-OPS publishes no limit; four keeps well clear of trouble.
WORKERS = 4
#: Least seconds between requests across the workers. Unpaced "no data" answers ran at
#: ~25 a second, and the API then refused every request from the address for hours.
REQUEST_INTERVAL = 0.2
#: A refused data request waits this long (doubling) before each of its retries.
REFUSED_BACKOFF = 300.0
#: Tries of a data request the API refuses before its month fails.
REFUSED_ATTEMPTS = 4
#: The oldest station's established date: the first month with any data.
FIRST_MONTH = "1853-07-01"
#: Whole months after a month ends that it is taken (September in December): verified
#: 6-minute data is usually out by then.
SETTLE_MONTHS = 2

#: Group to (station list type, first month with data).
GROUPS: Dict[str, Tuple[str, str]] = {
    "water_level": ("waterlevels", "1995-01-01"),
    "hourly_height": ("waterlevels", FIRST_MONTH),
    "met": ("met", "1995-01-01"),
}
#: API products of the met group, and the variables each value field is stored under.
MET_PRODUCTS: Dict[str, Dict[str, str]] = {
    "air_temperature": {"v": "air_temperature"},
    "water_temperature": {"v": "water_temperature"},
    "air_pressure": {"v": "air_pressure"},
    "humidity": {"v": "relative_humidity"},
    "wind": {"s": "wind_speed", "d": "wind_direction", "g": "wind_gust"},
}
#: Bits of a met variable's flags byte, by the letter of the API's flag.
MET_FLAG_BITS = {"X": 1, "N": 2, "R": 4}
#: The flag letters of each met product's ``f`` field, in order.
MET_FLAG_LETTERS = {
    "air_temperature": "XNR",
    "water_temperature": "XNR",
    "air_pressure": "XNR",
    "humidity": "XNR",
    "wind": "XR",
}
#: Datums kept on water-level stations, as heights above STND.
DATUMS = ("MSL", "MLLW", "MHHW", "NAVD88", "IGLD", "LWD")

STATION_COLUMNS = (
    "station_id",
    "station_name",
    "latitude",
    "longitude",
    "state",
    "affiliations",
    "great_lakes",
    "tidal",
    "timezone_offset_hours",
    "established",
)
_STATION_DTYPES = {
    "station_id": object,
    "station_name": object,
    "latitude": "float64",
    "longitude": "float64",
    "state": object,
    "affiliations": object,
    "great_lakes": "uint8",
    "tidal": "uint8",
    "timezone_offset_hours": "float64",
    "established": "datetime64[ns]",
}
DATUM_COLUMNS = (*(f"datum_{d.lower()}" for d in DATUMS), "datum_epoch")

#: Stored columns on ``observation`` of each group, after ``time`` and the station.
OBS_COLUMNS: Dict[str, Dict[str, str]] = {
    "water_level": {
        "water_level": "float64",
        "sigma": "float64",
        "flag_o_or_i": "uint8",
        "flag_flat_tolerance": "uint8",
        "flag_rate_of_change": "uint8",
        "flag_limit": "uint8",
        "verified": "uint8",
    },
    "hourly_height": {
        "water_level": "float64",
        "sigma": "float64",
        "flag_inferred": "uint8",
        "flag_limit": "uint8",
    },
    "met": {
        **{v: "float64" for fields in MET_PRODUCTS.values() for v in fields.values()},
        **{f"{p}_flags": "uint8" for p in MET_PRODUCTS},
    },
}

_MET_FLAG_ATTRS = {
    "flag_masks": "1 2 4",
    "flag_meanings": "maximum_exceeded minimum_exceeded rate_of_change_exceeded",
}
DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "observation time, UTC"},
    "station_index": {"long_name": "row of this value's station on the station dimension"},
    "water_level": {"units": "m", "long_name": "water level above station datum (STND)"},
    "sigma": {
        "units": "m",
        "long_name": "standard deviation of the 1-second samples of the value",
    },
    "flag_o_or_i": {
        "long_name": "preliminary: count of samples outside 3 sigma (O); verified: 1 if "
        "the value was inferred (I)"
    },
    "flag_flat_tolerance": {"long_name": "1 if the flat tolerance limit was exceeded (F)"},
    "flag_rate_of_change": {"long_name": "1 if the rate of change limit was exceeded (R)"},
    "flag_limit": {"long_name": "1 if the max/min expected water level was exceeded (L)"},
    "flag_inferred": {"long_name": "1 if the hourly height was inferred (I)"},
    "verified": {"long_name": "1 for verified data, 0 for preliminary"},
    "air_temperature": {"units": "degC", "long_name": "air temperature"},
    "water_temperature": {"units": "degC", "long_name": "water temperature"},
    "air_pressure": {"units": "hPa", "long_name": "barometric pressure"},
    "relative_humidity": {"units": "%", "long_name": "relative humidity"},
    "wind_speed": {"units": "m s-1", "long_name": "wind speed"},
    "wind_direction": {"units": "degree", "long_name": "direction the wind blows from"},
    "wind_gust": {"units": "m s-1", "long_name": "wind gust"},
    **{
        f"{p}_flags": {"long_name": f"CO-OPS data flags of {p}", **_MET_FLAG_ATTRS}
        for p in MET_PRODUCTS
    },  # fmt: skip
    "station_id": {"long_name": "CO-OPS station id"},
    "station_name": {"long_name": "CO-OPS station name"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "state": {"long_name": "US state or territory"},
    "affiliations": {"long_name": "networks the station belongs to, e.g. NWLON, PORTS"},
    "great_lakes": {"long_name": "1 for a Great Lakes station"},
    "tidal": {"long_name": "1 for a tidal station"},
    "timezone_offset_hours": {"long_name": "station's standard-time offset from UTC"},
    "established": {"long_name": "date the station was established"},
    **{
        f"datum_{d.lower()}": {"units": "m", "long_name": f"{d} above station datum (STND)"}
        for d in DATUMS
    },  # fmt: skip
    "datum_epoch": {"long_name": "tidal datum epoch of the datums"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

STORE_ATTRS = {
    "title": "NOAA CO-OPS water levels and meteorological observations",
    "source": API_URL,
    "institution": "NOAA National Ocean Service, CO-OPS",
    "license": "Public domain (US Government work); "
    "https://tidesandcurrents.noaa.gov/disclaimers.html",
}


def month_bounds(it) -> Tuple[pd.Timestamp, pd.Timestamp]:
    """The first instant of ``it``'s month and of the next."""
    start = naive_utc(it).to_period("M").to_timestamp()
    return start, start + pd.offsets.MonthBegin(1)


def settled(month, now: pd.Timestamp | None = None) -> bool:
    """Whether :data:`SETTLE_MONTHS` whole months have passed since ``month`` ended."""
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    start, _ = month_bounds(month)
    return now >= start + pd.DateOffset(months=1 + SETTLE_MONTHS)


def data_url(station: str, product: str, start: pd.Timestamp, end: pd.Timestamp) -> str:
    """The data API request for ``product`` at ``station`` from ``start`` to before ``end``."""
    last = end - pd.Timedelta(1, "min")
    url = (
        f"{API_URL}?station={station}&product={product}&time_zone=gmt&units=metric"
        f"&format=json&application={APPLICATION}"
        f"&begin_date={start:%Y%m%d}%20{start:%H:%M}&end_date={last:%Y%m%d}%20{last:%H:%M}"
    )
    if product in ("water_level", "hourly_height"):
        url += "&datum=STND"
    return url


class COOPSRefused(RuntimeError):
    """The data API refused a request (401/403/404/410), e.g. while blocking the address."""


def parse_response(raw: bytes | None) -> List[dict]:
    """The ``data`` records of an API response; empty for "No data was found".

    Raises:
        COOPSRefused: There was no response (``read_bytes`` got a 401/403/404/410).
        RuntimeError: The API answered with an error other than no data.
    """
    if raw is None:
        raise COOPSRefused("coops: request refused")
    if not raw:
        return []
    payload = json.loads(raw)
    if "error" in payload:
        message = str(payload["error"].get("message", ""))
        if "No data was found" in message:
            return []
        raise RuntimeError(f"coops: API error: {message.strip()}")
    return payload.get("data", [])


def _floats(records: List[dict], key: str) -> np.ndarray:
    return pd.to_numeric(pd.Series([r.get(key, "") for r in records]), errors="coerce").to_numpy(
        "float64"
    )


def _flags(records: List[dict], width: int) -> np.ndarray:
    """The ``f`` field (``"0,1,0,0"``) of each record as integers, ``(n, width)``."""
    texts = pd.Series([str(r.get("f", "")) for r in records], dtype=object)
    parts = texts.str.split(",", expand=True).reindex(columns=range(width))
    values = parts.apply(lambda c: pd.to_numeric(c, errors="coerce"))
    return values.fillna(0).to_numpy("int64")


def _times(records: List[dict]) -> np.ndarray:
    return pd.to_datetime([r["t"] for r in records], format="%Y-%m-%d %H:%M").to_numpy(
        "datetime64[ns]"
    )


def water_level_rows(records: List[dict], station: str, hourly: bool) -> pd.DataFrame:
    """A water_level (or, with ``hourly``, hourly_height) response as rows with a value."""
    group = "hourly_height" if hourly else "water_level"
    if not records:
        return _empty_rows(group)
    flags = _flags(records, 2 if hourly else 4)
    out = pd.DataFrame(
        {
            "time": _times(records),
            "station_id": station,
            "water_level": _floats(records, "v"),
            "sigma": _floats(records, "s"),
        }
    )
    if hourly:
        out["flag_inferred"] = flags[:, 0]
        out["flag_limit"] = flags[:, 1]
    else:
        out["flag_o_or_i"] = flags[:, 0]
        out["flag_flat_tolerance"] = flags[:, 1]
        out["flag_rate_of_change"] = flags[:, 2]
        out["flag_limit"] = flags[:, 3]
        out["verified"] = np.array([r.get("q") == "v" for r in records], dtype="uint8")
    return out[np.isfinite(out["water_level"].to_numpy())].reset_index(drop=True)


def met_rows(records: List[dict], station: str, product: str) -> pd.DataFrame:
    """A met product's response as rows of its variables and flags byte."""
    fields = MET_PRODUCTS[product]
    if not records:
        return pd.DataFrame(columns=["time", "station_id", *fields.values(), f"{product}_flags"])
    letters = MET_FLAG_LETTERS[product]
    flags = _flags(records, len(letters))
    packed = np.zeros(len(records), dtype="int64")
    for j, letter in enumerate(letters):
        packed |= np.where(flags[:, j] != 0, MET_FLAG_BITS[letter], 0)
    out = pd.DataFrame({"time": _times(records), "station_id": station})
    for key, name in fields.items():
        out[name] = _floats(records, key)
    out[f"{product}_flags"] = packed
    values = out[list(fields.values())].to_numpy()
    return out[np.isfinite(values).any(axis=1)].reset_index(drop=True)


def _empty_rows(group: str) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "time": pd.Series(dtype="datetime64[ns]"),
            "station_id": pd.Series(dtype=object),
            **{c: pd.Series(dtype=d) for c, d in OBS_COLUMNS[group].items()},
        }
    )


def merge_met(frames: Iterable[pd.DataFrame]) -> pd.DataFrame:
    """Met products' rows (any stations) merged into one row per station and time."""
    by_product: Dict[tuple, List[pd.DataFrame]] = {}
    for frame in frames:
        if not frame.empty:
            by_product.setdefault(tuple(frame.columns), []).append(frame)
    merged = None
    for parts in by_product.values():
        frame = pd.concat(parts, ignore_index=True)
        frame = frame.drop_duplicates(["station_id", "time"], keep="first")
        merged = (
            frame if merged is None else merged.merge(frame, on=["station_id", "time"], how="outer")
        )
    if merged is None:
        return _empty_rows("met")
    for column, dtype in OBS_COLUMNS["met"].items():
        if column not in merged:
            merged[column] = np.nan if dtype == "float64" else 0
        if dtype == "uint8":
            merged[column] = merged[column].fillna(0)
    return merged


def read_stations(raw: bytes) -> pd.DataFrame:
    """The metadata API's station list (``expand=details``) as the station table."""
    stations = json.loads(raw)["stations"]
    rows = []
    for s in stations:
        details = s.get("details") or {}
        rows.append(
            {
                "station_id": str(s["id"]),
                "station_name": str(s.get("name") or ""),
                "latitude": float(s.get("lat") or np.nan),
                "longitude": float(s.get("lng") or np.nan),
                "state": str(s.get("state") or ""),
                "affiliations": str(s.get("affiliations") or ""),
                "great_lakes": int(bool(s.get("greatlakes"))),
                "tidal": int(bool(s.get("tidal"))),
                "timezone_offset_hours": float(s.get("timezonecorr") or np.nan),
                "established": pd.to_datetime(details.get("established") or None),
            }
        )
    frame = pd.DataFrame(rows, columns=list(STATION_COLUMNS))
    frame["established"] = pd.to_datetime(frame["established"]).dt.floor("D")
    return frame.drop_duplicates("station_id").reset_index(drop=True)


def read_datums(raw: bytes | None) -> Dict[str, object]:
    """A station's ``datums.json`` as :data:`DATUM_COLUMNS` (NaN / "" when absent)."""
    out: Dict[str, object] = {f"datum_{d.lower()}": np.nan for d in DATUMS}
    out["datum_epoch"] = ""
    if not raw:
        return out
    payload = json.loads(raw)
    for entry in payload.get("datums") or []:
        name = str(entry.get("name", "")).upper()
        if name in DATUMS and entry.get("value") is not None:
            out[f"datum_{name.lower()}"] = float(entry["value"])
    out["datum_epoch"] = str(payload.get("epoch") or "")
    return out


def to_dataset(
    group: str,
    rows: pd.DataFrame,
    stations: pd.DataFrame,
    stored_ids: np.ndarray,
    start: int,
) -> xr.Dataset:
    """A month's rows of ``group`` in the store's layout.

    Args:
        group: One of :data:`GROUPS`.
        rows: ``time``, ``station_id`` and the group's :data:`OBS_COLUMNS`.
        stations: Station table covering at least the stations new to the group.
        stored_ids: ``station_id`` as the group stores it, in order.
        start: The group's length on ``observation``.

    Returns:
        Variables on ``observation`` (ordered by time, then station), on ``station``
        (stations new to the group) and on ``day``.

    Raises:
        ValueError: A row's station is not in ``stations``.
    """
    rows = rows.sort_values(["time", "station_id"], kind="stable").drop_duplicates(
        ["station_id", "time"], keep="first"
    )
    known = pd.Index(np.asarray(stored_ids, dtype=object))
    present = pd.unique(rows["station_id"].to_numpy(object))
    new_ids = [s for s in sorted(present) if s not in known]
    table = stations.drop_duplicates("station_id").set_index("station_id")
    missing = [s for s in new_ids if s not in table.index]
    if missing:
        raise ValueError(f"coops: no metadata for station(s) {missing}")
    new = table.loc[new_ids].reset_index() if new_ids else table.iloc[:0].reset_index()
    index = known.append(pd.Index(new_ids, dtype=object))
    station_index = index.get_indexer(rows["station_id"].to_numpy(object))
    obs = "observation"
    times = rows["time"].to_numpy("datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    dates, first, counts = np.unique(days, return_index=True, return_counts=True)
    data = {
        "time": (obs, times),
        "station_index": (obs, station_index.astype("int32")),
        **{c: (obs, rows[c].to_numpy(d)) for c, d in OBS_COLUMNS[group].items()},
        "day_date": ("day", dates),
        "day_start": ("day", (start + first).astype("int64")),
        "day_count": ("day", counts.astype("int64")),
    }
    columns = [c for c in new.columns if c in (*STATION_COLUMNS, *DATUM_COLUMNS)]
    for column in columns:
        dtype = _STATION_DTYPES.get(column, "float64")
        if column == "datum_epoch" or dtype is object:
            values = new[column].fillna("").astype(str).to_numpy(str)
        else:
            values = new[column].to_numpy(dtype)
        data[column] = ("station", values)
    ds = xr.Dataset(data)
    for name, described in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(described)
    if start == 0:
        ds.attrs.update(STORE_ATTRS, product=group)
    return ds


def pack(tables: Dict[str, pd.DataFrame], month: str) -> xr.Dataset:
    """Each group's rows as variables ``<group>__<column>`` on ``<group>_row``."""
    data = {}
    for group, rows in tables.items():
        data[f"{group}__time"] = (f"{group}_row", rows["time"].to_numpy("datetime64[ns]"))
        data[f"{group}__station_id"] = (f"{group}_row", rows["station_id"].to_numpy(str))
        for column, dtype in OBS_COLUMNS[group].items():
            data[f"{group}__{column}"] = (f"{group}_row", rows[column].to_numpy(dtype))
    return xr.Dataset(data, attrs={"coops_month": month, "coops_groups": sorted(tables)})


def unpack(processed: xr.Dataset) -> Tuple[str, Dict[str, pd.DataFrame]]:
    """The month and each group's rows from :func:`pack`."""
    tables = {}
    for group in processed.attrs["coops_groups"]:
        columns = ["time", "station_id", *OBS_COLUMNS[group]]
        tables[group] = pd.DataFrame(
            {c: processed[f"{group}__{c}"].values for c in columns}, columns=columns
        )
        tables[group]["station_id"] = tables[group]["station_id"].astype(object)
    return processed.attrs["coops_month"], tables


def _stored(repo: icechunk.Repository, group: str) -> Tuple[np.ndarray, int]:
    """A group's ``station_id`` and length on ``observation``; empty if not created."""
    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError, KeyError):
        return np.array([], dtype=object), 0
    if "station_id" not in node:
        return np.array([], dtype=object), 0
    return np.asarray(node["station_id"][:]).astype(str).astype(object), int(node["time"].shape[0])


class COOPSProvider(BaseProvider):
    """One calendar month of every CO-OPS station into the groups of :data:`GROUPS`.

    Args:
        config: The configuration; defaults to the process-wide one.
        groups: The groups to write; defaults to all of :data:`GROUPS`.
        workers: Concurrent API requests.
    """

    name = "coops"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    request_interval = REQUEST_INTERVAL
    refused_backoff = REFUSED_BACKOFF
    refused_attempts = REFUSED_ATTEMPTS

    def __init__(self, config=None, groups: Iterable[str] | None = None, workers: int = WORKERS):
        """A provider writing ``groups`` with ``workers`` concurrent requests."""
        super().__init__(config=config)
        self.groups = list(groups) if groups is not None else list(GROUPS)
        self.workers = workers
        self._stations: Dict[str, pd.DataFrame] = {}
        self._pace_lock = threading.Lock()
        self._next_request = 0.0
        self._refused = threading.Event()

    def _get(self, url: str) -> bytes | None:
        """``url``'s body, in turn after :attr:`request_interval`; None if refused."""
        with self._pace_lock:
            now = time.monotonic()
            turn = max(now, self._next_request)
            self._next_request = turn + self.request_interval
        if turn > now:
            time.sleep(turn - now)
        return read_bytes(url, retries=5, backoff=5.0, timeout=120.0)

    def _get_data(self, url: str) -> bytes:
        """A data API answer, waiting out refusals.

        Raises:
            COOPSRefused: Refused :attr:`refused_attempts` times, or another request of
                the month already was.
        """
        for attempt in range(self.refused_attempts):
            if self._refused.is_set():
                break
            raw = self._get(url)
            if raw is not None:
                return raw
            if attempt + 1 < self.refused_attempts:
                wait = self.refused_backoff * 2**attempt
                logger.warning(f"{self.name}: {url} refused; retrying in {wait:.0f} s")
                time.sleep(wait)
        self._refused.set()
        raise COOPSRefused(f"{self.name}: data API refused {url}")

    def stations(self, kind: str) -> pd.DataFrame:
        """The current station list of ``kind`` (``waterlevels``/``met``), read once."""
        if kind not in self._stations:
            raw = self._get(f"{MDAPI_URL}/stations.json?type={kind}&expand=details")
            if raw is None:
                raise RuntimeError(f"coops: could not read the {kind} station list")
            self._stations[kind] = read_stations(raw)
        return self._stations[kind]

    def _due(self, group: str, month: pd.Timestamp) -> bool:
        return month >= pd.Timestamp(GROUPS[group][1])

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Months some due group has not got in its ledger."""
        repo = self.get_icechunk_repo()
        done = {g: multidim.ledger(repo, g) for g in self.groups}
        out = []
        for it in desired:
            month, _ = month_bounds(it)
            if any(self._due(g, month) and f"{month:%Y-%m}" not in done[g] for g in self.groups):
                out.append(it)
        return out

    def fetch(self, it: pd.Timestamp, temp_dir=None, **kwargs) -> List[str]:
        """The API requests of the month's due groups, once the month has settled.

        Each entry is ``<group>|<product>|<station>|<url>``. Stations are asked for only
        from the month their ``established`` date falls in.
        """
        start, end = month_bounds(it)
        if not settled(start):
            logger.debug(f"{self.name}: {start:%Y-%m} has not settled yet")
            return []
        repo = self.get_icechunk_repo()
        requests = []
        for group in self.groups:
            if not self._due(group, start) or f"{start:%Y-%m}" in multidim.ledger(repo, group):
                continue
            stations = self.stations(GROUPS[group][0])
            open_ = stations["established"].isna() | (stations["established"] < end)
            products = list(MET_PRODUCTS) if group == "met" else [group]
            for station in stations.loc[open_, "station_id"]:
                for product in products:
                    url = data_url(station, product, start, end)
                    requests.append(f"{group}|{product}|{station}|{url}")
        # A month whose due groups have no stations yet still has to be recorded.
        return requests or [f"{g}|||" for g in self.groups if self._due(g, start)]

    def _one(self, request: str) -> Tuple[str, str, pd.DataFrame]:
        group, product, station, url = request.split("|", 3)
        if not url:
            return group, product, _empty_rows(group)
        records = parse_response(self._get_data(url))
        if group == "met":
            return group, product, met_rows(records, station, product)
        return group, product, water_level_rows(records, station, group == "hourly_height")

    def process(self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs):
        """Every request's rows, merged per group, with the station tables."""
        start, _ = month_bounds(it)
        started = time.monotonic()
        self._refused.clear()
        with ThreadPoolExecutor(self.workers) as pool:
            results = list(pool.map(self._one, input_files))
        groups = sorted({r.split("|", 1)[0] for r in input_files})
        tables = {}
        for group in groups:
            frames = [rows for g, _, rows in results if g == group]
            if group == "met":
                rows = merge_met(frames)
            else:
                rows = pd.concat([f for f in frames if not f.empty] or [_empty_rows(group)])
            tables[group] = rows.reset_index(drop=True)
            logger.info(f"{self.name}: {len(rows)} {group} row(s) in {start:%Y-%m}")
        logger.info(
            f"{self.name}: {len(input_files)} request(s) for {start:%Y-%m} in "
            f"{time.monotonic() - started:.0f} s"
        )
        return pack(tables, f"{start:%Y-%m}")

    def _datums(self, station_ids: List[str]) -> pd.DataFrame:
        """:func:`read_datums` of each station."""
        urls = [f"{MDAPI_URL}/stations/{s}/datums.json?units=metric" for s in station_ids]
        with ThreadPoolExecutor(self.workers) as pool:
            raws = list(pool.map(self._get, urls))
        return pd.DataFrame(
            [{"station_id": s, **read_datums(r)} for s, r in zip(station_ids, raws)],
            columns=["station_id", *DATUM_COLUMNS],
        )

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append each group's month, its new stations and its index rows, with the ledger.

        Returns:
            True if any group was written.
        """
        month, tables = unpack(processed)
        wrote = False
        for group, rows in tables.items():
            if month in multidim.ledger(repo, group):
                continue
            if rows.empty:
                # Recorded only once the group exists: a ledger on a group with no
                # arrays would be replaced by its first append.
                if multidim.ledger(repo, group):
                    multidim.mark_written(repo, month, label=f"coops/{group}", group=group)
                continue
            stored_ids, start = _stored(repo, group)
            stations = self.stations(GROUPS[group][0])
            new_ids = sorted(set(rows["station_id"]) - set(stored_ids.tolist()))
            new = stations[stations["station_id"].isin(new_ids)]
            if group != "met" and new_ids:
                new = new.merge(self._datums(new_ids), on="station_id", how="left")
            ds = to_dataset(group, rows, new, stored_ids, start)
            wrote |= multidim.append_partition(repo, ds, month, label=f"coops/{group}", group=group)
        return wrote


def open_coops(
    start,
    end,
    group: str = "water_level",
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """A group's values between two times, with their stations' attributes, as one table.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        group: One of :data:`GROUPS`.
        bbox: Keep only stations inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with the group's variables and each value's
        ``station_id``, ``station_name``, ``latitude`` and ``longitude`` (and, for the
        water-level groups, ``datum_msl``), ordered by time, then station.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    node = zarr.open_group(session.store, path=group, mode="r")
    store = xr.open_zarr(session.store, group=group, consolidated=False)
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
    first = np.asarray(node["day_start"][:])[wanted]
    count = np.asarray(node["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    names = [n for n, v in store.data_vars.items() if v.dims == ("observation",)]
    obs = store[names]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    columns = ["station_id", "station_name", "latitude", "longitude"]
    if "datum_msl" in store:
        columns.append("datum_msl")
    stations = store[columns].load()
    index = obs["station_index"].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = stations["latitude"].values[index], stations["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = stations.isel(station=obs["station_index"].values.astype("int64")).rename(
        station="observation"
    )
    return xr.merge([obs.drop_vars("station_index"), attrs], combine_attrs="override")


__all__ = [
    "COOPSProvider",
    "FIRST_MONTH",
    "GROUPS",
    "SETTLE_MONTHS",
    "STORE_PREFIX",
    "data_url",
    "merge_met",
    "met_rows",
    "open_coops",
    "parse_response",
    "read_datums",
    "read_stations",
    "settled",
    "to_dataset",
    "water_level_rows",
]
