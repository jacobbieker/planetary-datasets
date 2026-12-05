"""KNMI 10-minute in-situ meteorological observations, from the KNMI Data Platform.

KNMI (the Royal Netherlands Meteorological Institute) publishes every 10 minutes one
NetCDF file of its automatic weather stations' observations, dataset
``10-minute-in-situ-meteorological-observations`` version 1.0 on the open-data API
(``https://api.dataplatform.knmi.nl/open-data/v1``). The files,
``KMDS__OPER_P___10M_OBS_L2_YYYYMMDDHHMM.nc`` (about 160 KB, 144 a day, from 2012-01-01),
hold one time and 60-70 stations: land, North Sea platforms, wind poles, airports and,
lately, the Caribbean (BES) islands. Their ~90 variables cover temperature (air, 10 cm,
soil, wet bulb, dew point), humidity, pressure (station, sea level, QNH), wind (mean,
gust, direction, and 1-6 hour extremes), global radiation (mean, minimum, maximum and
1/24-hour sums), sunshine, precipitation (gauge and present-weather sensor, 1-24 hour
sums), visibility, cloud (amounts and bases per layer, ceilometer) and weather codes. The
file's time is the end of the 10-minute interval. Licence: CC BY 4.0 (attribution: KNMI).

Every value is copied as published, float64; the files carry no quality flags. A
variable's units, long name and standard name are kept, and its KNMI name is its stored
name with ``-`` replaced by ``_`` (``ww-10`` is stored as ``ww_10``).

Access. The API needs a key in the ``Authorization`` header (``KNMI_API_KEY``). A file
costs two requests: a listing (one per day, 144 files) and ``/files/{name}/url`` for a
temporary S3 URL, whose download is not counted. A registered key allows 1000 requests an
hour, so a day costs 145 of them and one key copies about 6.9 days an hour. Every
response carries ``X-Ratelimit-Limit``, ``-Remaining`` and ``-Reset`` (Unix seconds);
:class:`KNMIClient` sleeps until the reset once the allowance is spent, and after a 429.
At most :data:`MAX_CONCURRENT` requests are in flight at once.

KNMI issues a file a few minutes after its time and replaces it about ten minutes later
with more stations, so a day is copied :data:`SETTLE` after it ends.

Layout. Like :mod:`~planetary_datasets.providers.observations.smhi`, the store
``bkr/obs/knmi_10min.icechunk`` is flat, with three growing dimensions:

* ``observation``: one row per station and file with any value: ``time`` (UTC, end of the
  interval), ``station_index`` and every variable (NaN where the station has none).
  Within a day the rows are ordered by time, then station.
* ``station``: one row per distinct station description: ``station_id`` (WMO number, as
  text), ``wsi`` (WIGOS id), ``station_name``, ``latitude``, ``longitude`` and
  ``height``. A station renamed or moved gets another row.
* ``day``: ``day_date``, ``day_start`` and ``day_count``, so :func:`open_knmi_10min`
  reads only the days asked for.

Partitions are UTC days, recorded in the store's ledger.
"""

from __future__ import annotations

import pathlib
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, Dict, List, Mapping, Tuple

import icechunk
import numpy as np
import pandas as pd
import requests
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

API = "https://api.dataplatform.knmi.nl/open-data/v1"
DATASET = "10-minute-in-situ-meteorological-observations"
VERSION = "1.0"
FILES = f"{API}/datasets/{DATASET}/versions/{VERSION}/files"
FILE_PREFIX = "KMDS__OPER_P___10M_OBS_L2_"
STORE_PREFIX = "bkr/obs/knmi_10min.icechunk"
FIRST_DAY = "2012-01-01"
#: How long after a day ends it is copied: files are replaced ~10 minutes after issue.
SETTLE = pd.Timedelta(2, "h")
#: Requests in flight at once, and files downloaded at once.
MAX_CONCURRENT = 4
#: Files asked for per listing page (a day has 144).
PAGE_SIZE = 500
LICENSE = "CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/); attribution: KNMI"
STATION_COLUMNS = ("station_id", "wsi", "station_name", "latitude", "longitude", "height")
STRING_COLUMNS = ("station_id", "wsi", "station_name")
#: Copied from each file's variable, where present.
VARIABLE_ATTRS = ("units", "long_name", "standard_name")
DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "end of the 10-minute measurement interval, UTC"},
    "station_index": {"long_name": "row of this observation's station on the station dimension"},
    "station_id": {"long_name": "WMO station number"},
    "wsi": {"long_name": "WIGOS station identifier"},
    "station_name": {"long_name": "KNMI station name"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "height": {"units": "m", "long_name": "station elevation above mean sea level"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}
STORE_ATTRS = {
    "title": "KNMI 10-minute in-situ meteorological observations",
    "source": f"{FILES} (KNMI Data Platform open-data API)",
    "license": LICENSE,
    "institution": "Royal Netherlands Meteorological Institute (KNMI)",
    "references": f"https://dataplatform.knmi.nl/dataset/{DATASET}-{VERSION}",
}

_FILE_RE = re.compile(rf"^{FILE_PREFIX}(\d{{12}})\.nc$")


class KNMIError(RuntimeError):
    """The KNMI Data Platform refused or failed a request."""


def file_time(filename: str) -> pd.Timestamp:
    """The time in a file's name (the end of its interval, UTC).

    Raises:
        ValueError: Not a 10-minute observation file name.
    """
    match = _FILE_RE.match(filename)
    if not match:
        raise ValueError(f"knmi: not a 10-minute observation file: {filename!r}")
    return pd.to_datetime(match.group(1), format="%Y%m%d%H%M")


def file_name(when: pd.Timestamp) -> str:
    """The file name of the interval ending at ``when``."""
    return f"{FILE_PREFIX}{naive_utc(when):%Y%m%d%H%M}.nc"


def settled(day: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether ``day``'s files are final: :data:`SETTLE` has passed since it ended."""
    now = naive_utc(now if now is not None else pd.Timestamp.now(tz="UTC"))
    return now >= naive_utc(day).normalize() + pd.Timedelta(1, "D") + SETTLE


def store_name(name: str) -> str:
    """A KNMI variable's name in the store."""
    return name.replace("-", "_")


class KNMIClient:
    """Requests to the open-data API within the key's hourly allowance.

    Thread-safe: one client is shared by every download thread. Before each request the
    client checks the allowance the last response reported, sleeping until its reset once
    none is left; a 429 is retried after the reset (or ``Retry-After``).

    Args:
        api_key: The key, sent as the ``Authorization`` header. Never logged.
        session: A ``requests.Session``-like object; a new session by default.
        retries: Attempts for a transport error or a 5xx.
        max_rate_waits: Times a request may wait for the allowance to reset.
        sleep: Called to wait, in seconds (tests replace it).
        clock: The current Unix time (tests replace it).
    """

    def __init__(
        self,
        api_key: str,
        session=None,
        retries: int = 5,
        max_rate_waits: int = 3,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
    ):
        """A client for one key; see the class docstring for the arguments."""
        self._headers = {"Authorization": api_key}
        self.session = session if session is not None else requests.Session()
        self.retries = retries
        self.max_rate_waits = max_rate_waits
        self.sleep = sleep
        self.clock = clock
        self.limit: int | None = None
        self.remaining: int | None = None
        self.reset: float | None = None
        self.requests_sent = 0
        self._lock = threading.Lock()
        self._slots = threading.BoundedSemaphore(MAX_CONCURRENT)

    def _reset_time(self, value: str) -> float:
        """``X-Ratelimit-Reset`` as Unix time; small values are seconds from now."""
        reset = float(value)
        return reset if reset > 1e9 else self.clock() + reset

    def _note_limits(self, headers: Mapping[str, str]) -> None:
        try:
            with self._lock:
                if "X-Ratelimit-Limit" in headers:
                    self.limit = int(headers["X-Ratelimit-Limit"])
                if "X-Ratelimit-Remaining" in headers:
                    self.remaining = int(headers["X-Ratelimit-Remaining"])
                if "X-Ratelimit-Reset" in headers:
                    self.reset = self._reset_time(headers["X-Ratelimit-Reset"])
        except ValueError:
            logger.debug("knmi: unreadable rate-limit headers")

    def _take_allowance(self) -> None:
        """Wait, if the allowance is spent, until it resets; then count this request."""
        with self._lock:
            if self.remaining is not None and self.remaining <= 0:
                wait = (self.reset or self.clock() + 60) - self.clock()
                if wait > 0:
                    logger.info(
                        f"knmi: hourly allowance ({self.limit}) spent; waiting {wait / 60:.1f} min"
                    )
                    # Holding the lock keeps every other thread waiting too.
                    self.sleep(wait + 1)
                self.remaining = None
            if self.remaining is not None:
                self.remaining -= 1

    def _rate_limited(self, response) -> None:
        """Note a 429: no allowance until the reset (or ``Retry-After``)."""
        with self._lock:
            self.remaining = 0
            retry_after = response.headers.get("Retry-After")
            if retry_after and retry_after.isdigit():
                self.reset = self.clock() + int(retry_after)
            elif self.reset is None or self.reset <= self.clock():
                self.reset = self.clock() + 60

    def get(self, url: str, params: Mapping[str, object] | None = None) -> dict:
        """GET ``url`` and return its JSON.

        Raises:
            KNMIError: The key was refused, the file does not exist, the allowance did
                not come back, or every attempt failed.
        """
        failures = rate_waits = 0
        while True:
            self._take_allowance()
            try:
                with self._slots:
                    response = self.session.get(
                        url, headers=self._headers, params=params, timeout=60
                    )
            except requests.RequestException as exc:
                failures += 1
                if failures >= self.retries:
                    raise KNMIError(f"knmi: {url} failed: {exc}") from exc
                self.sleep(2**failures)
                continue
            self.requests_sent += 1
            self._note_limits(response.headers)
            status = response.status_code
            if status == 429:
                rate_waits += 1
                if rate_waits > self.max_rate_waits:
                    raise KNMIError("knmi: still rate-limited after waiting for the reset")
                self._rate_limited(response)
                continue
            if status in (401, 403):
                raise KNMIError(f"knmi: the API key was refused ({status})")
            if status == 404:
                raise KNMIError(f"knmi: not found: {url}")
            if status >= 500:
                failures += 1
                if failures >= self.retries:
                    raise KNMIError(f"knmi: {url} answered {status}")
                self.sleep(2**failures)
                continue
            if status >= 400:
                raise KNMIError(f"knmi: {url} answered {status}: {response.text[:200]}")
            return response.json()

    def list_files(self, begin: str, end: str) -> List[dict]:
        """Every file from ``begin`` to ``end`` (names, both inclusive), by name."""
        files: List[dict] = []
        params: Dict[str, object] = {
            "begin": begin,
            "end": end,
            "maxKeys": PAGE_SIZE,
            "orderBy": "filename",
            "sorting": "asc",
        }
        while True:
            page = self.get(FILES, params)
            files.extend(page.get("files", []))
            token = page.get("nextPageToken")
            if not page.get("isTruncated") or not token:
                return files
            params = {**params, "nextPageToken": token}

    def download_url(self, filename: str) -> str:
        """A temporary URL for one file."""
        return self.get(f"{FILES}/{filename}/url")["temporaryDownloadUrl"]


def read_file(path: str | pathlib.Path) -> Tuple[pd.DataFrame, Dict[str, dict]]:
    """One 10-minute file as rows.

    Returns:
        A frame with ``time``, :data:`STATION_COLUMNS` and every (station, time) variable
        under its store name (float64), one row per station with any value; and per
        variable its :data:`VARIABLE_ATTRS` plus ``knmi_name``.
    """
    with xr.open_dataset(path) as ds:
        names = [v for v in ds.data_vars if ds[v].dims == ("station", "time")]
        times = ds["time"].values.astype("datetime64[ns]")
        frames = []
        for t, when in enumerate(times):
            frame = pd.DataFrame(
                {
                    "time": np.full(ds.sizes["station"], when),
                    "station_id": ds["station"].values.astype(str),
                    "wsi": ds["wsi"].values.astype(str),
                    "station_name": ds["stationname"].values.astype(str),
                    "latitude": ds["lat"].values.astype("float64"),
                    "longitude": ds["lon"].values.astype("float64"),
                    "height": ds["height"].values.astype("float64"),
                    **{store_name(n): ds[n].isel(time=t).values.astype("float64") for n in names},
                }
            )
            frames.append(frame)
        attrs = {
            store_name(n): {
                **{k: str(ds[n].attrs[k]) for k in VARIABLE_ATTRS if k in ds[n].attrs},
                "knmi_name": n,
            }
            for n in names
        }
    frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    values = [store_name(n) for n in names]
    if values and not frame.empty:
        frame = frame[frame[values].notna().any(axis=1)]
    return frame.drop_duplicates(["time", "station_id"]).reset_index(drop=True), attrs


def day_table(paths: List[str]) -> Tuple[pd.DataFrame, Dict[str, dict]]:
    """Every file's rows, ordered by time then station, with the union of variables."""
    frames, attrs = [], {}
    for path in paths:
        frame, found = read_file(path)
        frames.append(frame)
        for name, values in found.items():
            attrs.setdefault(name, values)
    frames = [f for f in frames if not f.empty]
    if not frames:
        return pd.DataFrame(), attrs
    table = pd.concat(frames, ignore_index=True)
    table = table.drop_duplicates(["time", "station_id"], keep="last")
    return table.sort_values(["time", "station_id"], kind="stable").reset_index(drop=True), attrs


def _station_key(frame: pd.DataFrame) -> pd.MultiIndex:
    key = frame[list(STATION_COLUMNS)].astype(
        {**{c: str for c in STRING_COLUMNS}, "latitude": "float64", "longitude": "float64"}
    )
    key["height"] = key["height"].astype("float64")
    # NaN never equals NaN in an index lookup; a missing coordinate is keyed as such.
    for column in ("latitude", "longitude", "height"):
        key[column] = key[column].fillna(-9999.0)
    return pd.MultiIndex.from_frame(key)


def to_dataset(
    table: xr.Dataset, stored: pd.DataFrame, start: int, first: bool
) -> Tuple[xr.Dataset, List[str]]:
    """A day's rows in the store's layout.

    Args:
        table: From :meth:`KNMI10MinProvider.process`, on ``row``.
        stored: The store's station rows, in order (:data:`STATION_COLUMNS`).
        start: The store's length on ``observation``.
        first: Whether this is the store's first write.

    Returns:
        The dataset and the names of its measured variables.
    """
    frame = pd.DataFrame(
        {name: table[name].values for name in table.data_vars if table[name].dims == ("row",)}
    )
    values = [n for n in frame.columns if n not in STATION_COLUMNS and n != "time"]
    seen = frame[list(STATION_COLUMNS)].drop_duplicates().reset_index(drop=True)
    seen_key = _station_key(seen)
    known = _station_key(stored)
    new = np.flatnonzero(~seen_key.isin(known))
    index = known.append(seen_key[new])
    station_index = index.get_indexer(_station_key(frame))
    if (station_index < 0).any():
        raise ValueError("knmi: a row's station is missing from the station table")
    obs = "observation"
    times = frame["time"].to_numpy("datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    new_rows = seen.iloc[new]
    data = {
        "time": (obs, times),
        "station_index": (obs, station_index.astype("int32")),
        **{c: ("station", new_rows[c].to_numpy(str)) for c in STRING_COLUMNS},
        **{
            c: ("station", new_rows[c].to_numpy("float64"))
            for c in ("latitude", "longitude", "height")
        },
        "day_date": ("day", day_dates),
        "day_start": ("day", (start + day_first).astype("int64")),
        "day_count": ("day", day_counts.astype("int64")),
        **{name: (obs, frame[name].to_numpy("float64")) for name in values},
    }
    ds = xr.Dataset(data)
    for name in values:
        ds[name].attrs.update(table[name].attrs)
    for name, attrs in DESCRIPTIONS.items():
        ds[name].attrs.update(attrs)
    if first:
        ds.attrs.update(STORE_ATTRS)
    return ds, values


def _stored(repo: icechunk.Repository) -> Tuple[pd.DataFrame, int, bool]:
    """The store's station rows, its length on ``observation``, and whether it exists."""
    empty = pd.DataFrame({c: [] for c in STATION_COLUMNS})
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return empty, 0, False
    if "station_id" not in group:
        return empty, 0, False
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    stations = pd.DataFrame({c: store[c].values for c in STATION_COLUMNS})
    return stations, int(group["time"].shape[0]), True


class KNMI10MinProvider(BaseProvider):
    """One UTC day of KNMI's 10-minute observations into ``bkr/obs/knmi_10min``."""

    name = "knmi_10min"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names given here.
    names_in_writer = True

    def __init__(self, config=None, client: KNMIClient | None = None):
        """A provider using ``client``, or one made from ``KNMI_API_KEY`` when first needed."""
        super().__init__(config=config)
        self._client = client

    @property
    def client(self) -> KNMIClient:
        """The API client.

        Raises:
            MissingCredential: ``KNMI_API_KEY`` is not set.
        """
        if self._client is None:
            (key,) = self.config.credentials.require("knmi_api_key")
            self._client = KNMIClient(key)
        return self._client

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Days not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m-%d}" not in done]

    def _download(self, entry: dict, folder: pathlib.Path) -> str:
        dest = folder / entry["filename"]
        size = entry.get("size")
        if dest.is_file() and (size is None or dest.stat().st_size == size):
            return str(dest)
        url = self.client.download_url(entry["filename"])
        if download_one(url, dest, retries=3, backoff=2.0, overwrite=True) is None:
            raise KNMIError(f"knmi: could not download {entry['filename']}")
        return str(dest)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The day's files, downloaded, once the day has settled.

        Returns:
            Local paths, by time; [] before the day settles or if KNMI has no files for it.

        Raises:
            KNMIError: A file could not be downloaded (nothing is written for the day).
        """
        day = naive_utc(it).normalize()
        if not settled(day):
            logger.debug(f"{self.name}: {day:%Y-%m-%d} has not settled yet")
            return []
        entries = [
            e
            for e in self.client.list_files(
                file_name(day), file_name(day + pd.Timedelta(1430, "min"))
            )
            if _FILE_RE.match(e["filename"]) and file_time(e["filename"]).normalize() == day
        ]
        if not entries:
            logger.warning(f"{self.name}: KNMI lists no files for {day:%Y-%m-%d}")
            return []
        folder = pathlib.Path(temp_dir or self.config.data_dir / self.name) / f"{day:%Y%m%d}"
        folder.mkdir(parents=True, exist_ok=True)
        with ThreadPoolExecutor(MAX_CONCURRENT) as pool:
            paths = list(pool.map(lambda e: self._download(e, folder), entries))
        logger.info(
            f"{self.name}: {len(paths)} file(s) for {day:%Y-%m-%d}; "
            f"{self.client.remaining} of {self.client.limit} requests left this hour"
        )
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The day's rows of every file, on ``row``, each variable with its attributes."""
        day = naive_utc(it).normalize()
        table, attrs = day_table(sorted(input_files))
        ds = xr.Dataset({c: ("row", table[c].to_numpy()) for c in table.columns})
        for name, values in attrs.items():
            if name in ds:
                ds[name].attrs.update(values)
        ds.attrs["knmi_day"] = f"{day:%Y-%m-%d}"
        logger.info(f"{self.name}: {len(table)} row(s) from {len(input_files)} file(s), {day:%F}")
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the day's rows, new stations and the day, with the ledger."""
        day = processed.attrs["knmi_day"]
        if processed.sizes.get("row", 0) == 0:
            logger.warning(f"{self.name}: {day} has no rows; not recorded")
            return False
        stations, start, exists = _stored(repo)
        ds, values = to_dataset(processed, stations, start, not exists)
        # Kept float64, as published, so a later day's value never forces a rewrite.
        return multidim.append_partition(repo, ds, day, label=self.name, keep_dtypes=values)


def open_knmi_10min(
    start,
    end,
    bbox: Tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """10-minute rows between two times, with their stations' attributes, as one table.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only stations inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, every variable, and the station's
        :data:`STATION_COLUMNS`, ordered by time.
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
    names = [n for n in store.data_vars if store[n].dims == ("observation",)]
    obs = store[names]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    stations = store[list(STATION_COLUMNS)].load()
    index = obs["station_index"].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = stations["latitude"].values[index], stations["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = stations.isel(station=obs["station_index"].values.astype("int64")).rename(
        station="observation"
    )
    out = xr.merge([obs.drop_vars("station_index"), attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "FIRST_DAY",
    "KNMI10MinProvider",
    "KNMIClient",
    "KNMIError",
    "SETTLE",
    "STORE_PREFIX",
    "day_table",
    "file_name",
    "file_time",
    "open_knmi_10min",
    "read_file",
    "settled",
    "to_dataset",
]
