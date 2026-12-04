"""NOAA U.S. Climate Reference Network (USCRN/USRCRN) five-minute observations.

NCEI publishes the network's subhourly product as one fixed-width text file per station
and year, appended about hourly through the current year::

    https://www.ncei.noaa.gov/pub/data/uscrn/products/subhourly01/{year}/
        CRNS0101-05-{year}-{state}_{location}_{vector}.txt

Each row is one five-minute period, stamped with the UTC (and local standard) time at
its *end*: air temperature, precipitation, global solar radiation, infrared surface
temperature, relative humidity, 5 cm soil moisture and temperature, a wetness sensor and
1.5 m wind speed, with QC flags (0 good, 1 field-length overflow, 3 erroneous) on solar
radiation, surface temperature, humidity, wetness and wind. The format is described in
the directory's ``README.txt``. About 160 stations report now; the regional USRCRN
stations reported until 2014-06 (temperature and precipitation only). Station metadata
come from ``products/stations.tsv``.

Reading a day. Every row is exactly :data:`LINE_BYTES` bytes and a station's rows are
contiguous five-minute steps, so a day is one HTTP range request per station rather than
the 14 MB year file: the row offset of the day follows from the file's first time. The
rows that come back are checked to be the day's 288 periods; when they are not (a gap or
a repeat in the file), the whole year file is read instead, and kept under the data
directory for the rest of that year's days.

Days. Partition ``D`` holds the five-minute periods *within* UTC day ``D``: the rows
stamped after ``D`` 00:00 up to and including ``D+1`` 00:00, which is how the files split
the days (``0000`` is "the last 5-minute period of the previous day") and is exactly
rows ``288 (doy - 1)`` to ``288 doy - 1`` of a year file.

Layout, like :mod:`~planetary_datasets.providers.observations.openaq`: one flat store,
``bkr/obs/uscrn.icechunk``, with three growing dimensions written in one commit a day:

* ``observation``: one row per station and period: ``time`` (period end, UTC),
  ``station_index`` (row on ``station``), ``latitude``/``longitude`` as the row gives
  them, the measured values (float32, NaN where missing) and their flags (uint8), and
  ``surface_temperature_type`` (0 raw, 1 corrected, 2 unknown). Within a day, rows are
  ordered by station, then time.
* ``station``: one row per WBAN number, written when the station is first seen: the file
  name, the ``stations.tsv`` fields (state, location, vector, name, network, status,
  operation, commissioning and closing dates, elevation in feet as published) and the
  offset of the station's local standard time from UTC.
* ``day``: ``day_date``, ``day_start`` and ``day_count``; :func:`open_uscrn` reads only
  the days asked for.

Values are kept in the published units (degrees C, mm, W m-2, %, m3 m-3, ohms, m s-1).
The datalogger version (``CRX_VN``) is not kept.

Bookkeeping. Days written are listed in the store's ledger. A day is attempted once it
:func:`settled` (:data:`SETTLE_HOURS` after it ended), and is not revisited afterwards: NCEI
reprocesses past years now and then (the 2025 files were rewritten in 2026-11), and those
later revisions are not picked up.

Licence: NOAA/NCEI, public domain (U.S. Government work). No credentials.
"""

from __future__ import annotations

import io
import pathlib
import re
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

PRODUCT_URL = "https://www.ncei.noaa.gov/pub/data/uscrn/products/"
SUBHOURLY_URL = PRODUCT_URL + "subhourly01/"
STATIONS_URL = PRODUCT_URL + "stations.tsv"
STORE_PREFIX = "bkr/obs/uscrn.icechunk"
#: The first year directory of the subhourly product.
FIRST_DAY = "2006-01-01"
#: Hours after a day ends before it is written: files are appended hourly, and a station
#: whose transmissions were delayed catches up within that.
SETTLE_HOURS = 24
#: Bytes in one row of a subhourly file, newline included.
LINE_BYTES = 135
STEP = pd.Timedelta(minutes=5)
ROWS_PER_DAY = 288
#: Concurrent requests to www.ncei.noaa.gov.
WORKERS = 4
#: Seconds a year's file listing (or the station table) is reused before it is taken again.
LISTING_TTL = 6 * 3600
#: :meth:`USCRNProvider.fetch`'s input for a settled day without any station file.
EMPTY_SOURCE = "empty:"
#: Name of the station table among the fetched inputs.
STATIONS_FILE = "stations.tsv"

#: Columns of a subhourly row (README section 4).
COLUMNS = (
    "wbanno", "utc_date", "utc_time", "lst_date", "lst_time", "crx_vn", "longitude",
    "latitude", "air_temperature", "precipitation", "solar_radiation", "sr_flag",
    "surface_temperature", "st_type", "st_flag", "relative_humidity", "rh_flag",
    "soil_moisture_5", "soil_temperature_5", "wetness", "wet_flag", "wind_1_5", "wind_flag",
)  # fmt: skip
VALUES = (
    "air_temperature",
    "precipitation",
    "solar_radiation",
    "surface_temperature",
    "relative_humidity",
    "soil_moisture_5",
    "soil_temperature_5",
    "wetness",
    "wind_1_5",
)
FLAGS = ("sr_flag", "st_flag", "rh_flag", "wet_flag", "wind_flag")
#: Missing-value codes: "the lowest possible integer for a given column format".
MISSING = (-9999.0, -99999.0, -99.0)
ST_TYPES = {"R": 0, "C": 1, "U": 2}
NO_ST_TYPE = 255

OBS_COLUMNS = ("time", "station_index", "latitude", "longitude", *VALUES, *FLAGS,
               "surface_temperature_type")  # fmt: skip
#: Station table fields, from ``stations.tsv`` unless noted.
STATION_COLUMNS = (
    "wban", "file_name", "state", "location", "vector", "name", "network", "status",
    "operation", "commissioning", "closing", "elevation_ft", "lst_offset_hours",
)  # fmt: skip
_STATION_DTYPES = {"wban": "int32", "elevation_ft": "float64", "lst_offset_hours": "float32"}

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "end of the five-minute period, UTC"},
    "station_index": {"long_name": "row of this observation's station on the station dimension"},
    "latitude": {"units": "degrees_north", "long_name": "station latitude, WGS-84, as reported"},
    "longitude": {"units": "degrees_east", "long_name": "station longitude, WGS-84, as reported"},
    "air_temperature": {"units": "degC", "long_name": "average air temperature"},
    "precipitation": {"units": "mm", "long_name": "total precipitation"},
    "solar_radiation": {"units": "W m-2", "long_name": "average global solar radiation"},
    "surface_temperature": {"units": "degC", "long_name": "average infrared surface temperature"},
    "relative_humidity": {"units": "%", "long_name": "average relative humidity"},
    "soil_moisture_5": {
        "units": "m3 m-3",
        "long_name": "average volumetric soil moisture at 5 cm",
    },
    "soil_temperature_5": {"units": "degC", "long_name": "average soil temperature at 5 cm"},
    "wetness": {
        "units": "ohm",
        "long_name": "wetness sensor resistance; below 1000 means moisture present",
    },
    "wind_1_5": {"units": "m s-1", "long_name": "average wind speed at 1.5 m"},
    **{
        flag: {
            "long_name": f"QC flag of {value}",
            "flag_values": "0 1 3",
            "flag_meanings": "good field_length_overflow erroneous",
        }
        for flag, value in zip(
            FLAGS,
            ("solar_radiation", "surface_temperature", "relative_humidity", "wetness", "wind_1_5"),
        )  # fmt: skip
    },
    "surface_temperature_type": {
        "long_name": "infrared surface temperature type",
        "flag_values": "0 1 2 255",
        "flag_meanings": "raw corrected unknown absent",
    },
    "wban": {"long_name": "station WBAN number"},
    "file_name": {"long_name": "station part of the subhourly file name"},
    "state": {"long_name": "state"},
    "location": {"long_name": "nearest town"},
    "vector": {"long_name": "distance and direction from the town"},
    "name": {"long_name": "site name"},
    "network": {"long_name": "network: USCRN, USRCRN or Alabama-USRCRN"},
    "status": {"long_name": "station status in stations.tsv when first seen"},
    "operation": {"long_name": "operation status in stations.tsv when first seen"},
    "commissioning": {"long_name": "commissioning date, as published"},
    "closing": {"long_name": "closing date, as published"},
    "elevation_ft": {"units": "ft", "long_name": "station elevation, as published"},
    "lst_offset_hours": {
        "units": "hours",
        "long_name": "offset of the station's local standard time from UTC",
    },
    "day_date": {"long_name": "UTC day whose five-minute periods these rows are"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

STORE_ATTRS = {
    "title": "U.S. Climate Reference Network subhourly (5-minute) observations",
    "institution": "NOAA National Centers for Environmental Information",
    "source": SUBHOURLY_URL,
    "references": "https://www.ncei.noaa.gov/access/crn/",
    "license": "Public domain (U.S. Government work, NOAA/NCEI)",
    "time_convention": "end of the five-minute period, UTC",
}


def settled(day: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether ``day`` ended at least :data:`SETTLE_HOURS` ago.

    Args:
        day: The UTC day.
        now: The current time; defaults to now.

    Returns:
        True once the day can be written.
    """
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    end = naive_utc(day).normalize() + pd.Timedelta(days=1)
    return now - end >= pd.Timedelta(hours=SETTLE_HOURS)


def file_url(year: int, file_name: str) -> str:
    """URL of one station-year file, given the station part of its name."""
    return f"{SUBHOURLY_URL}{year}/CRNS0101-05-{year}-{file_name}.txt"


def list_year(html: str, year: int) -> List[str]:
    """Station names (the ``{state}_{location}_{vector}`` part) in a year's listing."""
    found = re.findall(rf"CRNS0101-05-{year}-([^\"<>/\s]+)\.txt", html)
    return sorted(set(found))


def parse_rows(text: str) -> pd.DataFrame:
    """Rows of a subhourly file as typed columns.

    Args:
        text: Whole lines of a subhourly file.

    Returns:
        ``wban``, ``time`` (period end, naive UTC), ``lst_offset_hours``, ``latitude``,
        ``longitude``, the :data:`VALUES` (float32, NaN where missing), the :data:`FLAGS`
        (uint8) and ``surface_temperature_type`` (uint8), in file order. Lines that
        cannot be read are dropped.
    """
    columns = {c: str for c in ("wbanno", "utc_date", "utc_time", "lst_date", "lst_time",
                                "crx_vn", "st_type")}  # fmt: skip
    frame = pd.read_csv(
        io.StringIO(text),
        sep=r"\s+",
        header=None,
        names=list(COLUMNS),
        dtype=columns,
        on_bad_lines="skip",
        engine="c",
    )
    utc = pd.to_datetime(
        frame["utc_date"] + frame["utc_time"].str.zfill(4), format="%Y%m%d%H%M", errors="coerce"
    )
    lst = pd.to_datetime(
        frame["lst_date"] + frame["lst_time"].str.zfill(4), format="%Y%m%d%H%M", errors="coerce"
    )
    wban = pd.to_numeric(frame["wbanno"], errors="coerce")
    good = utc.notna() & wban.notna()
    if not good.all():
        logger.warning(f"uscrn: dropped {int((~good).sum())} unreadable row(s)")
    frame, utc, lst, wban = frame[good], utc[good], lst[good], wban[good]
    out = pd.DataFrame(
        {
            "wban": wban.astype("int32").to_numpy(),
            "time": utc.to_numpy("datetime64[ns]"),
            "lst_offset_hours": ((lst - utc) / pd.Timedelta(hours=1)).to_numpy("float32"),
            "latitude": pd.to_numeric(frame["latitude"], errors="coerce").to_numpy("float32"),
            "longitude": pd.to_numeric(frame["longitude"], errors="coerce").to_numpy("float32"),
        }
    )
    for name in VALUES:
        values = pd.to_numeric(frame[name], errors="coerce").to_numpy("float64")
        values[np.isin(values, MISSING)] = np.nan
        out[name] = values.astype("float32")
    for name in FLAGS:
        out[name] = pd.to_numeric(frame[name], errors="coerce").fillna(255).to_numpy("uint8")
    out["surface_temperature_type"] = (
        frame["st_type"].map(ST_TYPES).fillna(NO_ST_TYPE).to_numpy("uint8")
    )
    return out


def day_window(day: pd.Timestamp) -> Tuple[np.datetime64, np.datetime64]:
    """The period ends ``(D, D+1]`` of day ``D``, as an exclusive/inclusive pair."""
    day = naive_utc(day).normalize()
    return np.datetime64(day, "ns"), np.datetime64(day + pd.Timedelta(days=1), "ns")


def in_day(times: np.ndarray, day: pd.Timestamp) -> np.ndarray:
    """Which of ``times`` are period ends within day ``day``."""
    after, until = day_window(day)
    return (times > after) & (times <= until)


def is_whole_day(rows: pd.DataFrame, day: pd.Timestamp) -> bool:
    """Whether ``rows`` are exactly the 288 periods of ``day``, in order."""
    after, _ = day_window(day)
    expected = after + np.arange(1, ROWS_PER_DAY + 1) * np.timedelta64(STEP.value, "ns")
    times = rows["time"].to_numpy("datetime64[ns]")
    return len(times) == ROWS_PER_DAY and bool(np.array_equal(times, expected))


def lines_in_day(text: str, day: pd.Timestamp) -> str:
    """The lines of a subhourly file whose period ends lie within ``day``."""
    lines = [line for line in text.splitlines(keepends=True) if len(line) >= 19]
    stamps = pd.to_datetime(
        [line[6:14] + line[15:19].replace(" ", "0") for line in lines],
        format="%Y%m%d%H%M",
        errors="coerce",
    ).to_numpy("datetime64[ns]")
    keep = in_day(stamps, day)
    return "".join(line for line, wanted in zip(lines, keep) if wanted)


def parse_stations(text: str) -> pd.DataFrame:
    """``stations.tsv`` as the station-table fields, indexed by WBAN number."""
    frame = pd.read_csv(io.StringIO(text), sep="\t", dtype=str, keep_default_na=False)
    frame.columns = [c.strip().upper() for c in frame.columns]

    def column(name: str) -> pd.Series:
        return frame[name] if name in frame else pd.Series("", index=frame.index, dtype=object)

    out = pd.DataFrame(
        {
            "wban": pd.to_numeric(column("WBAN"), errors="coerce"),
            **{
                field: column(field.upper())
                for field in (
                    "state",
                    "location",
                    "vector",
                    "name",
                    "network",
                    "status",
                    "operation",
                    "commissioning",
                    "closing",
                )
            },  # fmt: skip
            "elevation_ft": pd.to_numeric(column("ELEVATION"), errors="coerce"),
        }
    )
    out = out.dropna(subset=["wban"]).drop_duplicates("wban", keep="first")
    return out.set_index(out["wban"].astype("int64"))


class _Http:
    """Range and whole reads from NCEI with retries; 404 and 416 are answers, not errors."""

    def __init__(self, retries: int = 5, backoff: float = 2.0, timeout: float = 120.0):
        """Reads retried ``retries`` times, ``backoff`` seconds apart and growing."""
        self.retries, self.backoff, self.timeout = retries, backoff, timeout
        self._local = threading.local()

    def _session(self):
        import requests

        session = getattr(self._local, "session", None)
        if session is None:
            session = self._local.session = requests.Session()
        return session

    def get(self, url: str, start: int | None = None, stop: int | None = None):
        """``(status, body)`` of a GET of ``url``, bytes ``[start, stop)`` if given.

        Returns ``(404, b"")`` for a missing file and ``(416, b"")`` for a range past its
        end. Anything else that is not a success is retried, then raised.
        """
        import requests

        headers = {} if start is None else {"Range": f"bytes={start}-{stop - 1}"}
        last: Exception | None = None
        for attempt in range(1, self.retries + 1):
            try:
                response = self._session().get(url, headers=headers, timeout=self.timeout)
                if response.status_code in (404, 416):
                    return response.status_code, b""
                response.raise_for_status()
                return response.status_code, response.content
            except requests.RequestException as exc:
                last = exc
                if attempt < self.retries:
                    time.sleep(self.backoff * 2 ** (attempt - 1))
        raise RuntimeError(f"uscrn: {self.retries} attempts failed for {url}: {last}")


class USCRNProvider(BaseProvider):
    """One UTC day of every USCRN station into ``bkr/obs/uscrn.icechunk``."""

    name = "uscrn"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, with names as published.
    names_in_writer = True
    workers = WORKERS

    def __init__(self, config=None, http: _Http | None = None):
        """A provider reading through ``http``, or a fresh :class:`_Http`."""
        super().__init__(config=config)
        self.http = http if http is not None else _Http()
        self._listings: Dict[int, Tuple[float, List[str]]] = {}
        self._first_times: Dict[Tuple[int, str], np.datetime64 | None] = {}
        self._stations_text: Tuple[float, bytes] | None = None
        self._lock = threading.Lock()

    # -- listings -------------------------------------------------------------------

    def stations_in(self, year: int) -> List[str]:
        """Station file names of ``year``, listed at most every :data:`LISTING_TTL` s."""
        cached = self._listings.get(year)
        if cached is not None and time.monotonic() - cached[0] < LISTING_TTL:
            return cached[1]
        status, body = self.http.get(f"{SUBHOURLY_URL}{year}/")
        names = list_year(body.decode("utf-8", errors="replace"), year) if status != 404 else []
        self._listings[year] = (time.monotonic(), names)
        return names

    def station_table(self) -> bytes:
        """``stations.tsv``, read at most every :data:`LISTING_TTL` s."""
        if self._stations_text is None or time.monotonic() - self._stations_text[0] > LISTING_TTL:
            raw = read_bytes(STATIONS_URL, retries=5, backoff=2.0)
            if raw is None:
                raise RuntimeError(f"uscrn: {STATIONS_URL} is not available")
            self._stations_text = (time.monotonic(), raw)
        return self._stations_text[1]

    # -- reading one station-day ------------------------------------------------------

    def first_time(self, year: int, file_name: str) -> np.datetime64 | None:
        """Time of the first row of a station-year file; None for an empty file."""
        key = (year, file_name)
        with self._lock:
            if key in self._first_times:
                return self._first_times[key]
        status, body = self.http.get(file_url(year, file_name), 0, LINE_BYTES)
        rows = parse_rows(body.decode("latin-1")) if status in (200, 206) else None
        first = None if rows is None or rows.empty else rows["time"].to_numpy()[0]
        with self._lock:
            self._first_times[key] = first
        return first

    def _whole_file(self, year: int, file_name: str) -> str:
        """A whole station-year file; a past year's is kept under the data directory."""
        current = pd.Timestamp.now(tz="UTC").year
        cache = self.config.data_dir / "uscrn" / str(year) / f"{file_name}.txt"
        if year < current and cache.exists():
            return cache.read_text(encoding="latin-1")
        status, body = self.http.get(file_url(year, file_name))
        if status == 404:
            return ""
        if year < current:
            cache.parent.mkdir(parents=True, exist_ok=True)
            partial = cache.with_name(f"{cache.name}.{threading.get_ident()}.part")
            partial.write_bytes(body)
            partial.replace(cache)
        return body.decode("latin-1")

    def station_day(self, year: int, file_name: str, day: pd.Timestamp) -> str:
        """The lines of ``file_name`` for ``day``'s periods; empty when it has none."""
        first = self.first_time(year, file_name)
        if first is None:
            return ""
        after, _ = day_window(day)
        offset = int(
            (after + np.timedelta64(STEP.value, "ns") - first) // np.timedelta64(STEP.value, "ns")
        )
        start, stop = max(offset, 0), offset + ROWS_PER_DAY
        if stop <= 0:
            return ""
        status, body = self.http.get(
            file_url(year, file_name), start * LINE_BYTES, stop * LINE_BYTES
        )
        if status == 416:
            return ""
        text = body.decode("latin-1")
        if status == 206:
            lines = text.splitlines(keepends=True)
            if len(lines) == stop - start and all(len(line) == LINE_BYTES for line in lines):
                rows = parse_rows(text)
                if offset >= 0 and is_whole_day(rows, day):
                    return text
                if offset < 0 and bool(in_day(rows["time"].to_numpy(), day).all()):
                    return text
            logger.debug(f"uscrn: {file_name} {year} is not regular around {day:%Y-%m-%d}")
            text = self._whole_file(year, file_name)
        # The whole file: from a 200 (range ignored) or the fallback above.
        return lines_in_day(text, day)

    # -- provider ---------------------------------------------------------------------

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Days not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m-%d}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The station table and one file of each station's rows for the day.

        Returns nothing before the day has :func:`settled`, and only :data:`EMPTY_SOURCE`
        for a settled day no station file covers.
        """
        day = naive_utc(it).normalize()
        if not settled(day):
            logger.debug(f"{self.name}: {day:%Y-%m-%d} has not settled yet")
            return []
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.config.scratch_dir
        directory.mkdir(parents=True, exist_ok=True)
        # The last period of 31 December ends at 00:00 on 1 January, still in its year's file.
        year = day.year
        names = self.stations_in(year)
        if not names:
            return [EMPTY_SOURCE]

        def one(file_name: str) -> str | None:
            text = self.station_day(year, file_name, day)
            if not text:
                return None
            path = directory / f"{file_name}.txt"
            path.write_text(text, encoding="latin-1")
            return str(path)

        with ThreadPoolExecutor(self.workers) as pool:
            paths = [p for p in pool.map(one, names) if p is not None]
        if not paths:
            return [EMPTY_SOURCE]
        stations = directory / STATIONS_FILE
        stations.write_bytes(self.station_table())
        logger.info(f"{self.name}: {len(paths)}/{len(names)} station(s) for {day:%Y-%m-%d}")
        return [str(stations), *paths]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The day's rows on ``row`` and its stations on ``seen``.

        Which stations are new depends on the store, so the station table is finished by
        :meth:`write_to_icechunk`.
        """
        day = naive_utc(it).normalize()
        paths = [pathlib.Path(p) for p in input_files if p != EMPTY_SOURCE]
        table_path = next((p for p in paths if p.name == STATIONS_FILE), None)
        metadata = (
            parse_stations(table_path.read_text(encoding="latin-1"))
            if table_path is not None
            else parse_stations("WBAN\n")
        )
        frames, seen = [], []
        for path in paths:
            if path.name == STATIONS_FILE:
                continue
            rows = parse_rows(path.read_text(encoding="latin-1"))
            rows = rows[in_day(rows["time"].to_numpy(), day)]
            if rows.empty:
                continue
            frames.append(rows)
            for wban, group in rows.groupby("wban", sort=False):
                seen.append(station_row(int(wban), path.stem, group, metadata))
        return day_table(frames, seen, day)

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the day's rows, its new stations and its index row, with the ledger.

        Returns:
            True if rows were written; False for an empty day, recorded or not.
        """
        day = processed.attrs["uscrn_day"]
        if processed.sizes.get("row", 0) == 0:
            # Recorded only once the store exists: the first append would replace a
            # ledger written on an empty group.
            if multidim.ledger(repo):
                multidim.mark_written(repo, day, label=self.name)
                logger.info(f"{self.name}: {day} has no rows; recorded as empty")
            return False
        stored, start = _stored(repo)
        return multidim.append_partition(
            repo, to_dataset(processed, stored, start), day, label=self.name
        )


def station_row(
    wban: int, file_name: str, rows: pd.DataFrame, metadata: pd.DataFrame
) -> Dict[str, object]:
    """One station's row of the station table.

    Args:
        wban: The station's WBAN number.
        file_name: The station part of its file name.
        rows: The station's rows of the day, for its local-time offset.
        metadata: :func:`parse_stations`.

    Returns:
        A value for each of :data:`STATION_COLUMNS`.
    """
    row: Dict[str, object] = {c: "" for c in STATION_COLUMNS}
    row.update(wban=wban, file_name=file_name, elevation_ft=np.nan)
    if wban in metadata.index:
        found = metadata.loc[wban]
        for column in ("state", "location", "vector", "name", "network", "status",
                       "operation", "commissioning", "closing"):  # fmt: skip
            row[column] = str(found[column])
        row["elevation_ft"] = float(found["elevation_ft"])
    offsets = rows["lst_offset_hours"].dropna()
    row["lst_offset_hours"] = float(offsets.iloc[0]) if len(offsets) else np.nan
    return row


def day_table(frames: List[pd.DataFrame], seen: List[Dict[str, object]], day) -> xr.Dataset:
    """A day's rows on ``row``, ordered by station then time, and its stations on ``seen``.

    A repeated (station, time) keeps the first row.
    """
    columns = ["wban", *(c for c in OBS_COLUMNS if c != "station_index")]
    rows = (
        pd.concat(frames, ignore_index=True)
        if frames
        else pd.DataFrame({c: pd.Series(dtype="float32") for c in columns})
    )
    if frames:
        rows = rows.sort_values(["wban", "time"], kind="stable").drop_duplicates(
            ["wban", "time"], keep="first"
        )
    stations = pd.DataFrame(seen, columns=list(STATION_COLUMNS)).drop_duplicates("wban")
    data = {}
    for column in columns:
        values = rows[column].to_numpy()
        if column == "time":
            values = values.astype("datetime64[ns]")
        elif column == "wban":
            values = values.astype("int32")
        data[column] = ("row", values)
    for column in STATION_COLUMNS:
        values = stations[column]
        dtype = _STATION_DTYPES.get(column)
        data[f"seen_{column}"] = (
            "seen",
            values.to_numpy(dtype) if dtype else values.astype(str).to_numpy(dtype=object),
        )
    ds = xr.Dataset(data)
    ds.attrs["uscrn_day"] = f"{naive_utc(day):%Y-%m-%d}"
    return ds


def to_dataset(table: xr.Dataset, stored_wban: np.ndarray, start: int) -> xr.Dataset:
    """A :func:`day_table` in the store's layout.

    Args:
        table: The day.
        stored_wban: ``wban`` as stored, in order.
        start: The store's length on ``observation``, where the day's rows will begin.

    Returns:
        Variables on ``observation``, on ``station`` (stations new to the store only) and
        on ``day`` (one row).
    """
    day = table.attrs["uscrn_day"]
    known = pd.Index(stored_wban)
    seen = table["seen_wban"].values
    new = np.flatnonzero(~pd.Index(seen).isin(known))
    index = known.append(pd.Index(seen[new]))
    station_index = index.get_indexer(table["wban"].values)
    if (station_index < 0).any():
        raise ValueError(f"uscrn: rows of a station not in the day's stations ({day})")
    obs = "observation"
    data = {"station_index": (obs, station_index.astype("int32"))}
    for column in OBS_COLUMNS:
        if column != "station_index":
            data[column] = (obs, table[column].values)
    for column in STATION_COLUMNS:
        data[column] = ("station", table[f"seen_{column}"].values[new])
    data["day_date"] = ("day", np.array([np.datetime64(day, "ns")]))
    data["day_start"] = ("day", np.array([start], dtype="int64"))
    data["day_count"] = ("day", np.array([table.sizes["row"]], dtype="int64"))
    ds = xr.Dataset(data, attrs=dict(STORE_ATTRS))
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    return ds


def _stored(repo: icechunk.Repository) -> Tuple[np.ndarray, int]:
    """The store's ``wban`` and its length on ``observation``; empty if not created."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return np.array([], dtype="int32"), 0
    if "wban" not in group:
        return np.array([], dtype="int32"), 0
    return np.asarray(group["wban"][:], dtype="int32"), int(group["time"].shape[0])


def open_uscrn(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    stations: Iterable[int] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Observations with period ends in ``[start, end)``, with their stations' fields.

    Only the days that can hold such times are read, through the ``day`` index.

    Args:
        start: First period end, UTC, inclusive.
        end: Last period end, UTC, exclusive.
        bbox: Keep only rows inside ``(west, south, east, north)``, degrees.
        stations: Keep only these WBAN numbers.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with the stored observation variables (without
        ``station_index``) and the station table's fields, sorted by time.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    group = zarr.open_group(session.store, mode="r")
    store = xr.open_zarr(session.store, consolidated=False)
    days = store["day_date"].values
    # Day D holds period ends in (D, D+1].
    wanted = (days >= np.datetime64(start - pd.Timedelta(days=1), "ns")) & (
        days < np.datetime64(end, "ns")
    )
    first = np.asarray(group["day_start"][:])[wanted]
    count = np.asarray(group["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    obs = store[list(OBS_COLUMNS)]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = obs["latitude"].values, obs["longitude"].values
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    table = store[list(STATION_COLUMNS)].load()
    index = obs["station_index"].values.astype("int64")
    if stations is not None:
        keep &= np.isin(table["wban"].values[index], list(stations))
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = table.isel(station=obs["station_index"].values.astype("int64")).rename(
        station="observation"
    )
    out = xr.merge([obs.drop_vars("station_index"), attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "FIRST_DAY",
    "SETTLE_HOURS",
    "STORE_PREFIX",
    "USCRNProvider",
    "day_table",
    "file_url",
    "list_year",
    "open_uscrn",
    "parse_rows",
    "parse_stations",
    "settled",
    "to_dataset",
]
