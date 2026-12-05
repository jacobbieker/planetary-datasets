"""DWD Climate Data Center 10-minute solar and sunshine observations for Germany.

The Deutscher Wetterdienst publishes, per station, the 10-minute sums of diffuse
(``DS_10``), global (``GS_10``) and longwave downward (``LS_10``) radiation in J/cm² and
of sunshine duration (``SD_10``) in hours, with a quality level ``QN`` per row, under

    https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/10_minutes/solar/

in three parts (see the ``DESCRIPTION_obsgermany_climate_10min_solar_en.pdf`` there):

* ``historical/``: QC-complete, versioned once a year; several zips per station, named
  ``10minutenwerte_SOLAR_{id}_{begin}_{end}_hist.zip`` (1,052 zips, 1.4 GB, ~340 stations,
  1990 to the end of the last year).
* ``recent/``: the last 500 days up to yesterday, replaced daily around 01:15 UTC,
  QC not complete; one ``..._{id}_akt.zip`` per active station (~200).
* ``now/``: the current day, replaced within the hour, QC not complete.

Each zip holds one ``produkt_zehn_min_sd_*.txt``: ``;``-separated
``STATIONS_ID;MESS_DATUM;QN;DS_10;GS_10;SD_10;LS_10;eor`` with ``-999`` for missing.
``MESS_DATUM`` is the end of the 10 minutes, in **MEZ (UTC+1) before 2000** and UTC from
2000; it is stored as UTC, so rows before 2000 are moved back an hour. Station positions
come from ``historical/zehn_min_sd_Beschreibung_Stationen.txt`` (current position; the
relocation history is in ``meta_data/`` and is not read).

Units. The values are kept as published, 10-minute sums in J/cm² (hours for sunshine),
as float32, which holds their one or three decimals exactly. A mean irradiance in W/m²
is ``value * 10000 / 600`` (``* 50 / 3``); that is not done here because a tenth of a
J/cm² is 1.666... W/m², which no float stores exactly. The factor is in each variable's
``to_mean_irradiance_w_m2`` attribute.

Which part a day is read from. Per station, the most checked source that covers the day:
a historical zip whose date range touches it; else (for days in the last ~500) the recent
zip; else (for yesterday, if recent has not caught up) the now zip. ``source`` records
which (0 historical, 1 recent, 2 now) and ``qn`` the quality level. A day is written once,
so days taken from ``recent/`` keep their pre-QC values; the annual historical release
is not merged back in.

Layout: the flat ragged layout of
:mod:`~planetary_datasets.providers.observations.openaq`, store
``bkr/obs/dwd_solar_10min.icechunk``:

* ``observation``: ``time`` (end of the 10 minutes, UTC), ``station_index``, ``qn``,
  ``source`` and the four values, ordered by station then time within a day.
* ``station``: ``station_id`` (DWD Stations_id), ``name``, ``state``, ``latitude``,
  ``longitude``, ``elevation``, written when the station is first seen.
* ``day``: ``day_date``, ``day_start``, ``day_count``; :func:`open_dwd_solar` reads only
  the days asked for.

A partition ``D`` holds the rows stamped (after the MEZ shift) within UTC day ``D``,
00:00 to 23:50, as the files split their days: ``recent/`` holds yesterday up to 23:50,
and the 00:00 row of today, which closes yesterday's last period, arrives with today.

Caches. Historical zips are parsed once into parquet under the data directory
(``dwd_solar/historical``; about 5 GB of zstd parquet for the whole archive) and
shared by every day they cover.
A recent zip is cached under the listing time it was published with, and replaced when
a newer one is listed.

Licence: CC BY 4.0 (Deutscher Wetterdienst). Attribution required: "Source: Deutscher
Wetterdienst". No credentials.
"""

from __future__ import annotations

import io
import pathlib
import re
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Dict, Iterable, List, Tuple

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one, read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

BASE_URL = (
    "https://opendata.dwd.de/climate_environment/CDC/observations_germany/climate/10_minutes/solar/"
)
STATIONS_URL = BASE_URL + "historical/zehn_min_sd_Beschreibung_Stationen.txt"
STORE_PREFIX = "bkr/obs/dwd_solar_10min.icechunk"
#: The first day of the historical archive.
FIRST_DAY = "1990-01-01"
#: Hours after a day ends before it is written: ``recent/`` gains yesterday about 01:15.
SETTLE_HOURS = 6
#: ``recent/`` covers this many days back from yesterday.
RECENT_DAYS = 500
#: Concurrent requests to opendata.dwd.de.
WORKERS = 4
#: Seconds a directory listing is reused before it is taken again.
LISTING_TTL = 3 * 3600
STEP = pd.Timedelta(minutes=10)
#: Before this instant ``MESS_DATUM`` is MEZ (UTC+1).
UTC_FROM = pd.Timestamp("2000-01-01")
MISSING = -999.0
#: :meth:`DWDSolarProvider.fetch`'s input for a settled day without any station.
EMPTY_SOURCE = "empty:"
DAY_FILE = "day.parquet"
STATIONS_FILE = "stations.txt"

HISTORICAL, RECENT, NOW = 0, 1, 2
#: Source columns to stored names.
VALUES = {
    "DS_10": "diffuse_radiation",
    "GS_10": "global_radiation",
    "SD_10": "sunshine_duration",
    "LS_10": "longwave_radiation",
}
ROW_COLUMNS = ("station_id", "time", "qn", "source", *VALUES.values())
OBS_COLUMNS = ("time", "station_index", "qn", "source", *VALUES.values())
STATION_COLUMNS = ("station_id", "name", "state", "latitude", "longitude", "elevation")

HIST_RE = re.compile(r"10minutenwerte_SOLAR_(\d{5})_(\d{8})_(\d{8})_hist\.zip")
LATEST_RE = re.compile(
    r'href="(10minutenwerte_SOLAR_(\d{5})_(akt|now)\.zip)">[^<]*</a>\s+(\S+\s+\S+)'
)
STATION_LINE = re.compile(
    r"^\s*(\d+)\s+(\d{8})\s+(\d{8})\s+(-?\d+)\s+(-?[\d.]+)\s+(-?[\d.]+)\s+(.*?)\s{2,}(.*?)"
    r"(?:\s{2,}(\S+))?\s*$"
)

_IRRADIANCE = {"to_mean_irradiance_w_m2": "multiply by 10000/600 (= 50/3)"}
DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "end of the 10-minute period, UTC"},
    "station_index": {"long_name": "row of this observation's station on the station dimension"},
    "qn": {
        "long_name": "DWD quality level (QN)",
        "flag_values": "1 2 3",
        "flag_meanings": "formal_control_only individual_criteria automatic_control_and_correction",
    },
    "source": {
        "long_name": "CDC directory the row was read from",
        "flag_values": "0 1 2",
        "flag_meanings": "historical recent now",
    },
    "diffuse_radiation": {
        "units": "J cm-2",
        "long_name": "sum of diffuse sky radiation over the 10 minutes (DS_10)",
        **_IRRADIANCE,
    },
    "global_radiation": {
        "units": "J cm-2",
        "long_name": "sum of global radiation over the 10 minutes (GS_10)",
        **_IRRADIANCE,
    },
    "sunshine_duration": {
        "units": "h",
        "long_name": "sunshine duration within the 10 minutes (SD_10)",
    },
    "longwave_radiation": {
        "units": "J cm-2",
        "long_name": "sum of downward longwave radiation over the 10 minutes (LS_10)",
        **_IRRADIANCE,
    },
    "station_id": {"long_name": "DWD station id (Stations_id)"},
    "name": {"long_name": "station name"},
    "state": {"long_name": "federal state (Bundesland)"},
    "latitude": {"units": "degrees_north", "long_name": "current station latitude"},
    "longitude": {"units": "degrees_east", "long_name": "current station longitude"},
    "elevation": {"units": "m", "long_name": "current station height above sea level"},
    "day_date": {"long_name": "UTC day these rows are stamped in"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}

STORE_ATTRS = {
    "title": "DWD CDC 10-minute station observations of solar radiation and sunshine",
    "institution": "Deutscher Wetterdienst, Climate Data Center",
    "source": BASE_URL,
    "references": "urn:x-wmo:md:de.dwd.cdc::obsgermany-climate-10min-solar",
    "license": "CC BY 4.0; attribution: Deutscher Wetterdienst",
    "time_convention": "end of the 10-minute period, UTC (source MEZ before 2000, shifted)",
}


def utc_now() -> pd.Timestamp:
    """The current time, naive UTC."""
    return naive_utc(pd.Timestamp.now(tz="UTC"))


def settled(day: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether ``day`` ended at least :data:`SETTLE_HOURS` ago."""
    now = utc_now() if now is None else naive_utc(now)
    end = naive_utc(day).normalize() + pd.Timedelta(days=1)
    return now - end >= pd.Timedelta(hours=SETTLE_HOURS)


def day_window(day: pd.Timestamp) -> Tuple[pd.Timestamp, pd.Timestamp]:
    """The half-open ``[D, D+1)`` of UTC day ``D``."""
    day = naive_utc(day).normalize()
    return day, day + pd.Timedelta(days=1)


@dataclass(frozen=True)
class HistoricalZip:
    """One historical zip and the dates (as published, so MEZ before 2000) it covers."""

    name: str
    station_id: int
    begin: pd.Timestamp
    end: pd.Timestamp

    def touches(self, day: pd.Timestamp) -> bool:
        """Whether rows of this zip can fall in day ``day`` once moved to UTC."""
        start, stop = day_window(day)
        return self.begin <= stop and self.end >= start


def parse_historical_listing(html: str) -> List[HistoricalZip]:
    """The historical zips named in a directory listing."""
    found = {
        HistoricalZip(
            m.group(0), int(m.group(1)), pd.Timestamp(m.group(2)), pd.Timestamp(m.group(3))
        )
        for m in HIST_RE.finditer(html)
    }
    return sorted(found, key=lambda z: (z.station_id, z.begin))


def parse_latest_listing(html: str) -> Dict[int, Tuple[str, str]]:
    """``{station id: (file name, listed modification time)}`` of a recent/now listing."""
    out = {}
    for match in LATEST_RE.finditer(html):
        stamp = pd.Timestamp(match.group(4))
        out[int(match.group(2))] = (match.group(1), f"{stamp:%Y%m%d%H%M}")
    return out


def parse_product(raw: bytes) -> pd.DataFrame:
    """The ``produkt_*.txt`` table of a station zip as typed rows.

    Args:
        raw: The zip's bytes, or the table's.

    Returns:
        ``station_id`` (int32), ``time`` (UTC end of the period), ``qn`` (uint8) and the
        four values (float32, NaN for ``-999``), in file order.
    """
    if raw[:2] == b"PK":
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            members = [n for n in archive.namelist() if n.startswith("produkt")]
            if not members:
                raise ValueError("no produkt_*.txt in the zip")
            raw = archive.read(members[0])
    frame = pd.read_csv(
        io.BytesIO(raw), sep=";", skipinitialspace=True, dtype={"MESS_DATUM": str},
        encoding="latin-1",
    )  # fmt: skip
    frame.columns = [c.strip() for c in frame.columns]
    stamps = pd.to_datetime(frame["MESS_DATUM"].str.strip(), format="%Y%m%d%H%M", errors="coerce")
    stamps = stamps.where(stamps >= UTC_FROM, stamps - pd.Timedelta(hours=1))
    out = pd.DataFrame(
        {
            "station_id": pd.to_numeric(frame["STATIONS_ID"], errors="coerce"),
            "time": stamps,
            "qn": pd.to_numeric(frame["QN"], errors="coerce").fillna(0),
        }
    )
    for column, name in VALUES.items():
        values = (
            pd.to_numeric(frame[column], errors="coerce").to_numpy("float64")
            if column in frame
            else np.full(len(frame), np.nan)
        )
        values[np.isclose(values, MISSING, rtol=0, atol=1e-9)] = np.nan
        out[name] = values.astype("float32")
    good = out["time"].notna() & out["station_id"].notna()
    out = out[good].reset_index(drop=True)
    out["station_id"] = out["station_id"].astype("int32")
    out["qn"] = out["qn"].astype("uint8")
    out["time"] = out["time"].astype("datetime64[ns]")
    return out


def rows_in_day(rows: pd.DataFrame, day: pd.Timestamp) -> pd.DataFrame:
    """The rows stamped within UTC day ``day``."""
    start, stop = day_window(day)
    return rows[(rows["time"] >= start) & (rows["time"] < stop)]


def parse_station_table(text: str) -> pd.DataFrame:
    """``zehn_min_sd_Beschreibung_Stationen.txt`` as the station fields, indexed by id."""
    records = []
    for line in text.splitlines():
        match = STATION_LINE.match(line)
        if not match:
            continue
        records.append(
            {
                "station_id": int(match.group(1)),
                "elevation": float(match.group(4)),
                "latitude": float(match.group(5)),
                "longitude": float(match.group(6)),
                "name": match.group(7).strip(),
                "state": match.group(8).strip(),
            }
        )
    frame = pd.DataFrame(records, columns=["station_id", "elevation", "latitude", "longitude",
                                           "name", "state"])  # fmt: skip
    frame = frame.drop_duplicates("station_id", keep="last")
    return frame.set_index(frame["station_id"].astype("int64"))


class DWDSolarProvider(BaseProvider):
    """One UTC day of every DWD 10-minute solar station into the ragged store."""

    name = "dwd_solar_10min"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, with the names given here.
    names_in_writer = True
    workers = WORKERS

    def __init__(self, config=None):
        """A provider with empty listing caches."""
        super().__init__(config=config)
        self._listings: Dict[str, Tuple[float, object]] = {}
        self._lock = threading.Lock()

    # -- listings ---------------------------------------------------------------------

    def _listing(self, part: str) -> str:
        cached = self._listings.get(part)
        if cached is not None and time.monotonic() - cached[0] < LISTING_TTL:
            return cached[1]
        raw = read_bytes(f"{BASE_URL}{part}/", retries=5, backoff=2.0)
        if raw is None:
            raise RuntimeError(f"{self.name}: {BASE_URL}{part}/ is not available")
        html = raw.decode("utf-8", errors="replace")
        self._listings[part] = (time.monotonic(), html)
        return html

    def historical(self) -> List[HistoricalZip]:
        """The historical zips."""
        return parse_historical_listing(self._listing("historical"))

    def latest(self, part: str) -> Dict[int, Tuple[str, str]]:
        """The ``recent`` or ``now`` zips by station."""
        return parse_latest_listing(self._listing(part))

    # -- cached reads -----------------------------------------------------------------

    @property
    def cache_dir(self) -> pathlib.Path:
        """Parsed zips, under the data directory."""
        return self.config.data_dir / "dwd_solar"

    def _download(self, url: str, dest: pathlib.Path) -> pathlib.Path:
        path = download_one(url, dest, retries=5, backoff=2.0)
        if path is None:
            raise RuntimeError(f"{self.name}: could not download {url}")
        return path

    def _parsed(self, url: str, parquet: pathlib.Path, day: pd.Timestamp) -> pd.DataFrame:
        """``day``'s rows of ``url``, which is parsed once into ``parquet``."""
        if not parquet.exists():
            parquet.parent.mkdir(parents=True, exist_ok=True)
            raw_path = parquet.with_suffix(f".{threading.get_ident()}.zip")
            try:
                rows = parse_product(self._download(url, raw_path).read_bytes())
            finally:
                raw_path.unlink(missing_ok=True)
            partial = parquet.with_suffix(f".{threading.get_ident()}.tmp")
            rows.to_parquet(
                partial, index=False, row_group_size=4464, compression="zstd", compression_level=9
            )
            partial.replace(parquet)
        start, stop = day_window(day)
        # Row groups hold about a month, so the filter reads one or two of them.
        rows = pd.read_parquet(parquet, filters=[("time", ">=", start), ("time", "<", stop)])
        return rows_in_day(rows, day)

    def historical_rows(self, archive: HistoricalZip, day: pd.Timestamp) -> pd.DataFrame:
        """``day``'s rows of one historical zip."""
        parquet = self.cache_dir / "historical" / archive.name.replace(".zip", ".parquet")
        return self._parsed(f"{BASE_URL}historical/{archive.name}", parquet, day)

    def recent_rows(self, name: str, stamp: str, day: pd.Timestamp) -> pd.DataFrame:
        """``day``'s rows of a recent zip as listed at ``stamp``; older copies are removed."""
        folder = self.cache_dir / "recent"
        parquet = folder / f"{name.replace('.zip', '')}.{stamp}.parquet"
        if not parquet.exists():
            for old in folder.glob(f"{name.replace('.zip', '')}.*.parquet"):
                old.unlink(missing_ok=True)
        return self._parsed(f"{BASE_URL}recent/{name}", parquet, day)

    def now_rows(self, name: str, day: pd.Timestamp) -> pd.DataFrame:
        """``day``'s rows of a now zip, read without caching (it changes hourly)."""
        raw = read_bytes(f"{BASE_URL}now/{name}", retries=5, backoff=2.0)
        if raw is None:
            # Replaced between the listing and the read; recent/ will have the day.
            return pd.DataFrame(columns=["station_id", "time"])
        return rows_in_day(parse_product(raw), day)

    # -- provider ---------------------------------------------------------------------

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Days not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m-%d}" not in done]

    def plan(self, day: pd.Timestamp) -> Dict[int, Tuple[int, object]]:
        """Per station, the source to read ``day`` from.

        Each value is ``(HISTORICAL, [zips])`` or ``(RECENT, (name, stamp))``. Stations
        covered by neither are left to ``now``.
        """
        day = naive_utc(day).normalize()
        plan: Dict[int, Tuple[int, object]] = {}
        historical_end: Dict[int, pd.Timestamp] = {}
        for archive in self.historical():
            end = historical_end.get(archive.station_id)
            historical_end[archive.station_id] = (
                archive.end if end is None else max(end, archive.end)
            )
            if archive.touches(day):
                plan.setdefault(archive.station_id, (HISTORICAL, []))[1].append(archive)
        today = utc_now().normalize()
        if day >= today - pd.Timedelta(days=RECENT_DAYS + 1):
            for station, (name, stamp) in self.latest("recent").items():
                end = historical_end.get(station)
                if station not in plan and (end is None or day > end):
                    plan[station] = (RECENT, (name, stamp))
        return plan

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The day's rows from every station, as one parquet file, and the station table.

        Returns nothing before the day has :func:`settled` and only :data:`EMPTY_SOURCE`
        for a settled day without any rows.
        """
        day = naive_utc(it).normalize()
        if not settled(day):
            logger.debug(f"{self.name}: {day:%Y-%m-%d} has not settled yet")
            return []
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.config.scratch_dir
        directory.mkdir(parents=True, exist_ok=True)
        plan = self.plan(day)

        def one(item: Tuple[int, Tuple[int, object]]) -> pd.DataFrame:
            station, (source, what) = item
            if source == HISTORICAL:
                rows = pd.concat([self.historical_rows(a, day) for a in what], ignore_index=True)
            else:
                rows = self.recent_rows(*what, day)
            return rows.assign(source=np.uint8(source))

        with ThreadPoolExecutor(self.workers) as pool:
            frames = [f for f in pool.map(one, sorted(plan.items())) if not f.empty]
        have = {int(s) for f in frames for s in f["station_id"].unique()}
        today = utc_now().normalize()
        if day >= today - pd.Timedelta(days=1):
            # recent/ gains yesterday about 01:15 UTC; until it has, now/ may still hold it.
            late = {s: v for s, v in self.latest("now").items() if s not in have}
            with ThreadPoolExecutor(self.workers) as pool:
                extra = pool.map(lambda v: self.now_rows(v[0], day), late.values())
                frames += [f.assign(source=np.uint8(NOW)) for f in extra if not f.empty]
        if not frames:
            return [EMPTY_SOURCE]
        rows = pd.concat(frames, ignore_index=True)
        path = directory / DAY_FILE
        rows[list(ROW_COLUMNS)].to_parquet(path, index=False)
        table = read_bytes(STATIONS_URL, retries=5, backoff=2.0) or b""
        stations = directory / STATIONS_FILE
        stations.write_bytes(table)
        logger.info(
            f"{self.name}: {len(rows)} row(s) from {rows['station_id'].nunique()} station(s) "
            f"for {day:%Y-%m-%d}"
        )
        return [str(stations), str(path)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The day's rows on ``row`` and its stations on ``seen``."""
        day = naive_utc(it).normalize()
        paths = {pathlib.Path(p).name: pathlib.Path(p) for p in input_files if p != EMPTY_SOURCE}
        if DAY_FILE in paths:
            rows = pd.read_parquet(paths[DAY_FILE])
        else:
            rows = pd.DataFrame({c: pd.Series(dtype="float32") for c in ROW_COLUMNS})
        text = paths[STATIONS_FILE].read_bytes().decode("latin-1") if STATIONS_FILE in paths else ""
        return day_table(rows, parse_station_table(text), day)

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the day's rows, its new stations and its index row, with the ledger."""
        day = processed.attrs["dwd_solar_day"]
        if processed.sizes.get("row", 0) == 0:
            if multidim.ledger(repo):
                multidim.mark_written(repo, day, label=self.name)
                logger.info(f"{self.name}: {day} has no rows; recorded as empty")
            return False
        stored, start = _stored(repo)
        return multidim.append_partition(
            repo, to_dataset(processed, stored, start), day, label=self.name
        )


def day_table(rows: pd.DataFrame, stations: pd.DataFrame, day) -> xr.Dataset:
    """A day's rows on ``row`` and the stations seen on ``seen``.

    Rows are ordered by station, then time; a repeated time keeps the most checked source.
    """
    rows = rows.sort_values(["station_id", "time", "source"], kind="stable")
    rows = rows.drop_duplicates(["station_id", "time"], keep="first")
    data = {
        "station_id": ("row", rows["station_id"].to_numpy("int32")),
        "time": ("row", rows["time"].to_numpy("datetime64[ns]")),
        "qn": ("row", rows["qn"].to_numpy("uint8")),
        "source": ("row", rows["source"].to_numpy("uint8")),
        **{n: ("row", rows[n].to_numpy("float32")) for n in VALUES.values()},
    }
    seen = pd.Index(pd.unique(rows["station_id"].to_numpy("int64")))
    meta = stations.reindex(seen)
    data["seen_station_id"] = ("seen", seen.to_numpy("int32"))
    data["seen_name"] = ("seen", meta["name"].fillna("").astype(str).to_numpy(dtype=object))
    data["seen_state"] = ("seen", meta["state"].fillna("").astype(str).to_numpy(dtype=object))
    for column in ("latitude", "longitude", "elevation"):
        data[f"seen_{column}"] = ("seen", meta[column].to_numpy("float64"))
    ds = xr.Dataset(data)
    ds.attrs["dwd_solar_day"] = f"{naive_utc(day):%Y-%m-%d}"
    return ds


def to_dataset(table: xr.Dataset, stored_ids: np.ndarray, start: int) -> xr.Dataset:
    """A :func:`day_table` in the store's layout.

    Args:
        table: The day.
        stored_ids: ``station_id`` as stored, in order.
        start: The store's length on ``observation``, where the day's rows will begin.

    Returns:
        Variables on ``observation``, on ``station`` (new stations only) and on ``day``.
    """
    day = table.attrs["dwd_solar_day"]
    known = pd.Index(stored_ids)
    seen = table["seen_station_id"].values
    new = np.flatnonzero(~pd.Index(seen).isin(known))
    station_index = known.append(pd.Index(seen[new])).get_indexer(table["station_id"].values)
    if (station_index < 0).any():
        raise ValueError(f"dwd_solar: rows of a station not in the day's stations ({day})")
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
    """The store's ``station_id`` and its length on ``observation``; empty if not created."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return np.array([], dtype="int32"), 0
    if "station_id" not in group:
        return np.array([], dtype="int32"), 0
    return np.asarray(group["station_id"][:], dtype="int32"), int(group["time"].shape[0])


def open_dwd_solar(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    stations: Iterable[int] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Observations with period ends in ``[start, end)``, with their stations' fields.

    Args:
        start: First period end, UTC, inclusive.
        end: Last period end, UTC, exclusive.
        bbox: Keep only stations inside ``(west, south, east, north)``, degrees.
        stations: Keep only these DWD station ids.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with the observation variables and the station
        fields, sorted by time.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    group = zarr.open_group(session.store, mode="r")
    store = xr.open_zarr(session.store, consolidated=False)
    days = store["day_date"].values
    # Day D holds the rows stamped within D.
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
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
    table = store[list(STATION_COLUMNS)].load()
    index = obs["station_index"].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = table["latitude"].values[index], table["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    if stations is not None:
        keep &= np.isin(table["station_id"].values[index], list(stations))
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = table.isel(station=obs["station_index"].values.astype("int64")).rename(
        station="observation"
    )
    out = xr.merge([obs.drop_vars("station_index"), attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "DWDSolarProvider",
    "FIRST_DAY",
    "SETTLE_HOURS",
    "STORE_PREFIX",
    "open_dwd_solar",
    "parse_historical_listing",
    "parse_latest_listing",
    "parse_product",
    "parse_station_table",
    "settled",
]
