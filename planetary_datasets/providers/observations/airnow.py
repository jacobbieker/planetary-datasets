"""AirNow hourly and daily air-quality observations, from the AirNow-Tech file archive.

AirNow (US EPA) gathers near-real-time values from about 2,500 monitors run by US
state, local and tribal agencies, Canada, Mexico and US embassies, and publishes them as
flat files in a public S3 bucket, one folder per day, from 2014::

    https://files.airnowtech.org/airnow/<YYYY>/<YYYYMMDD>/<name>

Three kinds of file there are copied:

* ``HourlyData_<YYYYMMDDHH>.dat`` -- every value of one UTC hour: site, parameter
  (ozone, PM2.5, PM10, NO, NO2, NOx, NOy, CO, SO2, black carbon, and the meteorology the
  sites measure), units and value. Rewritten for 48 hours after the hour, then final.
* ``daily_data_v2.dat`` (``daily_data.dat`` before it exists, late 2018) -- the
  day's 1-hour and 8-hour ozone peaks and 24-hour PM averages, by local day; v2 adds the
  AQI and its category.
* the site list of the day, for coordinates: ``Monitoring_Site_Locations_V2.dat`` (from
  2022), else ``monitoring_site_locations.dat`` (from July 2016), else
  ``active-sites.dat`` and ``historical-sites.dat`` (degrees, minutes and seconds, with
  the longitude given west-positive). A site missing from the day's list is looked up in
  the current lists (``airnow/today``), and ``location_source`` on each series says
  which list first placed it there.

The ``HourlyAQObs`` files (NowCast AQI, from May 2019), the AQI grids (``US-*.grib2``),
forecasts, images and KML are not copied: they are derived from the values kept here.

The values are preliminary and unvalidated; certified values are in the AQS store
(:mod:`~planetary_datasets.providers.observations.epa_aqs`).

Layout. One store, ``bkr/obs/airnow.icechunk``, with two groups laid out like the AQS
store, each flat with three growing dimensions:

* ``observation`` -- one row per value: ``time`` (UTC), ``series_index`` and ``value``
  (float64, as published). ``daily`` also keeps ``date_local``,
  ``averaging_period_hours``, ``aqi`` and ``aqi_category``; its ``time`` is the local
  midnight starting ``date_local``, in UTC, using the site's offset (see
  ``gmt_offset_source``). Within a day, rows are ordered by series, then time.
* ``series`` -- one row per site, parameter, units and location: the AQS id, site name,
  data source (the reporting agency), coordinates, and the site-list details
  (elevation, UTC offset, country, state, county, agency, monitor type). Written when
  first seen, never changed; a site that moves starts a new series.
* ``day`` -- ``day_date``, ``day_start`` and ``day_count`` for each day written.

Partitions. A partition is one UTC day: its 24 hourly files go to ``hourly``, and the
daily file of that day's folder to ``daily``. A day is read once :data:`SETTLE` has
passed after it ends, and recorded in each group's ledger as ``YYYY-MM-DD``. A day with
no file of a kind (the archive has gaps) is recorded without rows.

Licence: US EPA AirNow data, public domain; see the AirNow data exchange guidelines.
"""

from __future__ import annotations

import csv
import io
import pathlib
import re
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

BASE_URL = "https://files.airnowtech.org/airnow"
STORE_PREFIX = "bkr/obs/airnow.icechunk"
FIRST_DAY = "2014-01-01"
#: Hourly files are rewritten for 48 hours; a day is read this long after it ends.
SETTLE = pd.Timedelta(hours=50)
#: Files read at once.
MAX_CONCURRENT = 8
GROUPS = ("hourly", "daily")

#: Site lists, most detailed first.
SITE_FILES = (
    "Monitoring_Site_Locations_V2.dat",
    "monitoring_site_locations.dat",
    "active-sites.dat",
    "historical-sites.dat",
)
DAILY_FILES = ("daily_data_v2.dat", "daily_data.dat")

STORE_ATTRS = {
    "title": "AirNow hourly and daily air-quality observations",
    "source": "https://files.airnowtech.org/airnow (HourlyData and daily_data files)",
    "institution": "US Environmental Protection Agency, AirNow",
    "license": "Public domain (US Government work)",
    "comment": (
        "Preliminary, unvalidated near-real-time values as AirNow published them. "
        "Certified US values are in EPA AQS."
    ),
}

_HOURLY_FIELDS = ("valid_date", "valid_time", "aqsid", "site_name", "gmt_offset",
                  "parameter", "units", "value", "data_source")  # fmt: skip
_DAILY_FIELDS = ("valid_date", "aqsid", "site_name", "parameter", "units", "value",
                 "averaging_period", "data_source", "aqi", "aqi_category", "latitude",
                 "longitude", "full_aqsid")  # fmt: skip
#: Positions of the kept columns in the headerless ``monitoring_site_locations.dat``.
_V1_SITE_FIELDS = {0: "aqsid", 1: "parameter", 6: "agency_name", 8: "latitude",
                   9: "longitude", 10: "elevation", 11: "gmt_offset_hours", 12: "country",
                   18: "state", 20: "county"}  # fmt: skip
_V2_SITE_FIELDS = {"StationID": "aqsid", "Parameter": "parameter", "AgencyName": "agency_name",
                   "Latitude": "latitude", "Longitude": "longitude", "Elevation": "elevation",
                   "GMTOffset": "gmt_offset_hours", "CountryFIPS": "country",
                   "StateAbbreviation": "state", "CountyName": "county",
                   "MonitorType": "monitor_type"}  # fmt: skip
_LEGACY_SITE = re.compile(
    r"^\s*(\w+),\s*(\d+),\s*(\d+),\s*(\d+),\s*(\d+),\s*(\d+),\s*(\d+),\s*'([^']*)',\s*(\S*)"
)
#: Per-site columns from the site lists.
SITE_COLUMNS = ("latitude", "longitude", "elevation", "gmt_offset_hours", "country", "state",
                "county", "agency_name", "monitor_type", "location_source")  # fmt: skip
_SITE_FLOATS = ("latitude", "longitude", "elevation", "gmt_offset_hours")

#: Per-observation columns of each group, after ``time`` and ``series_index``.
OBS_COLUMNS: Dict[str, tuple[str, ...]] = {
    "hourly": ("value",),
    "daily": ("value", "date_local", "averaging_period_hours", "aqi", "aqi_category"),
}
#: Columns that make a series distinct.
SERIES_KEY = ("aqsid", "parameter", "units", "latitude", "longitude")
#: Columns on ``series``.
SERIES_COLUMNS = ("series_key", "aqsid", "parameter", "units", "site_name", "data_source",
                  "latitude", "longitude", "elevation", "gmt_offset_hours",
                  "gmt_offset_source", "country", "state", "county", "agency_name",
                  "monitor_type", "location_source")  # fmt: skip
_SERIES_FLOATS = ("latitude", "longitude", "elevation", "gmt_offset_hours")

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "start of the averaging period, UTC"},
    "series_index": {"long_name": "row of this value's series on the series dimension"},
    "value": {"long_name": "value in the series' units, as published"},
    "date_local": {"long_name": "local (standard time) date of the daily value"},
    "averaging_period_hours": {"units": "hours", "long_name": "averaging period of the value"},
    "aqi": {"long_name": "air quality index of the value; NaN where not given"},
    "aqi_category": {
        "long_name": "AQI category: 0 good to 5 hazardous; -1 where not given",
    },
    "series_key": {"long_name": "the columns that make the series distinct, joined by |"},
    "aqsid": {"long_name": "AirNow site id (AQS id; 12 characters outside the US)"},
    "parameter": {"long_name": "AirNow parameter name, e.g. OZONE, PM2.5, OZONE-8HR"},
    "units": {"long_name": "units of value, as AirNow names them"},
    "site_name": {"long_name": "site name, as first published"},
    "data_source": {"long_name": "agency reporting the values"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "elevation": {"units": "m", "long_name": "site elevation, from the site list"},
    "gmt_offset_hours": {"units": "hours", "long_name": "UTC offset of the site's local time"},
    "gmt_offset_source": {
        "long_name": "where gmt_offset_hours came from: hourly, site_list or longitude",
    },
    "country": {"long_name": "country code, from the site list"},
    "state": {"long_name": "state abbreviation, from the site list"},
    "county": {"long_name": "county, from the site list"},
    "agency_name": {"long_name": "agency running the site, from the site list"},
    "monitor_type": {"long_name": "Permanent, Temporary or Mobile, from the V2 site list"},
    "location_source": {
        "long_name": "list that first placed the series at its position: a day's site "
        "file, daily (daily_data_v2), catalogue: plus a current site file, or empty when "
        "no list has the site",
    },
    "day_date": {"long_name": "UTC day of this write's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}


def day_url(day: pd.Timestamp, name: str) -> str:
    """A file in one day's folder."""
    return f"{BASE_URL}/{day:%Y}/{day:%Y%m%d}/{name}"


def hourly_names(day: pd.Timestamp) -> List[str]:
    """The 24 ``HourlyData`` files of a UTC day."""
    return [f"HourlyData_{day:%Y%m%d}{hour:02d}.dat" for hour in range(24)]


def settled(day: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether ``day``'s files are final: :data:`SETTLE` has passed since it ended."""
    now = naive_utc(now if now is not None else pd.Timestamp.now(tz="UTC"))
    return now >= naive_utc(day).normalize() + pd.Timedelta(1, "D") + SETTLE


def _decode(raw: bytes) -> str:
    """File text: UTF-8, or Latin-1 for the older files that are not."""
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return raw.decode("latin-1")


def _read_pipes(raw: bytes, names: tuple[str, ...]) -> pd.DataFrame:
    """A headerless ``|``-delimited file as strings, padded to ``names`` with ``""``."""
    if not raw.strip():
        return pd.DataFrame({name: pd.Series(dtype=object) for name in names})
    frame = pd.read_csv(
        io.StringIO(_decode(raw)),
        sep="|",
        header=None,
        names=list(names),
        dtype=str,
        keep_default_na=False,
        quoting=csv.QUOTE_NONE,
        index_col=False,
    )
    return frame.fillna("").apply(lambda c: c.str.strip())


def _numbers(column: pd.Series) -> np.ndarray:
    """A text column as float64; empty, unparseable and -999 are NaN."""
    values = pd.to_numeric(column, errors="coerce").to_numpy("float64")
    values[values == -999] = np.nan
    return values


def parse_hourly(raw: bytes) -> pd.DataFrame:
    """One ``HourlyData`` file: ``time``, the site and parameter columns and ``value``.

    Rows whose time or value cannot be read are dropped (and counted in the log).
    """
    frame = _read_pipes(raw, _HOURLY_FIELDS)
    out = pd.DataFrame(
        {
            "time": pd.to_datetime(
                frame["valid_date"] + " " + frame["valid_time"],
                format="%m/%d/%y %H:%M",
                errors="coerce",
            ),
            "aqsid": frame["aqsid"],
            "site_name": frame["site_name"],
            "gmt_offset_hours": pd.to_numeric(frame["gmt_offset"], errors="coerce"),
            "parameter": frame["parameter"],
            "units": frame["units"],
            "value": pd.to_numeric(frame["value"], errors="coerce").astype("float64"),
            "data_source": frame["data_source"],
        }
    )
    bad = out["time"].isna() | out["value"].isna() | (out["aqsid"] == "")
    if bad.any():
        logger.warning(f"airnow: dropped {int(bad.sum())} hourly row(s) without time or value")
        out = out[~bad]
    return out.reset_index(drop=True)


def parse_daily(raw: bytes) -> pd.DataFrame:
    """A ``daily_data`` or ``daily_data_v2`` file, one row per site, parameter and day.

    Returns:
        ``date_local``, the site and parameter columns, ``value``,
        ``averaging_period_hours``, ``aqi``, ``aqi_category`` (-1 where not given) and,
        from v2 only, ``latitude`` and ``longitude`` (NaN in v1).
    """
    frame = _read_pipes(raw, _DAILY_FIELDS)
    out = pd.DataFrame(
        {
            "date_local": pd.to_datetime(frame["valid_date"], format="%m/%d/%y", errors="coerce"),
            "aqsid": frame["aqsid"],
            "site_name": frame["site_name"],
            "parameter": frame["parameter"],
            "units": frame["units"],
            "value": pd.to_numeric(frame["value"], errors="coerce").astype("float64"),
            "averaging_period_hours": pd.to_numeric(frame["averaging_period"], errors="coerce"),
            "data_source": frame["data_source"],
            "aqi": _numbers(frame["aqi"]),
            "aqi_category": _numbers(frame["aqi_category"]),
            "latitude": _numbers(frame["latitude"]),
            "longitude": _numbers(frame["longitude"]),
        }
    )
    bad = out["date_local"].isna() | out["value"].isna() | (out["aqsid"] == "")
    if bad.any():
        logger.warning(f"airnow: dropped {int(bad.sum())} daily row(s) without date or value")
        out = out[~bad]
    out["averaging_period_hours"] = out["averaging_period_hours"].fillna(-1).astype("int16")
    out["aqi_category"] = np.nan_to_num(out["aqi_category"], nan=-1).astype("int8")
    _no_location(out)
    return out.reset_index(drop=True)


def _no_location(frame: pd.DataFrame) -> None:
    """Set a (0, 0) position, which the lists use for "unknown", to NaN in place."""
    zero = (frame["latitude"] == 0) & (frame["longitude"] == 0)
    frame.loc[zero, ["latitude", "longitude"]] = np.nan


def _site_frame(frame: pd.DataFrame, source: str) -> pd.DataFrame:
    """Site rows indexed by ``aqsid`` with :data:`SITE_COLUMNS`, one row per site."""
    out = pd.DataFrame(index=pd.Index(frame["aqsid"].astype(str).str.strip(), name="aqsid"))
    for name in SITE_COLUMNS:
        if name == "location_source":
            out[name] = source
        elif name not in frame:
            out[name] = np.nan if name in _SITE_FLOATS else ""
        elif name in _SITE_FLOATS:
            out[name] = pd.to_numeric(frame[name], errors="coerce").to_numpy("float64")
        else:
            out[name] = frame[name].fillna("").astype(str).str.strip().to_numpy()
    _no_location(out)
    out = out[out.index != ""]
    # A site has a row per parameter; the first with a position stands for it.
    out = out.sort_values("latitude", na_position="last", kind="stable")
    return out[~out.index.duplicated(keep="first")]


def parse_sites(raw: bytes, name: str, source: str | None = None) -> pd.DataFrame:
    """One of :data:`SITE_FILES` as a site table; see :func:`_site_frame`.

    Args:
        raw: The file.
        name: Its file name, which says its format.
        source: Recorded in ``location_source``; defaults to ``name``.
    """
    source = source or name
    if name.lower() == "monitoring_site_locations_v2.dat":
        frame = pd.read_csv(
            io.StringIO(_decode(raw)), sep="|", dtype=str, keep_default_na=False,
            quoting=csv.QUOTE_NONE, index_col=False,
        )  # fmt: skip
        return _site_frame(frame.rename(columns=_V2_SITE_FIELDS), source)
    if name == "monitoring_site_locations.dat":
        frame = pd.read_csv(
            io.StringIO(_decode(raw)), sep="|", header=None, dtype=str,
            keep_default_na=False, quoting=csv.QUOTE_NONE, index_col=False,
        )  # fmt: skip
        if len(frame) and frame.iloc[0, 0].strip().upper() == "AQSID":
            frame = frame.iloc[1:]
        frame = frame[[c for c in _V1_SITE_FIELDS if c in frame]].rename(columns=_V1_SITE_FIELDS)
        return _site_frame(frame, source)
    rows = []
    for line in _decode(raw).splitlines():
        match = _LEGACY_SITE.match(line)
        if not match:
            continue
        aqsid, *dms, _site_name, agency = match.groups()
        lat_d, lat_m, lat_s, lon_d, lon_m, lon_s = (float(v) for v in dms)
        rows.append(
            {
                "aqsid": aqsid,
                "latitude": lat_d + lat_m / 60 + lat_s / 3600,
                # The legacy lists give degrees west without a sign.
                "longitude": -(lon_d + lon_m / 60 + lon_s / 3600),
                "agency_name": agency,
            }
        )
    return _site_frame(pd.DataFrame(rows, columns=["aqsid", "latitude", "longitude",
                                                   "agency_name"]), source)  # fmt: skip


def merge_sites(tables: Iterable[pd.DataFrame]) -> pd.DataFrame:
    """Site tables combined, each site taken from the first table that places it."""
    tables = [t[t["latitude"].notna()] for t in tables]
    if not tables:
        return _site_frame(pd.DataFrame({"aqsid": []}), "")
    out = pd.concat(tables)
    return out[~out.index.duplicated(keep="first")]


def locate(rows: pd.DataFrame, sites: pd.DataFrame) -> pd.DataFrame:
    """``rows`` with the :data:`SITE_COLUMNS` of each row's site.

    A value the row already has is kept: a ``daily_data_v2`` position (with
    ``location_source`` set to ``daily``) or an hourly row's UTC offset. A site no list
    places has NaN coordinates and an empty ``location_source``.
    """
    meta = sites.reindex(rows["aqsid"].to_numpy())
    out = rows.copy()
    own = out["latitude"].notna().to_numpy() if "latitude" in out else np.zeros(len(out), bool)
    for name in SITE_COLUMNS:
        listed = meta[name].to_numpy()
        if name in ("latitude", "longitude"):
            mine = out[name].to_numpy("float64") if name in out else np.full(len(out), np.nan)
            out[name] = np.where(own, mine, listed.astype("float64"))
        elif name == "location_source":
            listed = pd.Series(listed).fillna("").to_numpy(object)
            out[name] = np.where(own, "daily", listed)
        elif name in _SITE_FLOATS:
            listed = listed.astype("float64")
            out[name] = (
                out[name].fillna(pd.Series(listed, index=out.index)) if name in out else listed
            )
        else:
            out[name] = pd.Series(listed).fillna("").astype(str).to_numpy(object)
    return out


def daily_offsets(daily: pd.DataFrame, hourly: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    """Each daily row's UTC offset in hours, and where it came from.

    The offset the site's hourly rows of the same day give; else the site list's; else
    the longitude's nominal offset, ``round(longitude / 15)``; else 0.
    """
    if len(hourly):
        by_site = hourly.groupby("aqsid")["gmt_offset_hours"].agg(
            lambda s: s.mode().iloc[0] if s.notna().any() else np.nan
        )
    else:
        by_site = pd.Series(dtype="float64")
    from_hourly = by_site.reindex(daily["aqsid"].to_numpy()).to_numpy("float64")
    from_list = daily["gmt_offset_hours"].to_numpy("float64")
    from_lon = np.round(daily["longitude"].to_numpy("float64") / 15.0)
    offset = np.where(
        ~np.isnan(from_hourly),
        from_hourly,
        np.where(~np.isnan(from_list), from_list, np.nan_to_num(from_lon, nan=0.0)),
    )
    source = np.where(
        ~np.isnan(from_hourly),
        "hourly",
        np.where(~np.isnan(from_list), "site_list", "longitude"),
    )
    return offset, source


def series_keys(rows: pd.DataFrame) -> pd.Series:
    """The :data:`SERIES_KEY` columns of each row, joined into one string by ``|``."""
    parts = [
        rows[name].map(repr) if name in ("latitude", "longitude") else rows[name].astype(str)
        for name in SERIES_KEY
    ]
    key = parts[0]
    for part in parts[1:]:
        key = key + "|" + part
    return key


def series_table(rows: pd.DataFrame) -> tuple[pd.DataFrame, np.ndarray]:
    """The distinct series of ``rows``, and each row's position in that table."""
    codes = rows.groupby(list(SERIES_KEY), sort=False, dropna=False).ngroup().to_numpy()
    _, first = np.unique(codes, return_index=True)
    table = rows.iloc[first].copy()
    table["series_key"] = series_keys(table).to_numpy()
    out = {}
    for name in SERIES_COLUMNS:
        if name in _SERIES_FLOATS:
            out[name] = table[name].to_numpy("float64")
        else:
            out[name] = table[name].astype(str).replace("nan", "").to_numpy(object)
    return pd.DataFrame(out), codes


def to_dataset(
    rows: pd.DataFrame, group: str, stored_keys: np.ndarray, start: int, first_write: bool
) -> xr.Dataset:
    """One day's rows of a group in the store's layout.

    Args:
        rows: Located rows (:func:`locate`) with ``time`` and the group's columns.
        group: ``hourly`` or ``daily``.
        stored_keys: ``series_key`` as stored in the group, in order.
        start: The group's length on ``observation``, where these rows will begin.
        first_write: Whether the group is new, so its attributes are set.

    Returns:
        Variables on ``observation``, on ``series`` (new series only) and on ``day``.
    """
    known = pd.Index(stored_keys)
    table, codes = series_table(rows)
    new = table[~table["series_key"].isin(known)]
    index = known.append(pd.Index(new["series_key"]))
    if not index.is_unique:
        raise ValueError(f"airnow: duplicate series keys in the {group} series table")
    series_index = index.get_indexer(table["series_key"]).astype("int32")[codes]
    times = rows["time"].to_numpy("datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    order = np.lexsort((times, series_index, days))
    day_dates, day_first, day_counts = np.unique(days[order], return_index=True,
                                                 return_counts=True)  # fmt: skip
    obs = "observation"
    data = {"time": (obs, times[order]), "series_index": (obs, series_index[order])}
    for name in OBS_COLUMNS[group]:
        data[name] = (obs, rows[name].to_numpy()[order])
    for name in SERIES_COLUMNS:
        data[name] = ("series", new[name].to_numpy())
    data["day_date"] = ("day", day_dates)
    data["day_start"] = ("day", (start + day_first).astype("int64"))
    data["day_count"] = ("day", day_counts.astype("int64"))
    ds = xr.Dataset(data)
    if first_write:
        ds.attrs.update(STORE_ATTRS)
        ds.attrs["group"] = group
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    return ds


def _stored(repo: icechunk.Repository, group: str) -> tuple[np.ndarray, int, bool]:
    """The group's ``series_key``, its length on ``observation`` and whether it exists."""
    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return np.array([], dtype=object), 0, False
    if "series_key" not in node:
        return np.array([], dtype=object), 0, False
    return np.asarray(node["series_key"][:], dtype=object), int(node["time"].shape[0]), True


def _table_dataset(frame: pd.DataFrame, dim: str) -> dict:
    """A frame's columns as variables on ``dim``, prefixed by it."""
    out = {}
    for name in frame.columns:
        column = frame[name]
        values = (
            column.to_numpy()
            if column.dtype.kind in "fiubM"
            else column.astype(str).to_numpy(object)
        )
        out[f"{dim}__{name}"] = (dim, values)
    return out


def _frame(ds: xr.Dataset, dim: str) -> pd.DataFrame:
    """The frame :func:`_table_dataset` stored on ``dim``."""
    prefix = f"{dim}__"
    return pd.DataFrame(
        {name[len(prefix) :]: ds[name].values for name in ds.data_vars if name.startswith(prefix)}
    )


class AirNowProvider(BaseProvider):
    """One UTC day of AirNow files into ``bkr/obs/airnow.icechunk``."""

    name = "airnow"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names given here.
    names_in_writer = True

    def __init__(self, config=None):
        """A provider that reads the current site lists on first use."""
        super().__init__(config=config)
        self._catalogue: pd.DataFrame | None = None

    def catalogue(self) -> pd.DataFrame:
        """The current site lists (``airnow/today``), read once per provider."""
        if self._catalogue is None:
            tables = []
            for name in SITE_FILES[:2]:
                raw = read_bytes(f"{BASE_URL}/today/{name}", retries=5, backoff=5.0)
                if raw is None:
                    logger.warning(f"{self.name}: no current {name}")
                    continue
                tables.append(parse_sites(raw, name, source=f"catalogue:{name}"))
            self._catalogue = merge_sites(tables)
        return self._catalogue

    def _done(self) -> Dict[str, set[str]]:
        repo = self.get_icechunk_repo()
        return {group: multidim.ledger(repo, group) for group in GROUPS}

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Days not yet in both groups' ledgers."""
        done = self._done()
        return [
            it for it in desired if any(f"{naive_utc(it):%Y-%m-%d}" not in done[g] for g in GROUPS)
        ]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The URLs to read for the day's groups not yet written, once it has settled.

        Nothing is downloaded here: :meth:`process` reads the files, and a URL that does
        not exist (an hour missing from the archive) is skipped there.
        """
        day = naive_utc(it).normalize()
        if day < pd.Timestamp(FIRST_DAY):
            return []
        if not settled(day):
            logger.debug(f"{self.name}: {day:%Y-%m-%d} has not settled yet")
            return []
        done = self._done()
        todo = [g for g in GROUPS if f"{day:%Y-%m-%d}" not in done[g]]
        names = list(SITE_FILES)
        if "hourly" in todo:
            names += hourly_names(day)
        if "daily" in todo:
            names += list(DAILY_FILES)
        return [day_url(day, name) for name in names] if todo else []

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The day's located hourly and daily rows, on ``hourly`` and ``daily``.

        Raises:
            RuntimeError: A file could not be read for a reason other than its absence.
        """
        day = naive_utc(it).normalize()
        names = [url.rsplit("/", 1)[-1] for url in input_files]
        with ThreadPoolExecutor(MAX_CONCURRENT) as pool:
            blobs = dict(
                zip(names, pool.map(lambda u: read_bytes(u, retries=5, backoff=5.0), input_files))
            )
        site_tables = [
            parse_sites(blobs[name], name) for name in SITE_FILES if blobs.get(name) is not None
        ]
        sites = merge_sites([*site_tables, self.catalogue()])

        hours = [name for name in names if name.startswith("HourlyData_")]
        present = [name for name in hours if blobs.get(name) is not None]
        if len(present) < len(hours):
            logger.warning(
                f"{self.name}: {len(hours) - len(present)} of {len(hours)} hourly file(s) "
                f"missing for {day:%Y-%m-%d}"
            )
        hourly = pd.concat(
            [parse_hourly(blobs[name]) for name in present] or [parse_hourly(b"")],
            ignore_index=True,
        )
        outside = hourly["time"].dt.normalize() != day
        if outside.any():
            logger.warning(
                f"{self.name}: dropped {int(outside.sum())} hourly row(s) not on {day:%F}"
            )
            hourly = hourly[~outside]
        hourly = locate(hourly, sites)
        hourly["gmt_offset_source"] = np.where(hourly["gmt_offset_hours"].notna(), "hourly", "")

        daily_name = next((n for n in DAILY_FILES if blobs.get(n) is not None), "")
        data = {}
        if daily_name:
            daily = parse_daily(blobs[daily_name])
            other = daily["date_local"] != day
            if other.any():
                logger.warning(
                    f"{self.name}: dropped {int(other.sum())} {daily_name} row(s) not for {day:%F}"
                )
                daily = daily[~other]
            daily = locate(daily, sites)
            offset, source = daily_offsets(daily, hourly)
            daily["gmt_offset_hours"] = offset
            daily["gmt_offset_source"] = source
            # Local midnight is UTC midnight minus the offset (UTC-5 midnight is 05Z).
            daily["time"] = daily["date_local"] - pd.to_timedelta(offset, unit="h")
            data.update(_table_dataset(daily.reset_index(drop=True), "daily"))
        hourly["gmt_offset_hours"] = hourly["gmt_offset_hours"].astype("float64")
        data.update(_table_dataset(hourly.reset_index(drop=True), "hourly"))
        ds = xr.Dataset(data)
        ds.attrs["airnow_day"] = f"{day:%Y-%m-%d}"
        ds.attrs["airnow_groups"] = [
            g
            for g in GROUPS
            if (g == "hourly" and hours) or (g == "daily" and DAILY_FILES[0] in names)
        ]
        ds.attrs["airnow_daily_file"] = daily_name
        logger.info(
            f"{self.name}: {len(hourly)} hourly row(s) from {len(present)} file(s) and "
            f"{ds.sizes.get('daily', 0)} daily row(s) from {daily_name or 'no file'}, {day:%F}"
        )
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append each group's rows with its ledger entry; record a group with no rows.

        Returns:
            True if any rows were written.
        """
        day = processed.attrs["airnow_day"]
        written = False
        for group in processed.attrs["airnow_groups"]:
            rows = _frame(processed, group)
            if rows.empty:
                logger.warning(f"{self.name}: no {group} rows for {day}; recorded as empty")
                multidim.mark_written(repo, day, label=self.name, group=group)
                continue
            stored_keys, start, exists = _stored(repo, group)
            ds = to_dataset(rows, group, stored_keys, start, not exists)
            written |= multidim.append_partition(
                repo, ds, day, label=self.name, group=group, keep_dtypes=("value",)
            )
        return written


def open_airnow(
    start,
    end,
    group: str = "hourly",
    parameter: str | Iterable[str] | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Values between two times, with their series' attributes, as one table.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        group: ``hourly`` or ``daily``.
        parameter: Keep only these AirNow parameters (``"PM2.5"``, ``["OZONE", "NO2"]``).
        bbox: Keep only series inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, the group's value columns and the
        series' attributes, ordered by time.
    """
    if group not in GROUPS:
        raise ValueError(f"group must be one of {sorted(GROUPS)}, not {group!r}")
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    node = zarr.open_group(session.store, path=group, mode="r")
    store = xr.open_zarr(session.store, group=group, consolidated=False)
    days = store["day_date"].values
    # A daily row's UTC time can fall a day before its day's index entry.
    first_day = np.datetime64(start.floor("D") - pd.Timedelta(1, "D"), "ns")
    wanted = (days >= first_day) & (days < np.datetime64(end, "ns"))
    first = np.asarray(node["day_start"][:])[wanted]
    count = np.asarray(node["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    obs = store[["time", "series_index", *OBS_COLUMNS[group]]]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    series = store[[c for c in SERIES_COLUMNS if c != "series_key"]].load()
    index = obs["series_index"].values.astype("int64")
    if parameter is not None:
        names = [parameter] if isinstance(parameter, str) else list(parameter)
        keep &= np.isin(series["parameter"].values[index], names)
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = series["latitude"].values[index], series["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = series.isel(series=obs["series_index"].values.astype("int64")).rename(
        series="observation"
    )
    out = xr.merge([obs.drop_vars("series_index"), attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "AirNowProvider",
    "FIRST_DAY",
    "STORE_PREFIX",
    "day_url",
    "hourly_names",
    "open_airnow",
    "parse_daily",
    "parse_hourly",
    "parse_sites",
    "settled",
]
