"""US EPA Air Quality System (AQS) monitor data, from the pre-generated AirData files.

The EPA publishes every monitor's data from AQS as one zipped CSV per file kind and year
at https://aqs.epa.gov/aqsweb/airdata/download_files.html, 1980 onwards, no key needed::

    https://aqs.epa.gov/aqsweb/airdata/<kind>_<YYYY>.zip

``file_list.csv`` beside them lists every file with its rows, size and creation date. The
files are all regenerated together, about twice a year; the year in progress is partial
and earlier years change until the data are certified (by 1 May of the next year).

OpenAQ (:mod:`~planetary_datasets.providers.observations.openaq`) already carries the
US monitors' hourly PM2.5, PM10 and gases from 2016, as AirNow publishes them. This store
adds what it lacks: the history back to 1980, the certified values, PM2.5 speciation,
the meteorology measured at the monitors, and each value's AQS qualifier, method,
detection limit and uncertainty. The kinds written are :data:`HOURLY_KINDS` and
:data:`DAILY_KINDS`; others (``HAPS``, ``VOCS``, ``LEAD``, ``PM10SPEC``, the 8-hour CO and
ozone files and the AQI summaries) are published too and can be added to those lists.

Layout. One store, ``bkr/obs/epa_aqs.icechunk``, with two groups whose columns differ:

* ``hourly`` -- the hourly files. ``time`` is the start of the hour in UTC (the files'
  ``Date GMT``/``Time GMT``), and each value keeps ``mdl``, ``uncertainty`` and
  ``qualifier``.
* ``daily`` -- the daily speciation file (``daily_SPEC``: CSN and IMPROVE filters). It
  gives a local date only, so ``time`` is local midnight converted to UTC with the site's
  ``GMT Offset`` from ``aqs_sites.zip`` (or, for a site not listed there, the offset of
  its longitude, recorded in ``gmt_offset_source``); ``date_local`` keeps the date as
  published. Each row also keeps ``event_type``, ``observation_count``,
  ``observation_percent``, ``first_max_value``, ``first_max_hour`` and ``aqi``.

Each group is flat, like the OpenAQ store, with three growing dimensions:

* ``observation`` -- one row per value: ``time``, ``series_index`` (row on ``series``),
  ``value`` and the columns above. Within one write, rows are ordered by UTC day, then
  series, then time.
* ``series`` -- one row per monitor, method and unit: the AQS site id
  (``SS-CCC-NNNN``), parameter code and name, POC, units, method code, name and type,
  sample duration, pollutant standard, position and datum, the state and county, and from
  the site table the elevation, local site name, land use, setting and GMT offset. A row
  is written when first seen and never changed; a monitor that moves or changes method
  starts a new row.
* ``day`` -- one row per UTC day of each write: ``day_date``, ``day_start`` and
  ``day_count``. Each file kind of a year is its own write, so a day has a row per kind;
  :func:`open_epa_aqs` reads the rows of every one of them.

Values are written exactly as published (float64 parsed with round-trip precision, then
narrowed only where that is lossless).

Partitions and bookkeeping. A partition is a calendar year. Its files are read once they
are final: when ``file_list.csv`` dates them on or after :data:`SETTLE_MONTH`/
:data:`SETTLE_DAY` of the next year, a month after the certification deadline. Each kind
of the year is one commit, recorded in its group's ledger as ``<year>/<kind>`` together
with its rows, so a run that stops part-way resumes at the next kind and a re-run is a
no-op. A kind whose file has no rows is not recorded; :meth:`EPAAQSProvider.missing_timesteps`
reads ``file_list.csv`` to know which kinds a year has. A year is not re-read when the
EPA regenerates its files later.

Licence: US EPA data, public domain. The EPA advises on the PM2.5 (88101) values of the
pre-generated files: see ``Data_Advisory_PM25_88101_Pregen_Files.pdf`` beside them.
"""

from __future__ import annotations

import io
import pathlib
import time
import zipfile
from typing import Dict, Iterable, List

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
from planetary_datasets.memory import memory_guard
from planetary_datasets.providers.observations._points import naive_utc

BASE_URL = "https://aqs.epa.gov/aqsweb/airdata"
FILE_LIST_URL = f"{BASE_URL}/file_list.csv"
SITES_URL = f"{BASE_URL}/aqs_sites.zip"
STORE_PREFIX = "bkr/obs/epa_aqs.icechunk"
FIRST_YEAR = 1980
#: A year's files are final once regenerated on or after this day of the next year: a
#: month after the 1 May certification deadline.
SETTLE_MONTH = 6
SETTLE_DAY = 1

#: Hourly files written, by kind: criteria gases, PM, continuous speciation and met.
HOURLY_KINDS: tuple[str, ...] = (
    "44201",  # ozone
    "42401",  # SO2
    "42101",  # CO
    "42602",  # NO2
    "NONOxNOy",
    "88101",  # PM2.5 FRM/FEM
    "88502",  # PM2.5 non-FRM
    "81102",  # PM10
    "86101",  # PM10-2.5
    "SPEC",  # continuous PM2.5 speciation (sulfate, nitrate, black carbon, ...)
    "WIND",
    "TEMP",
    "PRESS",
    "RH_DP",
)
#: Daily files written, by kind: PM2.5 speciation filters (CSN and IMPROVE).
DAILY_KINDS: tuple[str, ...] = ("SPEC",)
GROUPS: Dict[str, tuple[str, ...]] = {"hourly": HOURLY_KINDS, "daily": DAILY_KINDS}

STORE_ATTRS = {
    "title": "US EPA Air Quality System (AQS) monitor data",
    "source": f"{BASE_URL}/download_files.html (pre-generated AirData files)",
    "institution": "US Environmental Protection Agency",
    "license": "Public domain (US Government work)",
    "comment": (
        "Certified AQS data as of each file's generation. The EPA has an advisory on the "
        f"PM2.5 (88101) values of these files: {BASE_URL}/"
        "Data_Advisory_PM25_88101_Pregen_Files.pdf"
    ),
}

#: CSV columns read, and the names they are kept under.
_HOURLY_COLUMNS = {
    "State Code": "state_code",
    "County Code": "county_code",
    "Site Num": "site_num",
    "Parameter Code": "parameter_code",
    "POC": "poc",
    "Latitude": "latitude",
    "Longitude": "longitude",
    "Datum": "datum",
    "Parameter Name": "parameter_name",
    "Date GMT": "date_gmt",
    "Time GMT": "time_gmt",
    "Sample Measurement": "value",
    "Units of Measure": "units",
    "MDL": "mdl",
    "Uncertainty": "uncertainty",
    "Qualifier": "qualifier",
    "Method Type": "method_type",
    "Method Code": "method_code",
    "Method Name": "method_name",
    "State Name": "state_name",
    "County Name": "county_name",
}
_DAILY_COLUMNS = {
    "State Code": "state_code",
    "County Code": "county_code",
    "Site Num": "site_num",
    "Parameter Code": "parameter_code",
    "POC": "poc",
    "Latitude": "latitude",
    "Longitude": "longitude",
    "Datum": "datum",
    "Parameter Name": "parameter_name",
    "Sample Duration": "sample_duration",
    "Pollutant Standard": "pollutant_standard",
    "Date Local": "date_local",
    "Units of Measure": "units",
    "Event Type": "event_type",
    "Observation Count": "observation_count",
    "Observation Percent": "observation_percent",
    "Arithmetic Mean": "value",
    "1st Max Value": "first_max_value",
    "1st Max Hour": "first_max_hour",
    "AQI": "aqi",
    "Method Code": "method_code",
    "Method Name": "method_name",
    "State Name": "state_name",
    "County Name": "county_name",
}
_FLOATS = ("latitude", "longitude", "value", "mdl", "uncertainty", "observation_percent",
           "first_max_value", "aqi")  # fmt: skip
_INTS = ("observation_count", "first_max_hour")

#: Per-observation columns of each group, after ``time`` and ``series_index``.
OBS_COLUMNS: Dict[str, tuple[str, ...]] = {
    "hourly": ("value", "mdl", "uncertainty", "qualifier"),
    "daily": (
        "value",
        "date_local",
        "event_type",
        "observation_count",
        "observation_percent",
        "first_max_value",
        "first_max_hour",
        "aqi",
    ),  # fmt: skip
}
#: Columns that make a series distinct.
SERIES_KEY = ("site_id", "parameter_code", "poc", "units", "method_code", "sample_duration",
              "pollutant_standard", "latitude", "longitude", "datum")  # fmt: skip
#: Columns on ``series``.
SERIES_COLUMNS = ("series_key", "site_id", "parameter_code", "parameter_name", "poc", "units",
                  "method_code", "method_name", "method_type", "sample_duration",
                  "pollutant_standard", "latitude", "longitude", "datum", "state_name",
                  "county_name", "elevation", "local_site_name", "land_use",
                  "location_setting", "gmt_offset_hours", "gmt_offset_source")  # fmt: skip
_SERIES_FLOATS = ("latitude", "longitude", "elevation", "gmt_offset_hours")
_SERIES_INTS = {"parameter_code": "int32", "poc": "int16"}

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "start of the sample, UTC"},
    "series_index": {"long_name": "row of this value's series on the series dimension"},
    "value": {
        "long_name": "sample measurement (hourly) or arithmetic mean (daily), in the series' units"
    },
    "mdl": {"long_name": "method detection limit, in the series' units"},
    "uncertainty": {"long_name": "total measurement uncertainty, in the series' units"},
    "qualifier": {"long_name": "AQS qualifier codes of the value; empty if none"},
    "date_local": {"long_name": "local date of the sample, as published"},
    "event_type": {
        "long_name": "AQS exceptional event treatment: None, Included or Excluded",
    },
    "observation_count": {
        "long_name": "number of observations in the daily value; -1 where not given"
    },
    "observation_percent": {"units": "%", "long_name": "percent of scheduled observations"},
    "first_max_value": {"long_name": "highest value of the day, in the series' units"},
    "first_max_hour": {
        "long_name": "local hour of the highest value of the day; -1 where not given"
    },
    "aqi": {"long_name": "air quality index of the day, where defined"},
    "series_key": {"long_name": "the columns that make the series distinct, joined by |"},
    "site_id": {"long_name": "AQS site id, state-county-site"},
    "parameter_code": {"long_name": "AQS parameter code"},
    "parameter_name": {"long_name": "AQS parameter name"},
    "poc": {"long_name": "parameter occurrence code (instrument number at the site)"},
    "units": {"long_name": "units of value, mdl and uncertainty, as AQS names them"},
    "method_code": {"long_name": "AQS method code"},
    "method_name": {"long_name": "AQS method name"},
    "method_type": {"long_name": "FRM, FEM or Non-FRM (hourly files only)"},
    "sample_duration": {"long_name": "AQS sample duration"},
    "pollutant_standard": {"long_name": "standard the daily value is summarised for"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "datum": {"long_name": "datum of latitude and longitude"},
    "state_name": {"long_name": "state"},
    "county_name": {"long_name": "county"},
    "elevation": {"units": "m", "long_name": "site elevation, from aqs_sites"},
    "local_site_name": {"long_name": "site name, from aqs_sites"},
    "land_use": {"long_name": "land use around the site, from aqs_sites"},
    "location_setting": {"long_name": "urban, suburban or rural, from aqs_sites"},
    "gmt_offset_hours": {
        "units": "hours",
        "long_name": "standard-time UTC offset of the site, used for daily times",
    },
    "gmt_offset_source": {
        "long_name": "where gmt_offset_hours came from: aqs_sites, or longitude when the "
        "site is not in aqs_sites",
    },
    "day_date": {"long_name": "UTC day of this write's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}


def file_name(kind: str, group: str, year: int) -> str:
    """The AirData file of one kind, group and year, e.g. ``hourly_44201_2024.zip``."""
    return f"{group}_{kind}_{year}.zip"


def file_url(kind: str, group: str, year: int) -> str:
    """Where :func:`file_name` is published."""
    return f"{BASE_URL}/{file_name(kind, group, year)}"


def partition_key(year: int, kind: str) -> str:
    """The ledger entry of one kind of one year in its group."""
    return f"{year}/{kind}"


def parse_file_list(raw: bytes) -> pd.DataFrame:
    """``file_list.csv`` as a frame indexed by file name, with ``rows`` and ``created``."""
    frame = pd.read_csv(io.BytesIO(raw), dtype=str, keep_default_na=False)
    frame.columns = [c.strip().lower() for c in frame.columns]
    return pd.DataFrame(
        {
            "rows": pd.to_numeric(frame["rows"], errors="coerce").fillna(0).astype("int64"),
            "created": pd.to_datetime(frame["created"], errors="coerce"),
        }
    ).set_index(frame["filename"].str.strip())


def settled(year: int, created: pd.Timestamp) -> bool:
    """Whether files generated at ``created`` hold the certified data of ``year``."""
    return pd.notna(created) and created >= pd.Timestamp(year + 1, SETTLE_MONTH, SETTLE_DAY)


def year_files(files: pd.DataFrame, year: int) -> List[tuple[str, str]]:
    """``(group, kind)`` of every file of ``year`` written here that has rows."""
    out = []
    for group, kinds in GROUPS.items():
        for kind in kinds:
            name = file_name(kind, group, year)
            if name in files.index and files.loc[name, "rows"] > 0:
                out.append((group, kind))
    return out


def parse_sites(raw: bytes) -> pd.DataFrame:
    """``aqs_sites.zip`` as a frame indexed by site id, with the columns kept per series."""
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        name = next(n for n in archive.namelist() if n.lower().endswith(".csv"))
        frame = pd.read_csv(archive.open(name), dtype=str, keep_default_na=False)
    site_id = site_ids(frame["State Code"], frame["County Code"], frame["Site Number"])
    out = pd.DataFrame(
        {
            "elevation": pd.to_numeric(frame["Elevation"], errors="coerce"),
            "local_site_name": frame["Local Site Name"],
            "land_use": frame["Land Use"],
            "location_setting": frame["Location Setting"],
            "gmt_offset_hours": pd.to_numeric(frame["GMT Offset"], errors="coerce"),
        }
    )
    out.index = pd.Index(site_id, name="site_id")
    return out[~out.index.duplicated(keep="first")]


def site_ids(state: pd.Series, county: pd.Series, site: pd.Series) -> pd.Series:
    """``SS-CCC-NNNN`` site ids from the three code columns."""
    return (
        state.astype(str).str.strip().str.zfill(2)
        + "-"
        + county.astype(str).str.strip().str.zfill(3)
        + "-"
        + site.astype(str).str.strip().str.zfill(4)
    )


def read_csv(source, group: str) -> pd.DataFrame:
    """One AirData CSV (or the zip holding it) with typed columns, named as stored.

    Strings are kept as categories, numbers are parsed with round-trip precision, so
    ``float(text)`` is what is stored, and an empty number is NaN.
    """
    columns = _HOURLY_COLUMNS if group == "hourly" else _DAILY_COLUMNS
    if isinstance(source, (str, pathlib.Path)) and str(source).endswith(".zip"):
        with zipfile.ZipFile(source) as archive:
            name = next(n for n in archive.namelist() if n.lower().endswith(".csv"))
            with archive.open(name) as handle:
                return read_csv(handle, group)
    numeric = set(_FLOATS) | set(_INTS)
    frame = pd.read_csv(
        source,
        usecols=list(columns),
        dtype={c: ("float64" if n in numeric else "category") for c, n in columns.items()},
        keep_default_na=False,
        na_values={c: [""] for c, n in columns.items() if n in numeric},
        float_precision="round_trip",
    )
    return frame.rename(columns=columns)


def _text(column: pd.Series) -> pd.Series:
    """A category or string column as plain strings, empty where missing."""
    return column.astype(str).replace("nan", "").str.strip()


def _categories(column: pd.Series) -> tuple[np.ndarray, pd.Series]:
    """A column's codes (-1 where missing) and its distinct values as stripped strings."""
    category = column.astype("category")
    return category.cat.codes.to_numpy(), _text(pd.Series(category.cat.categories))


def _by_category(column: pd.Series, convert) -> np.ndarray:
    """``convert`` applied to a column's distinct values only, then spread to every row.

    The AirData columns repeat a few thousand distinct values across millions of rows.
    """
    codes, values = _categories(column)
    converted = np.asarray(convert(values))
    missing = np.asarray(convert(pd.Series([""])))
    return np.concatenate([converted, missing])[codes]


def to_rows(frame: pd.DataFrame, group: str, sites: pd.DataFrame) -> pd.DataFrame:
    """Typed rows of :func:`read_csv`, with ``time``, ``site_id`` and the series columns.

    Rows without a time or parameter are dropped (and counted in the log).
    """
    out = pd.DataFrame(index=frame.index)
    parts = [_categories(frame[c]) for c in ("state_code", "county_code", "site_num")]
    triples = pd.MultiIndex.from_arrays([codes for codes, _ in parts])
    codes, uniques = pd.factorize(triples)
    distinct = site_ids(
        *(
            values.reindex(uniques.get_level_values(i)).fillna("").reset_index(drop=True)
            for i, (_, values) in enumerate(parts)
        )
    )
    out["site_id"] = pd.Categorical(np.asarray(distinct, dtype=object)[codes])
    for name in ("parameter_name", "units", "method_code", "method_name", "datum",
                 "state_name", "county_name"):  # fmt: skip
        out[name] = frame[name]
    for name in ("parameter_code", "poc"):
        out[name] = _by_category(
            frame[name], lambda v: pd.to_numeric(v, errors="coerce").to_numpy("float64")
        )
    out["latitude"] = frame["latitude"].to_numpy("float64")
    out["longitude"] = frame["longitude"].to_numpy("float64")
    out["value"] = frame["value"].to_numpy("float64")
    if group == "hourly":
        out["method_type"] = frame["method_type"]
        out["sample_duration"] = "1 HOUR"
        out["pollutant_standard"] = ""
        day = _by_category(
            frame["date_gmt"],
            lambda v: pd.to_datetime(v, format="%Y-%m-%d", errors="coerce").to_numpy("M8[ns]"),
        )
        clock = _by_category(
            frame["time_gmt"],
            lambda v: pd.to_timedelta(v + ":00", errors="coerce").to_numpy("m8[ns]"),
        )
        out["time"] = day + clock
        out["mdl"] = frame["mdl"].to_numpy("float64")
        out["uncertainty"] = frame["uncertainty"].to_numpy("float64")
        out["qualifier"] = frame["qualifier"]
    else:
        out["method_type"] = ""
        out["sample_duration"] = frame["sample_duration"]
        out["pollutant_standard"] = frame["pollutant_standard"]
        date = pd.Series(
            _by_category(
                frame["date_local"],
                lambda v: pd.to_datetime(v, format="%Y-%m-%d", errors="coerce").to_numpy("M8[ns]"),
            ),
            index=frame.index,
        )
        out["date_local"] = date
        offset, source = gmt_offsets(out["site_id"], out["longitude"], sites)
        out["gmt_offset_hours"] = offset
        out["gmt_offset_source"] = source
        # Local midnight is UTC midnight minus the offset (UTC-5 midnight is 05Z).
        out["time"] = date - pd.to_timedelta(offset, unit="h")
        for name in ("observation_percent", "first_max_value", "aqi"):
            out[name] = frame[name].to_numpy("float64")
        for name in _INTS:
            out[name] = frame[name].fillna(-1).astype("int32")
        out["event_type"] = frame["event_type"]
    bad = out["time"].isna() | out["parameter_code"].isna() | out["poc"].isna()
    if bad.any():
        logger.warning(f"epa_aqs: dropped {int(bad.sum())} {group} row(s) without time or id")
        out = out[~bad]
    out["parameter_code"] = out["parameter_code"].astype("int32")
    out["poc"] = out["poc"].astype("int16")
    out["time"] = out["time"].astype("datetime64[ns]")
    return out


def gmt_offsets(
    site_id: pd.Series, longitude: pd.Series, sites: pd.DataFrame
) -> tuple[np.ndarray, np.ndarray]:
    """Each row's standard-time UTC offset (hours) and where it came from.

    From ``aqs_sites`` where the site is listed with an offset, else the longitude's
    nominal offset, ``round(longitude / 15)``.
    """
    listed = sites["gmt_offset_hours"].reindex(site_id.astype(str)).to_numpy("float64")
    nominal = np.round(longitude.to_numpy("float64") / 15.0)
    known = ~np.isnan(listed)
    offset = np.where(known, listed, nominal)
    source = np.where(known, "aqs_sites", "longitude")
    if (~known).any():
        missing = sorted(set(site_id.astype(str).to_numpy()[~known]))
        logger.warning(f"epa_aqs: no GMT offset for {len(missing)} site(s); used longitude")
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


def series_table(rows: pd.DataFrame, sites: pd.DataFrame) -> tuple[pd.DataFrame, np.ndarray]:
    """The distinct series of ``rows``, and each row's position in that table.

    Returns:
        One row per series, with :data:`SERIES_COLUMNS`, and for each row of ``rows`` the
        index of its series in it.
    """
    codes = (
        rows.groupby(list(SERIES_KEY), sort=False, observed=True, dropna=False).ngroup().to_numpy()
    )
    _, first = np.unique(codes, return_index=True)
    table = rows.iloc[first].copy()
    table["series_key"] = series_keys(table).to_numpy()
    meta = sites.reindex(table["site_id"].astype(str))
    for name in ("elevation", "local_site_name", "land_use", "location_setting"):
        table[name] = meta[name].to_numpy()
    if "gmt_offset_hours" not in table:
        offset, source = gmt_offsets(table["site_id"], table["longitude"], sites)
        table["gmt_offset_hours"] = offset
        table["gmt_offset_source"] = source
    out = {}
    for name in SERIES_COLUMNS:
        if name in _SERIES_FLOATS:
            out[name] = table[name].to_numpy("float64")
        elif name in _SERIES_INTS:
            out[name] = table[name].to_numpy(_SERIES_INTS[name])
        else:
            out[name] = table[name].astype(str).replace("nan", "").to_numpy(object)
    return pd.DataFrame(out), codes


def to_dataset(
    rows: pd.DataFrame,
    group: str,
    sites: pd.DataFrame,
    stored_keys: np.ndarray,
    start: int,
    first_write: bool,
) -> xr.Dataset:
    """One file's rows in the group's layout.

    Args:
        rows: From :func:`to_rows`.
        group: ``hourly`` or ``daily``.
        sites: From :func:`parse_sites`.
        stored_keys: ``series_key`` as stored in the group, in order.
        start: The group's length on ``observation``, where these rows will begin.
        first_write: Whether the group is new, so its attributes are set.

    Returns:
        Variables on ``observation``, on ``series`` (series new to the group only) and on
        ``day``.
    """
    known = pd.Index(stored_keys)
    table, codes = series_table(rows, sites)
    new = table[~table["series_key"].isin(known)]
    index = known.append(pd.Index(new["series_key"]))
    if not index.is_unique:
        raise ValueError(f"epa_aqs: duplicate series keys in the {group} series table")
    series_index = index.get_indexer(table["series_key"]).astype("int32")[codes]
    days = rows["time"].dt.floor("D").to_numpy("datetime64[ns]")
    times = rows["time"].to_numpy("datetime64[ns]")
    order = np.lexsort((times, series_index, days))
    days = days[order]
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    obs = "observation"
    data = {
        "time": (obs, times[order]),
        "series_index": (obs, series_index[order]),
    }
    for name in OBS_COLUMNS[group]:
        column = rows[name]
        if column.dtype.kind in "fiuM":
            data[name] = (obs, column.to_numpy()[order])
        else:
            data[name] = (obs, column.astype(str).to_numpy(object)[order])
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


class EPAAQSProvider(BaseProvider):
    """One calendar year of AQS AirData files into ``bkr/obs/epa_aqs.icechunk``.

    Each file kind of the year is downloaded, parsed and committed in turn, so memory
    is bounded by the largest single file (about 11 million rows for ``hourly_WIND``).
    """

    name = "epa_aqs"
    append_dim = "observation"
    store_prefix = STORE_PREFIX
    #: Written by :func:`multidim.append_partition`, under the names given here.
    names_in_writer = True

    def __init__(self, config=None):
        """A provider that lists the files from ``file_list.csv`` on first use."""
        super().__init__(config=config)
        self._files: pd.DataFrame | None = None
        self._sites: pd.DataFrame | None = None

    def files(self, refresh: bool = False) -> pd.DataFrame:
        """``file_list.csv``, read once per provider unless ``refresh``."""
        if self._files is None or refresh:
            raw = read_bytes(FILE_LIST_URL, retries=5, backoff=5.0)
            if raw is None:
                raise RuntimeError(f"{self.name}: {FILE_LIST_URL} is not available")
            self._files = parse_file_list(raw)
        return self._files

    def sites(self) -> pd.DataFrame:
        """The AQS site table, read once per provider."""
        if self._sites is None:
            raw = read_bytes(SITES_URL, retries=5, backoff=5.0, timeout=300.0)
            if raw is None:
                raise RuntimeError(f"{self.name}: {SITES_URL} is not available")
            self._sites = parse_sites(raw)
        return self._sites

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Years with a non-empty file kind not yet in its group's ledger."""
        repo = self.get_icechunk_repo()
        done = {group: multidim.ledger(repo, group) for group in GROUPS}
        files = self.files()
        missing = []
        for it in desired:
            year = naive_utc(it).year
            kinds = year_files(files, year)
            if not kinds or any(partition_key(year, k) not in done[g] for g, k in kinds):
                missing.append(it)
        return missing

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The year's file URLs still to write, once the year is certified; else []."""
        year = naive_utc(it).year
        files = self.files(refresh=True)
        kinds = year_files(files, year)
        if not kinds:
            logger.info(f"{self.name}: no files with rows for {year}")
            return []
        created = files.loc[[file_name(k, g, year) for g, k in kinds], "created"].min()
        if not settled(year, created):
            logger.info(f"{self.name}: {year} files generated {created:%Y-%m-%d}; not final yet")
            return []
        repo = self.get_icechunk_repo()
        done = {group: multidim.ledger(repo, group) for group in GROUPS}
        return [
            file_url(kind, group, year)
            for group, kind in kinds
            if partition_key(year, kind) not in done[group]
        ]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """A plan of the files to write; they are read one at a time when written."""
        ds = xr.Dataset()
        ds.attrs["epa_aqs_year"] = naive_utc(it).year
        ds.attrs["epa_aqs_urls"] = list(input_files)
        ds.attrs["epa_aqs_temp_dir"] = str(temp_dir) if temp_dir is not None else ""
        return ds

    def write_file(self, repo: icechunk.Repository, url: str, path: pathlib.Path) -> bool:
        """Parse one downloaded file and append it to its group with its ledger entry."""
        name = url.rsplit("/", 1)[-1]
        group, rest = name.split("_", 1)
        kind, year = rest[: -len(".zip")].rsplit("_", 1)
        started = time.monotonic()
        with memory_guard(what=f"{self.name} {name}"):
            rows = to_rows(read_csv(path, group), group, self.sites())
        stored_keys, start, exists = _stored(repo, group)
        ds = to_dataset(rows, group, self.sites(), stored_keys, start, not exists)
        del rows
        written = multidim.append_partition(
            repo, ds, partition_key(int(year), kind), label=self.name, group=group
        )
        logger.info(
            f"{self.name}: {ds.sizes['observation']} row(s) of {name} "
            f"in {time.monotonic() - started:.0f} s"
        )
        return written

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Download, parse and commit each planned file in turn.

        Returns:
            True if any rows were written.
        """
        temp = processed.attrs.get("epa_aqs_temp_dir") or str(self.config.data_dir / "epa_aqs")
        written = False
        for url in processed.attrs["epa_aqs_urls"]:
            path = pathlib.Path(temp) / url.rsplit("/", 1)[-1]
            if download_one(url, path, retries=5, backoff=10.0, overwrite=True) is None:
                raise RuntimeError(f"{self.name}: could not download {url}")
            try:
                written |= self.write_file(repo, url, path)
            finally:
                path.unlink(missing_ok=True)
        return written


def open_epa_aqs(
    start,
    end,
    group: str = "hourly",
    parameter: int | Iterable[int] | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Values between two times, with their series' attributes, as one table.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        group: ``hourly`` or ``daily``.
        parameter: Keep only these AQS parameter codes (``88101``, ``[44201, 42602]``).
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
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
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
        codes = [parameter] if isinstance(parameter, (int, np.integer)) else list(parameter)
        keep &= np.isin(series["parameter_code"].values[index], codes)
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
    "DAILY_KINDS",
    "EPAAQSProvider",
    "FIRST_YEAR",
    "HOURLY_KINDS",
    "STORE_PREFIX",
    "file_url",
    "open_epa_aqs",
    "parse_file_list",
    "parse_sites",
    "read_csv",
    "settled",
    "to_dataset",
    "to_rows",
]
