"""NOAA NDBC buoy and coastal-station archive, one store per data type.

The National Data Buoy Center publishes every station's quality-controlled record as
whitespace text, one gzipped file per station, year and data type::

    https://www.ndbc.noaa.gov/data/historical/<type>/<station><letter><year>.txt.gz

(e.g. ``stdmet/41002h2024.txt.gz``). Each year's files appear about six weeks into the next
year. Until then the months of the current year are published one at a time, about six
weeks after each month, as ``data/<type>/<Mon>/<station><m><year>.txt.gz`` where ``<m>``
is ``1``-``9``, ``a``, ``b``, ``c`` for January to December; the month in progress is a
plain ``<station>.txt`` that is still changing and is not read here. A month's files are
deleted once the year's file is published.

The text format changed over five decades and is normalised here:

* a header line of column names (``#`` prefixed from 2007, with a second ``#`` line of
  units); two-digit years before 1999; no minute column before 2005 for most types;
  ``WD``/``BAR`` renamed ``WDIR``/``PRES`` in 2007, ``TIDE`` added in 2000;
* missing values written as nines filling the field (``99.0``, ``999``, ``9999.0``),
  depending on the column, or ``MM`` in the realtime files: :attr:`Column.missing` lists
  each column's codes, so a real wind direction of 99 degrees is kept;
* a station may have a second file for a year (``...b2004``); the two are merged and
  repeated times dropped.

Data types and stores (``bkr/obs/ndbc_<kind>.icechunk``):

* ``stdmet``: standard meteorological data (wind, gust, waves, pressure, air and sea
  temperature, dew point, visibility, tide), 1970-;
* ``cwind``: continuous ten-minute winds, 1988-;
* ``ocean``: oceanographic sensors (temperature, conductivity, salinity, oxygen,
  chlorophyll, turbidity, pH, redox) with the sensor depth, 2005-;
* ``adcp``: acoustic Doppler current profiles, one row per time and depth bin, 1994-;
* ``dart``: DART tsunameter water-column height, 2003-;
* ``supl``: supplemental hourly extremes (lowest pressure, highest one-minute wind), 2005-;
* ``srad``: solar and long-wave radiation, 2005-;
* ``spectral``: wave spectra, one row per time and frequency, merging the five spectral
  files: energy density (``swden``), mean and principal direction (``swdir``,
  ``swdir2``) and the directional coefficients r1 and r2 (``swr1``, ``swr2``), 1996-.

Layout. Like :mod:`~planetary_datasets.providers.observations.openaq`, each store is flat
with three growing dimensions, written one calendar month per commit:

* ``observation``: one row per time (and depth bin or frequency): ``time``,
  ``station_index`` (row on ``station``), ``latitude`` and ``longitude`` of the station's
  deployment at that time, and the type's variables. Within a month rows are ordered by
  time, then station.
* ``station``: one row per station, written when first seen: ``station_id``, ``name``,
  ``owner``, ``program``, ``platform_type``, ``elevation`` and ``anemometer_height`` from
  NDBC's station metadata as it was then.
* ``day``: ``day_date``, ``day_start`` and ``day_count``, so :func:`open_ndbc` reads only
  the days asked for.

Positions come from NDBC's station metadata, which lists each deployment's start, end and
position: an observation takes the position of the latest deployment begun by its day (the
earliest, before the first). A station the metadata does not list takes its current
position from NDBC's station table; one listed in neither (some discontinued stations,
OceanSITES and oil-platform moorings) has NaN positions.

Values are float32, which holds every published value to its printed precision; the flags
NDBC's QC set are already applied (failed values are written as missing). NDBC data are
U.S. Government works in the public domain.
"""

from __future__ import annotations

import contextlib
import dataclasses
import fcntl
import io
import pathlib
import re
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Iterable, Iterator, List, Mapping, Sequence, Tuple

import icechunk
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as pads
import pyarrow.parquet as pq
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

BASE_URL = "https://www.ndbc.noaa.gov/data"
METADATA_URL = "https://www.ndbc.noaa.gov/metadata/stationmetadata.xml"
#: Current stations, for those the metadata above does not list.
STATION_TABLE_URL = "https://www.ndbc.noaa.gov/data/stations/station_table.txt"
#: Concurrent requests to www.ndbc.noaa.gov.
HTTP_WORKERS = 4
#: Seconds a directory listing or the station metadata is reused for.
LISTING_TTL = 6 * 3600
#: Month codes of the monthly files, January first.
MONTH_CODES = "123456789abc"
MONTH_NAMES = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
#: :meth:`NDBCProvider.fetch`'s input for a month no file covers.
EMPTY_SOURCE = "empty:"

LICENSE = (
    "Public domain: NOAA NDBC data are U.S. Government works without copyright "
    "restrictions. Acknowledge NOAA's National Data Buoy Center as the source."
)


@dataclasses.dataclass(frozen=True)
class Column:
    """One published column of a data type.

    Attributes:
        name: Name stored.
        missing: Values that mean missing.
        attrs: ``units`` and ``long_name``.
        dtype: Stored dtype.
    """

    name: str
    missing: Tuple[float, ...]
    attrs: Mapping[str, str]
    dtype: str = "float32"


def _col(name: str, missing: Iterable[float], units: str, long_name: str, dtype="float32"):
    attrs = {"long_name": long_name} if not units else {"units": units, "long_name": long_name}
    return Column(name, tuple(missing), attrs, dtype)


@dataclasses.dataclass(frozen=True)
class Component:
    """One NDBC file type: its directory, file letter and columns.

    Attributes:
        name: The directory under ``historical/`` and ``data/``.
        letter: The letter between station and year in a historical file name.
        columns: Published (normalised) column name to :class:`Column`.
        aliases: Older column names to the published name.
        key: Columns besides ``time`` that identify a row of one station.
        layout: ``"flat"``; ``"adcp"`` (``DEPnn``/``DIRnn``/``SPDnn`` bins to rows); or
            ``"spectral"`` (one column per frequency to rows).
    """

    name: str
    letter: str
    columns: Mapping[str, Column]
    aliases: Mapping[str, str] = dataclasses.field(default_factory=dict)
    key: Tuple[str, ...] = ()
    layout: str = "flat"


WIND_DIRECTION = "degree"
STDMET = Component(
    "stdmet",
    "h",
    {
        "WDIR": _col(
            "wind_direction",
            [999],
            WIND_DIRECTION,
            "direction the wind blows from, clockwise from true north",
        ),
        "WSPD": _col(
            "wind_speed",
            [99],
            "m s-1",
            "wind speed averaged over 8 min (buoys) or 2 min (land stations)",
        ),
        "GST": _col("wind_gust", [99], "m s-1", "peak 5 s or 8 s gust speed in the period"),
        "WVHT": _col(
            "significant_wave_height",
            [99],
            "m",
            "significant wave height over a 20 min sampling period",
        ),
        "DPD": _col("dominant_wave_period", [99], "s", "period with the maximum wave energy"),
        "APD": _col("average_wave_period", [99], "s", "average period of all waves"),
        "MWD": _col(
            "mean_wave_direction",
            [999],
            WIND_DIRECTION,
            "direction waves at the dominant period come from, clockwise from true north",
        ),
        "PRES": _col("sea_level_pressure", [9999], "hPa", "sea level pressure"),
        "ATMP": _col("air_temperature", [99, 999], "degC", "air temperature"),
        "WTMP": _col(
            "sea_surface_temperature",
            [99, 999],
            "degC",
            "sea surface temperature, at the depth NDBC gives for the hull",
        ),
        "DEWP": _col("dewpoint_temperature", [99, 999], "degC", "dew point temperature"),
        "VIS": _col("visibility", [99], "nautical_mile", "station visibility"),
        "TIDE": _col(
            "water_level", [99], "ft", "water level above (or below) mean lower low water"
        ),
    },  # fmt: skip
    aliases={"WD": "WDIR", "BAR": "PRES"},
)

CWIND = Component(
    "cwind",
    "c",
    {
        "WDIR": _col(
            "wind_direction",
            [999],
            WIND_DIRECTION,
            "ten-minute mean direction the wind blows from, clockwise from true north",
        ),
        "WSPD": _col("wind_speed", [99], "m s-1", "ten-minute mean wind speed"),
        "GDR": _col("gust_direction", [999], WIND_DIRECTION, "direction of the hourly peak gust"),
        "GST": _col("wind_gust", [99], "m s-1", "hourly peak gust speed"),
        "GTIME": _col("gust_time", [9999], "", "time of the hourly peak gust, hhmm UTC"),
        "GMN": _col(
            "gust_minute",
            [99],
            "minute",
            "minute of the hour of the hourly peak gust (files before 2005)",
        ),
    },  # fmt: skip
    aliases={"DIR": "WDIR", "SPD": "WSPD", "GSP": "GST"},
)

OCEAN = Component(
    "ocean",
    "o",
    {
        "DEPTH": _col("depth", [999, 9999], "m", "depth of the sensors below the surface"),
        "OTMP": _col("water_temperature", [99, 999], "degC", "water temperature"),
        "COND": _col("conductivity", [999], "mS cm-1", "electrical conductivity"),
        "SAL": _col("salinity", [99, 999], "1e-3", "salinity, practical salinity scale"),
        "O2%": _col("oxygen_saturation", [999], "percent", "dissolved oxygen saturation"),
        "O2PPM": _col("oxygen_concentration", [99], "ppm", "dissolved oxygen concentration"),
        "CLCON": _col("chlorophyll_concentration", [999], "ug l-1", "chlorophyll concentration"),
        "TURB": _col("turbidity", [99], "FTU", "turbidity"),
        "PH": _col("ph", [99], "1", "acidity (pH)"),
        "EH": _col("redox_potential", [99], "mV", "oxidation-reduction potential"),
    },  # fmt: skip
    key=("depth",),
)

ADCP = Component(
    "adcp",
    "a",
    {
        "DEP": _col("depth", [999, 9999], "m", "depth of the bin's centre below the surface"),
        "DIR": _col(
            "current_direction",
            [999],
            WIND_DIRECTION,
            "direction the current flows toward, clockwise from true north",
        ),
        "SPD": _col("current_speed", [999], "cm s-1", "current speed"),
    },  # fmt: skip
    key=("bin",),
    layout="adcp",
)

DART = Component(
    "dart",
    "t",
    {
        "T": _col(
            "measurement_type",
            [9],
            "",
            "1: 15-min measurement, 2: 1-min measurement, 3: 15-s measurement",
            "int8",
        ),
        "HEIGHT": _col(
            "water_column_height",
            [9999],
            "m",
            "height of the water column above the bottom pressure recorder",
        ),
    },  # fmt: skip
)

SUPL = Component(
    "supl",
    "s",
    {
        "PRES": _col("lowest_pressure", [9999], "hPa", "lowest one-minute pressure in the hour"),
        "PTIME": _col("lowest_pressure_time", [9999], "", "time of lowest_pressure, hhmm UTC"),
        "WSPD": _col(
            "highest_wind_speed", [99, 999], "m s-1", "highest one-minute wind speed in the hour"
        ),
        "WDIR": _col(
            "highest_wind_direction",
            [999],
            WIND_DIRECTION,
            "direction the highest one-minute wind blows from",
        ),
        "WTIME": _col("highest_wind_time", [9999], "", "time of highest_wind_speed, hhmm UTC"),
    },  # fmt: skip
)

SRAD = Component(
    "srad",
    "r",
    {
        "SRAD1": _col(
            "shortwave_radiation_licor",
            [9999],
            "W m-2",
            "average shortwave radiation over the hour, LI-COR LI-200 pyranometer",
        ),
        "SWRAD": _col(
            "shortwave_radiation_eppley",
            [9999],
            "W m-2",
            "average shortwave radiation over the hour, Eppley PSP pyranometer",
        ),
        "LWRAD": _col(
            "longwave_radiation",
            [9999],
            "W m-2",
            "average downwelling long-wave radiation over the hour, Eppley PIR",
        ),
    },  # fmt: skip
    aliases={"SRAD2": "SWRAD", "LRAD": "LWRAD"},
)

#: The five spectral files and the variable each gives.
SPECTRAL_PARTS = {
    "swden": Component("swden", "w", {"VALUE": _col(
        "spectral_density", [999, 9999], "m2 Hz-1", "spectral wave energy density")},
        layout="spectral"),
    "swdir": Component("swdir", "d", {"VALUE": _col(
        "mean_wave_direction", [999], WIND_DIRECTION,
        "mean direction waves at this frequency come from (alpha1)")}, layout="spectral"),
    "swdir2": Component("swdir2", "i", {"VALUE": _col(
        "principal_wave_direction", [999], WIND_DIRECTION,
        "principal direction waves at this frequency come from (alpha2)")}, layout="spectral"),
    "swr1": Component("swr1", "j", {"VALUE": _col(
        "r1", [999], "percent",
        "first normalised polar Fourier coefficient r1, times 100 as published")},
        layout="spectral"),
    "swr2": Component("swr2", "k", {"VALUE": _col(
        "r2", [999], "percent",
        "second normalised polar Fourier coefficient r2, times 100 as published")},
        layout="spectral"),
}  # fmt: skip

#: Data types written to a store each, and the files each reads.
KINDS: Dict[str, Tuple[Component, ...]] = {
    "stdmet": (STDMET,),
    "cwind": (CWIND,),
    "ocean": (OCEAN,),
    "adcp": (ADCP,),
    "dart": (DART,),
    "supl": (SUPL,),
    "srad": (SRAD,),
    "spectral": tuple(SPECTRAL_PARTS.values()),
}
#: First month with data, per kind.
FIRST_MONTH = {
    "stdmet": "1970-01-01",
    "cwind": "1988-01-01",
    "ocean": "2005-01-01",
    "adcp": "1994-01-01",
    "dart": "2003-01-01",
    "supl": "2005-01-01",
    "srad": "2005-01-01",
    "spectral": "1996-01-01",
}

TIME_COLUMNS = {"YY", "YYYY", "MM", "DD", "hh", "HH", "mm", "ss"}
STATION_COLUMNS = (
    "station_id",
    "name",
    "owner",
    "program",
    "platform_type",
    "elevation",
    "anemometer_height",
)

DEPLOYMENT_COLUMNS = [
    "station_id",
    "start",
    "latitude",
    "longitude",
    "elevation",
    "anemometer_height",
]

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "observation time (end of the averaging period), UTC"},
    "station_index": {"long_name": "row of this observation's station on the station dimension"},
    "latitude": {"units": "degrees_north", "long_name": "station deployment latitude"},
    "longitude": {"units": "degrees_east", "long_name": "station deployment longitude"},
    "bin": {"long_name": "ADCP depth bin number, 1 nearest the surface"},
    "frequency": {"units": "Hz", "long_name": "centre frequency of the spectral band"},
    "station_id": {"long_name": "NDBC station identifier (WMO id for most buoys)"},
    "name": {"long_name": "station name"},
    "owner": {"long_name": "organisation that owns the station"},
    "program": {"long_name": "NDBC programme the station reports through"},
    "platform_type": {"long_name": "NDBC platform type (buoy, fixed, dart, oilrig, other)"},
    "elevation": {"units": "m", "long_name": "site elevation above mean sea level"},
    "anemometer_height": {"units": "m", "long_name": "anemometer height above the site"},
    "day_date": {"long_name": "UTC day of this day's rows"},
    "day_start": {"long_name": "first row of this day on the observation dimension"},
    "day_count": {"long_name": "rows of this day on the observation dimension"},
}


def store_prefix(kind: str) -> str:
    """The store of ``kind``."""
    return f"bkr/obs/ndbc_{kind}.icechunk"


def value_columns(component: Component) -> List[str]:
    """The stored names of a component's values, in order."""
    return [c.name for c in component.columns.values()]


def kind_columns(kind: str) -> List[str]:
    """The stored per-observation columns of ``kind`` besides time and position."""
    parts = KINDS[kind]
    first = parts[0]
    keys = {"adcp": ["bin"], "spectral": ["frequency"]}.get(first.layout, [])
    return keys + [name for part in parts for name in value_columns(part)]


# --------------------------------------------------------------------------------------
# Parsing


class MissingHeader(ValueError):
    """A file that starts with data, not a header line, and is not an ADCP file.

    Its columns cannot be known (for the spectral files they are the frequencies), so
    :func:`read_station_files` skips it with a warning. Seen upstream in
    ``historical/swdir2/46084i2020.txt.gz``.
    """


def _is_number(token: str) -> bool:
    try:
        float(token)
    except ValueError:
        return False
    return True


def _adcp_names(width: int) -> List[str]:
    """Column names of a header-less ADCP file whose widest row has ``width`` fields.

    Rows are the time (with or without minutes) and a depth, direction and speed per
    bin; ``5 + 3n`` and ``4 + 3n`` never coincide, so the width tells which.
    """
    time = ["YY", "MM", "DD", "hh", "mm"] if (width - 5) % 3 == 0 else ["YY", "MM", "DD", "hh"]
    bins = (width - len(time)) // 3
    return time + [f"{p}{b:02d}" for b in range(1, bins + 1) for p in ("DEP", "DIR", "SPD")]


def _header(lines: List[str], component: Component) -> Tuple[List[str], int]:
    """The column names and the number of header lines.

    Some ADCP files (2008 historical, a few monthly ones) have no header line at all:
    their names are made up from the widest row (:func:`_adcp_names`).

    Raises:
        MissingHeader: A file of another type without a header.
    """
    names = lines[0].lstrip("#").split()
    if names and _is_number(names[0]):
        if component.layout != "adcp":
            raise MissingHeader(f"ndbc: {component.name} file without a header line")
        return _adcp_names(max(len(line.split()) for line in lines)), 0
    skip = 1
    while skip < len(lines) and lines[skip].startswith("#"):
        skip += 1
    return names, skip


def _times(frame: pd.DataFrame) -> np.ndarray:
    """``datetime64[ns]`` from the date columns; NaT where they are not a valid time."""
    year = frame["YYYY" if "YYYY" in frame else "YY"]
    year = year.where(year >= 100, year + 1900)
    parts = {
        "year": year,
        "month": frame["MM"],
        "day": frame["DD"],
        "hour": frame["hh" if "hh" in frame else "HH"],
        "minute": frame["mm"] if "mm" in frame else 0,
        "second": frame["ss"] if "ss" in frame else 0,
    }
    table = pd.DataFrame(parts).astype("float64")
    valid = table.notna().all(axis=1)
    out = np.full(len(table), np.datetime64("NaT", "ns"))
    if valid.any():
        stamps = pd.to_datetime(table[valid].astype("int64"), errors="coerce")
        out[valid.to_numpy()] = stamps.to_numpy("datetime64[ns]")
    return out


def _missing_mask(values: np.ndarray, codes: Sequence[float]) -> np.ndarray:
    mask = ~np.isfinite(values)
    for code in codes:
        mask |= np.isclose(values, code, rtol=0, atol=1e-6)
    return mask


def read_text(raw: bytes, component: Component) -> pd.DataFrame:
    """One NDBC text file (historical, monthly or realtime) as a typed frame.

    Args:
        raw: The file's bytes, decompressed.
        component: Its type.

    Returns:
        ``time`` and the component's stored columns (NaN where missing), plus ``bin`` or
        ``frequency`` for the long layouts, ordered by time; rows with no value at all and
        repeated keys are dropped.
    """
    text = raw.decode("latin-1")
    lines = text.splitlines()
    if not lines:
        return _empty(component)
    names, skip = _header(lines, component)
    names = [component.aliases.get(n, n) for n in names]
    # Names beyond the widest row are dropped: they would be all-NaN anyway, and with
    # many more names than fields pandas' C parser fails with "Buffer overflow caught"
    # (ADCP files whose header lists 20 bins but whose rows hold one).
    width = max((len(line.split()) for line in lines[skip:]), default=0)
    if width == 0:
        return _empty(component)
    names = names[:width]
    body = "\n".join(lines[skip:])
    options = dict(
        sep=r"\s+",
        header=None,
        names=names,
        na_values=["MM"],
        engine="c",
        on_bad_lines="skip",
        index_col=False,
    )
    try:
        frame = pd.read_csv(io.StringIO(body), dtype="float64", **options)
    except ValueError:
        # A stray non-numeric field: read as text and coerce it to NaN.
        frame = pd.read_csv(io.StringIO(body), dtype=str, **options)
        frame = frame.apply(pd.to_numeric, errors="coerce")
    times = _times(frame)
    ok = ~np.isnat(times)
    if (~ok).any():
        logger.debug(f"ndbc: {int((~ok).sum())} row(s) with an invalid time dropped")
    frame, times = frame[ok].reset_index(drop=True), times[ok]
    if component.layout == "adcp":
        out = _adcp_rows(frame, times, component)
        keys = ["time", "bin"]
    elif component.layout == "spectral":
        out = _spectral_rows(frame, times, component, names)
        keys = ["time", "frequency"]
    else:
        out = pd.DataFrame({"time": times})
        for published, column in component.columns.items():
            out[column.name] = _values(frame.get(published), column, len(frame))
        # Integer columns (DART's measurement type) are never NaN and say nothing alone.
        values = [
            c.name
            for c in component.columns.values()
            if c.name not in component.key and not c.dtype.startswith("int")
        ]
        keep = out[values].notna().any(axis=1)
        if component.key:
            keep &= out[list(component.key)].notna().all(axis=1)
        out = out[keep.to_numpy()]
        keys = ["time", *component.key]
    out = out.sort_values(keys, kind="stable").drop_duplicates(keys, keep="first")
    return out.reset_index(drop=True)


def _values(series: pd.Series | None, column: Column, n: int) -> np.ndarray:
    """A column with its missing codes as NaN (or -1 for an integer column)."""
    if series is None:
        values = np.full(n, np.nan)
    else:
        values = series.to_numpy("float64").copy()
    values[_missing_mask(values, column.missing)] = np.nan
    if column.dtype.startswith("int"):
        return np.where(np.isnan(values), -1, values).astype(column.dtype)
    return values.astype(column.dtype)


def _adcp_rows(frame: pd.DataFrame, times: np.ndarray, component: Component) -> pd.DataFrame:
    """``DEPnn``/``DIRnn``/``SPDnn`` columns as one row per time and bin."""
    bins = sorted(
        {int(m.group(1)) for c in frame.columns if (m := re.fullmatch(r"DEP(\d+)", str(c)))}
    )
    parts = []
    for b in bins:
        part = pd.DataFrame({"time": times, "bin": np.full(len(frame), b, dtype="int16")})
        for prefix, column in component.columns.items():
            part[column.name] = _values(frame.get(f"{prefix}{b:02d}"), column, len(frame))
        parts.append(part)
    if not parts:
        return _empty(component)
    out = pd.concat(parts, ignore_index=True)
    keep = out["depth"].notna() & out[["current_direction", "current_speed"]].notna().any(axis=1)
    return out[keep.to_numpy()]


def _spectral_rows(
    frame: pd.DataFrame, times: np.ndarray, component: Component, names: List[str]
) -> pd.DataFrame:
    """One column per frequency as one row per time and frequency."""
    column = component.columns["VALUE"]
    freqs = [n for n in names if n not in TIME_COLUMNS]
    parts = []
    for name in freqs:
        try:
            frequency = float(name)
        except ValueError:
            continue
        parts.append(
            pd.DataFrame(
                {
                    "time": times,
                    "frequency": np.full(len(frame), frequency, dtype="float32"),
                    column.name: _values(frame[name], column, len(frame)),
                }
            )
        )
    if not parts:
        return _empty(component)
    out = pd.concat(parts, ignore_index=True)
    return out[out[column.name].notna().to_numpy()]


def _empty(component: Component) -> pd.DataFrame:
    columns = {"time": pd.Series(dtype="datetime64[ns]")}
    if component.layout == "adcp":
        columns["bin"] = pd.Series(dtype="int16")
    if component.layout == "spectral":
        columns["frequency"] = pd.Series(dtype="float32")
    for column in component.columns.values():
        columns[column.name] = pd.Series(dtype=column.dtype)
    return pd.DataFrame(columns)


# --------------------------------------------------------------------------------------
# File names and listings


def historical_url(component: Component, name: str) -> str:
    """URL of a historical (yearly) file."""
    return f"{BASE_URL}/historical/{component.name}/{name}"


def monthly_url(component: Component, month: int, name: str) -> str:
    """URL of a monthly file of the current year."""
    return f"{BASE_URL}/{component.name}/{MONTH_NAMES[month - 1]}/{name}"


def parse_historical_name(component: Component, name: str) -> Tuple[str, int] | None:
    """``(station, year)`` of a historical file name, or None if it is not one."""
    match = re.fullmatch(rf"(.+?){component.letter}(b?)(\d{{4}})\.txt\.gz", name)
    if match is None:
        return None
    return match.group(1).upper(), int(match.group(3))


def parse_monthly_name(name: str, year: int, month: int) -> str | None:
    """Station of a monthly file name for ``year`` and ``month``, or None."""
    suffix = f"{MONTH_CODES[month - 1]}{year}.txt.gz"
    if not name.endswith(suffix) or len(name) == len(suffix):
        return None
    return name[: -len(suffix)].upper()


def listing_names(html: str) -> List[str]:
    """File names linked from an Apache directory listing."""
    return sorted(set(re.findall(r'href="([^"?/][^"/]*\.txt(?:\.gz)?)"', html)))


_CACHE: Dict[str, Tuple[float, object]] = {}


def _cached(key: str, make):
    now = time.monotonic()
    hit = _CACHE.get(key)
    if hit is not None and now - hit[0] < LISTING_TTL:
        return hit[1]
    value = make()
    _CACHE[key] = (now, value)
    return value


def _get(url: str) -> bytes | None:
    """A URL's bytes; None if it is not there."""
    return read_bytes(url, retries=5, backoff=5.0, timeout=300)


def list_directory(url: str) -> List[str]:
    """The text files in an NDBC directory; empty if the directory is not there."""

    def make() -> List[str]:
        raw = _get(url)
        return [] if raw is None else listing_names(raw.decode("latin-1"))

    return _cached(url, make)


def historical_years(component: Component) -> Dict[int, List[str]]:
    """The historical files of a component, by year."""
    years: Dict[int, List[str]] = {}
    for name in list_directory(f"{BASE_URL}/historical/{component.name}/"):
        parsed = parse_historical_name(component, name)
        if parsed is not None:
            years.setdefault(parsed[1], []).append(name)
    return years


def monthly_files(component: Component, year: int, month: int) -> List[str]:
    """The final monthly files of a component for a month not yet in a yearly file."""
    url = f"{BASE_URL}/{component.name}/{MONTH_NAMES[month - 1]}/"
    return [n for n in list_directory(url) if parse_monthly_name(n, year, month)]


# --------------------------------------------------------------------------------------
# Station metadata


def parse_station_metadata(raw: bytes) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """NDBC's ``stationmetadata.xml`` as a station table and a deployment table.

    Returns:
        Stations (``station_id`` and the other :data:`STATION_COLUMNS`, from the latest
        deployment) and deployments (``station_id``, ``start``, ``latitude``,
        ``longitude``), sorted by station and start.
    """
    root = ET.fromstring(raw)
    stations, deployments = [], []
    for station in root.iter("station"):
        sid = station.get("id", "").upper()
        history = []
        for entry in station.iter("history"):
            start = pd.to_datetime(entry.get("start") or None, errors="coerce")
            history.append(
                {
                    "station_id": sid,
                    "start": start,
                    "latitude": _number(entry.get("lat")),
                    "longitude": _number(entry.get("lng")),
                    "elevation": _number(entry.get("elev")),
                    "anemometer_height": _number(entry.get("anemom_height")),
                }
            )
        history = [h for h in history if not pd.isna(h["start"])]
        latest = max(history, key=lambda h: h["start"]) if history else {}
        stations.append(
            {
                "station_id": sid,
                "name": station.get("name", "").strip(),
                "owner": station.get("owner", "").strip(),
                "program": station.get("pgm", "").strip(),
                "platform_type": station.get("type", "").strip(),
                "elevation": latest.get("elevation", np.nan),
                "anemometer_height": latest.get("anemometer_height", np.nan),
            }
        )
        deployments.extend(history)
    table = pd.DataFrame(stations, columns=list(STATION_COLUMNS)).drop_duplicates("station_id")
    deploy = pd.DataFrame(deployments, columns=DEPLOYMENT_COLUMNS)
    deploy = deploy.sort_values(["station_id", "start"], kind="stable").reset_index(drop=True)
    return table.reset_index(drop=True), deploy


def parse_station_table(raw: bytes) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """NDBC's ``station_table.txt`` in the shape of :func:`parse_station_metadata`.

    The table has one current position per station and no history, so each station gets
    one deployment covering all time.
    """
    stations, deployments = [], []
    for line in raw.decode("latin-1").splitlines():
        if line.startswith("#") or "|" not in line:
            continue
        parts = [p.strip() for p in line.split("|")]
        if len(parts) < 7:
            continue
        sid = parts[0].upper()
        match = re.match(r"([\d.]+)\s*([NS])\s+([\d.]+)\s*([EW])", parts[6])
        lat = lon = float("nan")
        if match:
            lat = float(match.group(1)) * (1 if match.group(2) == "N" else -1)
            lon = float(match.group(3)) * (1 if match.group(4) == "E" else -1)
        stations.append(
            {
                "station_id": sid,
                "name": parts[4],
                "owner": parts[1],
                "program": "",
                "platform_type": parts[2],
                "elevation": np.nan,
                "anemometer_height": np.nan,
            }
        )
        deployments.append(
            {
                "station_id": sid,
                "start": pd.Timestamp("1900-01-01"),
                "latitude": lat,
                "longitude": lon,
                "elevation": np.nan,
                "anemometer_height": np.nan,
            }
        )
    return (
        pd.DataFrame(stations, columns=list(STATION_COLUMNS)).drop_duplicates("station_id"),
        pd.DataFrame(deployments, columns=DEPLOYMENT_COLUMNS),
    )


def combine_metadata(
    primary: Tuple[pd.DataFrame, pd.DataFrame], fallback: Tuple[pd.DataFrame, pd.DataFrame]
) -> Tuple[pd.DataFrame, pd.DataFrame]:
    """``primary``'s stations and deployments, plus ``fallback``'s stations it lacks."""
    known = set(primary[0]["station_id"])
    extra = ~fallback[0]["station_id"].isin(known)
    extra_deploy = ~fallback[1]["station_id"].isin(known)
    stations = pd.concat([primary[0], fallback[0][extra]], ignore_index=True)
    deploy = pd.concat([primary[1], fallback[1][extra_deploy]], ignore_index=True)
    deploy = deploy.sort_values(["station_id", "start"], kind="stable").reset_index(drop=True)
    return stations, deploy


def _number(text: str | None) -> float:
    try:
        return float(text) if text not in (None, "") else float("nan")
    except ValueError:
        return float("nan")


def positions(
    station_ids: np.ndarray, times: np.ndarray, deployments: pd.DataFrame
) -> Tuple[np.ndarray, np.ndarray]:
    """Latitude and longitude of each observation's deployment.

    The latest deployment begun on or before the observation's day; the earliest for an
    observation before the first; NaN for a station with no deployment listed.
    """
    lat = np.full(len(times), np.nan)
    lon = np.full(len(times), np.nan)
    days = pd.DatetimeIndex(times).floor("D").to_numpy("datetime64[ns]")
    groups = pd.Series(np.arange(len(times))).groupby(np.asarray(station_ids)).indices
    by_station = deployments.groupby("station_id").indices
    for sid, rows in groups.items():
        found = by_station.get(sid)
        if found is None:
            continue
        deploy = deployments.iloc[found]
        starts = deploy["start"].to_numpy("datetime64[ns]")
        which = np.clip(np.searchsorted(starts, days[rows], side="right") - 1, 0, None)
        lat[rows] = deploy["latitude"].to_numpy()[which]
        lon[rows] = deploy["longitude"].to_numpy()[which]
    return lat, lon


# --------------------------------------------------------------------------------------
# Year cache


@contextlib.contextmanager
def _locked(path: pathlib.Path) -> Iterator[None]:
    """An exclusive lock on ``path`` for the duration of the block."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def _schema(component: Component) -> pa.Schema:
    fields = [pa.field("station_id", pa.string()), pa.field("time", pa.timestamp("ns"))]
    if component.layout == "adcp":
        fields.append(pa.field("bin", pa.int16()))
    if component.layout == "spectral":
        fields.append(pa.field("frequency", pa.float32()))
    for column in component.columns.values():
        fields.append(pa.field(column.name, pa.from_numpy_dtype(np.dtype(column.dtype))))
    return pa.schema(fields)


def read_station_files(
    component: Component,
    station: str,
    raws: Sequence[bytes],
    names: Sequence[str] | None = None,
) -> pd.DataFrame:
    """A station's files of one period (a year's file and its ``b`` file, say) as one frame.

    A file without a header (:class:`MissingHeader`, an upstream defect) is skipped with a
    warning.

    Args:
        component: The files' type.
        station: Their station.
        raws: The files' decompressed bytes.
        names: The files' names, for the warning.

    Returns:
        ``station_id`` and the :func:`read_text` columns, one row per time (and bin or
        frequency), the first file's row kept where two give the same key.
    """
    names = list(names) if names is not None else ["?"] * len(raws)
    frames = []
    for name, raw in zip(names, raws):
        try:
            frames.append(read_text(raw, component))
        except MissingHeader:
            logger.warning(
                f"ndbc: {component.name} file {name} of station {station} has no header "
                "line, so its columns are unknown (upstream defect); skipped"
            )
    if not frames:
        frames = [_empty(component)]
    frame = pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0]
    keys = ["time", *{"adcp": ["bin"], "spectral": ["frequency"]}.get(component.layout, [])]
    keys += list(component.key)
    frame = frame.drop_duplicates(keys, keep="first")
    frame.insert(0, "station_id", station)
    return frame


def _decompress(raw: bytes) -> bytes:
    import gzip

    return gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw


def build_year_cache(component: Component, year: int, names: Sequence[str], path: pathlib.Path):
    """Read a component's yearly files into ``path``, one parquet file, unless done already.

    Each station's rows go in one row group per month, so a month is read without the
    rest of the year. ``path`` appears only once complete.
    """
    with _locked(path.with_suffix(".lock")):
        if path.exists():
            return
        by_station: Dict[str, List[str]] = {}
        for name in sorted(names):
            parsed = parse_historical_name(component, name)
            if parsed is not None:
                by_station.setdefault(parsed[0], []).append(name)
        logger.info(
            f"ndbc: reading {len(names)} {component.name} file(s) for {year} into {path.name}"
        )

        def one(item: Tuple[str, List[str]]) -> pd.DataFrame:
            station, files = item
            raws, found = [], []
            for name in files:
                raw = _get(historical_url(component, name))
                if raw is None:
                    logger.warning(f"ndbc: {historical_url(component, name)} listed but missing")
                    continue
                raws.append(_decompress(raw))
                found.append(name)
            return read_station_files(component, station, raws, found) if raws else None

        partial = path.with_name(path.name + ".partial")
        schema = _schema(component)
        rows = 0
        with (
            ThreadPoolExecutor(HTTP_WORKERS) as pool,
            pq.ParquetWriter(partial, schema, compression="zstd") as writer,
        ):
            for frame in pool.map(one, sorted(by_station.items())):
                if frame is None or frame.empty:
                    continue
                frame = frame[frame["time"].dt.year == year]
                for _, month in frame.groupby(frame["time"].dt.month, sort=True):
                    writer.write_table(
                        pa.Table.from_pandas(month, schema=schema, preserve_index=False)
                    )
                rows += len(frame)
        partial.rename(path)
        logger.info(f"ndbc: cached {rows} {component.name} row(s) of {year}")


def read_month_cache(path: pathlib.Path, month_start: pd.Timestamp) -> pd.DataFrame:
    """The rows of a year cache in the month beginning ``month_start``."""
    dataset = pads.dataset(path, format="parquet")
    lo = pa.scalar(np.datetime64(month_start, "ns"), pa.timestamp("ns"))
    hi = pa.scalar(np.datetime64(month_start + pd.offsets.MonthBegin(1), "ns"), pa.timestamp("ns"))
    table = dataset.to_table(filter=(pads.field("time") >= lo) & (pads.field("time") < hi))
    return table.to_pandas()


# --------------------------------------------------------------------------------------
# Store layout


def merge_spectral(parts: Mapping[str, pd.DataFrame]) -> pd.DataFrame:
    """The spectral files' frames joined on station, time and frequency."""
    keys = ["station_id", "time", "frequency"]
    merged = None
    for name, component in SPECTRAL_PARTS.items():
        frame = parts.get(name)
        if frame is None:
            frame = _empty(component).assign(station_id=pd.Series(dtype=str))
        frame = frame[keys + value_columns(component)]
        merged = frame if merged is None else merged.merge(frame, on=keys, how="outer")
    for component in SPECTRAL_PARTS.values():
        for name in value_columns(component):
            merged[name] = merged[name].astype("float32")
    return merged


def month_table(kind: str, rows: pd.DataFrame, deployments: pd.DataFrame) -> pd.DataFrame:
    """A month's rows of ``kind``, ordered by time and station, with positions."""
    order = ["time", "station_id", *{"adcp": ["bin"], "spectral": ["frequency"]}.get(
        KINDS[kind][0].layout, [])] + list(KINDS[kind][0].key)  # fmt: skip
    rows = rows.sort_values(order, kind="stable").reset_index(drop=True)
    lat, lon = positions(rows["station_id"].to_numpy(), rows["time"].to_numpy(), deployments)
    rows["latitude"] = lat
    rows["longitude"] = lon
    return rows


def to_dataset(
    kind: str,
    rows: pd.DataFrame,
    stations: pd.DataFrame,
    stored_ids: np.ndarray,
    start: int,
    first_write: bool,
) -> xr.Dataset:
    """A month's rows in the store's layout.

    Args:
        kind: The data type.
        rows: From :func:`month_table`.
        stations: The station table, from :func:`parse_station_metadata`.
        stored_ids: ``station_id`` as stored, in order.
        start: The store's length on ``observation``, where the rows will begin.
        first_write: Whether this creates the store (the store attributes go with it).

    Returns:
        Variables on ``observation``, on ``station`` (stations new to the store only) and
        on ``day``.
    """
    known = pd.Index(stored_ids)
    seen = pd.unique(rows["station_id"].to_numpy())
    new = [s for s in seen if s not in known]
    index = known.append(pd.Index(new))
    station_index = index.get_indexer(rows["station_id"].to_numpy())
    table = stations.set_index("station_id").reindex(new)
    obs = "observation"
    days = rows["time"].dt.floor("D").to_numpy("datetime64[ns]")
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    data = {
        "time": (obs, rows["time"].to_numpy("datetime64[ns]")),
        "station_index": (obs, station_index.astype("int32")),
        "latitude": (obs, rows["latitude"].to_numpy("float64")),
        "longitude": (obs, rows["longitude"].to_numpy("float64")),
    }
    for name in kind_columns(kind):
        data[name] = (obs, rows[name].to_numpy())
    # Object arrays are stored as variable-length strings: a fixed width taken from the
    # first month would cut a later, longer id or name short.
    data["station_id"] = ("station", np.asarray(new, dtype=object))
    for name in STATION_COLUMNS[1:]:
        values = table[name]
        if name in ("elevation", "anemometer_height"):
            data[name] = ("station", values.to_numpy("float64"))
        else:
            data[name] = ("station", values.fillna("").astype(str).to_numpy(dtype=object))
    data["day_date"] = ("day", day_dates)
    data["day_start"] = ("day", (start + day_first).astype("int64"))
    data["day_count"] = ("day", day_counts.astype("int64"))
    ds = xr.Dataset(data)
    for part in KINDS[kind]:
        for column in part.columns.values():
            ds[column.name].attrs.update(column.attrs)
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    if first_write:
        ds.attrs.update(
            {
                "title": f"NOAA NDBC {kind} observations",
                "source": f"{BASE_URL}/historical/ and {BASE_URL}/<type>/<Mon>/ "
                f"({', '.join(p.name for p in KINDS[kind])})",
                "references": "https://www.ndbc.noaa.gov/faq/measdes.shtml",
                "license": LICENSE,
            }
        )
    return ds


def _stored(repo: icechunk.Repository) -> Tuple[np.ndarray, int]:
    """The store's ``station_id`` and its length on ``observation``; empty if not created."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return np.array([], dtype=object), 0
    if "station_id" not in group:
        return np.array([], dtype=object), 0
    ids = np.array([str(s) for s in np.asarray(group["station_id"][:]).tolist()], dtype=object)
    return ids, int(group["time"].shape[0])


# --------------------------------------------------------------------------------------
# Provider


class NDBCProvider(BaseProvider):
    """One calendar month of one NDBC data type, every station, into its store.

    Subclasses set :attr:`kind`. A month of a year whose yearly files are published is read
    from them, through a per-year parquet cache under the data directory that the year's
    other eleven partitions share; a later month from its monthly files once those are
    published (until then the partition is skipped).
    """

    kind = "stdmet"
    name = "ndbc_stdmet"
    store_prefix = store_prefix("stdmet")
    append_dim = "observation"
    #: Written by :func:`multidim.append_partition`, under the names it gives them.
    names_in_writer = True

    def __init_subclass__(cls, **kwargs):
        """Name a subclass and its store after its :attr:`kind`."""
        super().__init_subclass__(**kwargs)
        if "name" not in cls.__dict__:
            cls.name = f"ndbc_{cls.kind}"
        if "store_prefix" not in cls.__dict__:
            cls.store_prefix = store_prefix(cls.kind)

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Months not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m}" not in done]

    def cache_path(self, component: Component, year: int) -> pathlib.Path:
        """Where a component's year cache lives."""
        return self.config.data_dir / "ndbc" / component.name / f"{year}.parquet"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Per component, its year cache, monthly files or :data:`EMPTY_SOURCE`.

        Inputs are ``<component>=<path>`` strings. Returns [] while a month after the last
        published year has no monthly files yet.
        """
        month = naive_utc(it).normalize().replace(day=1)
        temp_dir = pathlib.Path(temp_dir) if temp_dir is not None else pathlib.Path(".")
        inputs = []
        for component in KINDS[self.kind]:
            years = historical_years(component)
            if month.year in years:
                path = self.cache_path(component, month.year)
                build_year_cache(component, month.year, years[month.year], path)
                inputs.append(f"{component.name}={path}")
            elif years and month.year <= max(years):
                inputs.append(f"{component.name}={EMPTY_SOURCE}")
            else:
                names = monthly_files(component, month.year, month.month)
                if not names:
                    logger.debug(f"{self.name}: no {component.name} files for {month:%Y-%m} yet")
                    return []
                directory = temp_dir / component.name
                directory.mkdir(parents=True, exist_ok=True)
                with ThreadPoolExecutor(HTTP_WORKERS) as pool:
                    raws = list(
                        pool.map(lambda n: _get(monthly_url(component, month.month, n)), names)
                    )
                for name, raw in zip(names, raws):
                    if raw is not None:
                        (directory / name).write_bytes(raw)
                inputs.append(f"{component.name}={directory}")
        return inputs

    def _read_input(self, component: Component, source: str, month: pd.Timestamp):
        if source == EMPTY_SOURCE:
            return None
        path = pathlib.Path(source)
        if path.is_file():
            return read_month_cache(path, month)
        frames = []
        for file in sorted(path.iterdir()):
            station = parse_monthly_name(file.name, month.year, month.month)
            if station is None:
                continue
            frame = read_station_files(
                component, station, [_decompress(file.read_bytes())], [file.name]
            )
            frames.append(frame[frame["time"].dt.to_period("M") == month.to_period("M")])
        return pd.concat(frames, ignore_index=True) if frames else None

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The month's rows of every station, with positions, on ``row``.

        Which stations are new depends on the store, so the station table is finished by
        :meth:`write_to_icechunk`.
        """
        month = naive_utc(it).normalize().replace(day=1)
        sources = dict(item.split("=", 1) for item in input_files)
        parts = {
            c.name: self._read_input(c, sources[c.name], month)
            for c in KINDS[self.kind]
            if c.name in sources
        }
        if self.kind == "spectral":
            rows = merge_spectral({k: v for k, v in parts.items() if v is not None})
        else:
            frame = parts[KINDS[self.kind][0].name]
            rows = (
                frame
                if frame is not None
                else _empty(KINDS[self.kind][0]).assign(station_id=pd.Series(dtype=str))
            )
        stations, deployments = self.station_metadata()
        rows = month_table(self.kind, rows, deployments)
        ds = xr.Dataset({name: ("row", rows[name].to_numpy()) for name in rows.columns})
        ds.attrs["ndbc_month"] = f"{month:%Y-%m}"
        logger.info(f"{self.name}: {len(rows)} row(s) in {month:%Y-%m}")
        return ds

    def station_metadata(self) -> Tuple[pd.DataFrame, pd.DataFrame]:
        """NDBC's station and deployment tables (:func:`parse_station_metadata`)."""

        def make():
            raw = _get(METADATA_URL)
            table = _get(STATION_TABLE_URL)
            if raw is None or table is None:
                raise RuntimeError(f"{self.name}: NDBC station metadata is not available")
            return combine_metadata(parse_station_metadata(raw), parse_station_table(table))

        return _cached(METADATA_URL, make)

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the month's rows, its new stations and its day index, with the ledger.

        Returns:
            True if rows were written; False for an empty month, recorded or not.
        """
        month = processed.attrs["ndbc_month"]
        if processed.sizes.get("row", 0) == 0:
            # A ledger on a group without arrays would be replaced by the first append.
            if multidim.ledger(repo):
                multidim.mark_written(repo, month, label=self.name)
                logger.info(f"{self.name}: {month} has no rows; recorded as empty")
            self.drop_finished_caches(repo, int(month[:4]))
            return False
        stored_ids, start = _stored(repo)
        rows = processed.to_dataframe().reset_index(drop=True)
        stations, _ = self.station_metadata()
        ds = to_dataset(self.kind, rows, stations, stored_ids, start, first_write=start == 0)
        written = multidim.append_partition(repo, ds, month, label=self.name)
        self.drop_finished_caches(repo, int(month[:4]))
        return written

    def drop_finished_caches(self, repo: icechunk.Repository, year: int) -> None:
        """Delete a year's caches once all twelve of its months are in the ledger."""
        done = multidim.ledger(repo)
        if any(f"{year}-{m:02d}" not in done for m in range(1, 13)):
            return
        for component in KINDS[self.kind]:
            path = self.cache_path(component, year)
            if path.exists():
                path.unlink()
                logger.info(f"{self.name}: {year} written; removed {path}")


class NDBCStdmetProvider(NDBCProvider):
    """Standard meteorological data into ``bkr/obs/ndbc_stdmet.icechunk``."""

    kind = "stdmet"


class NDBCCwindProvider(NDBCProvider):
    """Continuous ten-minute winds into ``bkr/obs/ndbc_cwind.icechunk``."""

    kind = "cwind"


class NDBCOceanProvider(NDBCProvider):
    """Oceanographic sensor data into ``bkr/obs/ndbc_ocean.icechunk``."""

    kind = "ocean"


class NDBCAdcpProvider(NDBCProvider):
    """ADCP current profiles into ``bkr/obs/ndbc_adcp.icechunk``."""

    kind = "adcp"


class NDBCDartProvider(NDBCProvider):
    """DART tsunameter water-column heights into ``bkr/obs/ndbc_dart.icechunk``."""

    kind = "dart"


class NDBCSuplProvider(NDBCProvider):
    """Supplemental hourly extremes into ``bkr/obs/ndbc_supl.icechunk``."""

    kind = "supl"


class NDBCSradProvider(NDBCProvider):
    """Solar and long-wave radiation into ``bkr/obs/ndbc_srad.icechunk``."""

    kind = "srad"


class NDBCSpectralProvider(NDBCProvider):
    """Spectral wave density, directions and r1/r2 into ``bkr/obs/ndbc_spectral.icechunk``."""

    kind = "spectral"


#: First month of the spectral continuation: the old store's ledger marks 2021-01 onward
#: written, but it holds no row after 2020-12-31 23:40.
SPECTRAL_CONTINUATION_START = "2021-01-01"


class NDBCSpectral2021Provider(NDBCSpectralProvider):
    """The spectral months from 2021-01, in ``bkr/obs/ndbc_spectral_2021.icechunk``.

    Same schema and reader (``open_ndbc("spectral", ..., repo=...)``) as the 1996-2020 store,
    which is left as it is.
    """

    name = "ndbc_spectral_2021"
    store_prefix = "bkr/obs/ndbc_spectral_2021.icechunk"


PROVIDERS = {
    cls.kind: cls
    for cls in (
        NDBCStdmetProvider,
        NDBCCwindProvider,
        NDBCOceanProvider,
        NDBCAdcpProvider,
        NDBCDartProvider,
        NDBCSuplProvider,
        NDBCSradProvider,
        NDBCSpectralProvider,
    )
}


def open_ndbc(
    kind: str,
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    stations: str | Iterable[str] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Observations of one data type between two times, with their stations, as one table.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        kind: A key of :data:`KINDS`, e.g. ``"stdmet"``.
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only observations inside ``(west, south, east, north)``, degrees.
        stations: Keep only these station ids (``"41002"``, ``["41002", "46042"]``).
        repo: The store; defaults to :func:`store_prefix` under the configured bucket.

    Returns:
        A dataset on ``observation`` with ``time``, ``latitude``, ``longitude``, the
        type's variables and the station's ``station_id``, ``name``, ``owner`` and
        ``platform_type``, ordered by time.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(store_prefix(kind))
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
    names = ["time", "station_index", "latitude", "longitude", *kind_columns(kind)]
    obs = store[names]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = obs["latitude"].values, obs["longitude"].values
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    station_table = store[["station_id", "name", "owner", "platform_type"]].load()
    index = obs["station_index"].values.astype("int64")
    if stations is not None:
        wanted_ids = {stations} if isinstance(stations, str) else set(stations)
        wanted_ids = {s.upper() for s in wanted_ids}
        keep &= np.isin(station_table["station_id"].values[index], list(wanted_ids))
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = station_table.isel(station=obs["station_index"].values.astype("int64")).rename(
        station="observation"
    )
    out = xr.merge([obs.drop_vars("station_index"), attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


__all__ = [
    "FIRST_MONTH",
    "KINDS",
    "MissingHeader",
    "NDBCAdcpProvider",
    "NDBCCwindProvider",
    "NDBCDartProvider",
    "NDBCOceanProvider",
    "NDBCProvider",
    "NDBCSpectral2021Provider",
    "NDBCSpectralProvider",
    "SPECTRAL_CONTINUATION_START",
    "NDBCSradProvider",
    "NDBCStdmetProvider",
    "NDBCSuplProvider",
    "PROVIDERS",
    "build_year_cache",
    "historical_years",
    "monthly_files",
    "open_ndbc",
    "parse_historical_name",
    "parse_monthly_name",
    "parse_station_metadata",
    "read_text",
    "store_prefix",
    "to_dataset",
]
