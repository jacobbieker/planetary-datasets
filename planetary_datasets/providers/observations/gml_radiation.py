"""NOAA GML baseline observatory surface radiation.

The NOAA Global Monitoring Laboratory's radiation group (G-RAD) measures the surface
radiation budget at its baseline observatories and at a few BSRN sites, published under

    https://gml.noaa.gov/aftp/data/radiation/baseline/

in two layouts:

* **Daily files** (``bao``, ``ber``, ``brw``, ``kwj``, ``mlo``, ``smo``, ``spo``,
  ``thd``): ``{site}/{year}/{site}{yy}{doy:03d}.dat``, written in the SURFRAD format, with a
  BSRN-style QC flag after every value. ``mlo`` runs from 1990, the rest from 1998.
  Before 1998 the rows are three-minute averages, after it one-minute.
* **Monthly zips** (``alt``, ``kwa``, ``sum``): ``{site}/{site}_{yyyy}_{mm}.zip``, each
  holding one ``.dat`` text table of one-minute (three-minute in early ``kwa``) values
  with a two-line interleaved column header and no QC flags. All three have stopped:
  Alert 2004-09 to 2015-04, Kwajalein 1992-04 to 2017-08, Summit 2013-09 to 2017-07.

Overlap with the SURFRAD and SOLRAD providers. The sites are disjoint from both networks,
but the daily files are SURFRAD files, so this module uses pvlib's SURFRAD column layout
and variable names (:data:`pvlib.iotools.surfrad.SURFRAD_COLUMNS`,
:data:`~pvlib.iotools.surfrad.VARIABLE_MAP`) and the SURFRAD provider's variable list,
which makes the two stores share variable names. ``pvlib.iotools.read_surfrad`` itself
cannot be used: the baseline header line ends in the elevation unit (``3397 m``) where
SURFRAD's ends in a version number, and the reader fails on it. The monthly files are
mapped onto the same names (``DIRECT`` to ``dni``, ``DIFFUSE``/``DIFFUSE2`` to ``dhi``,
``D_GLOBAL`` to ``ghi``, ``U_GLOBAL`` to ``uw_solar``, ``D_IR`` to ``dw_ir``, ``U_IR`` to
``uw_ir``, ``Zenith`` to ``solar_zenith``).

Unlike the SURFRAD store this one keeps the QC flags, as ``<variable>_flag`` (0 good,
1 physically impossible or missing, 2 questionable, 3 filled from the co-located auxiliary
instrument; NaN where the source has no flag, i.e. the monthly files). Values the source
marks missing (``-9999.9``, ``-999.00``) are NaN.

Layout: like SURFRAD, a dense ``(time, station)`` cube on a one-minute grid, one UTC day
per partition, with every site on the station axis whether or not it reported that day.
The sites are few and fixed and the grid is regular, so the ragged layout used for large
networks would gain nothing. Three-minute rows land on every third minute and the rest is
NaN, as in the SOLRAD store. Times are the end of the averaging interval, UTC.

``kwa`` (monthly zips, 1992-2017) and ``kwj`` (daily files, 1998-2017) are both the
Kwajalein site, published twice; both are kept, as separate stations, because the two
series are processed differently (``kwj`` has flags and meteorology, ``kwa`` neither).

Latency. Daily files appear in batches, from a few days to over a month after the day
(South Pole lags most). A day written before a site's file exists keeps that site empty,
so the Dagster partitions and the suggested lane hold days back :data:`SETTLE_DAYS`.

Licence: NOAA data, public domain. GML asks that any use acknowledge NOAA/GML/G-RAD.

Environment: none. The archive is anonymous.
"""

from __future__ import annotations

import io
import pathlib
import re
import zipfile
from typing import Dict, List

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.providers.observations.base import (
    Station,
    StationObservationProvider,
    download_or_none,
    load_frame,
    save_frame,
)
from planetary_datasets.providers.observations.surfrad import VARIABLES as SURFRAD_VARIABLES

ARCHIVE_URL = "https://gml.noaa.gov/aftp/data/radiation/baseline/"
DAILY_URL = ARCHIVE_URL + "{site}/{year}/{site}{yy}{doy:03d}.dat"
MONTHLY_URL = ARCHIVE_URL + "{site}/{site}_{year}_{month:02d}.zip"
STORE_PREFIX = "bkr/obs/gml_radiation.icechunk"
#: The first day in the archive (Mauna Loa; the other daily sites start in 1998).
FIRST_DAY = "1990-01-01"
#: Days a day is held back before it is written; see the module docstring.
SETTLE_DAYS = 45

#: Sites published as daily SURFRAD-format files.
DAILY_SITES = ("bao", "ber", "brw", "kwj", "mlo", "smo", "spo", "thd")
#: Sites published as monthly zips of a plain table.
MONTHLY_SITES = ("alt", "kwa", "sum")
SITES = tuple(sorted(DAILY_SITES + MONTHLY_SITES))

SITE_NAMES = {
    "alt": "Alert, Nunavut, Canada",
    "bao": "Boulder Atmospheric Observatory, Erie, CO",
    "ber": "Prospect Hill, Bermuda",
    "brw": "Barrow (Utqiagvik), AK",
    "kwa": "Kwajalein, Marshall Islands",
    "kwj": "Kwajalein, Marshall Islands",
    "mlo": "Mauna Loa, HI",
    "smo": "American Samoa",
    "spo": "South Pole, Antarctica",
    "sum": "Summit, Greenland",
    "thd": "Trinidad Head, CA",
}

#: Measured quantities, under the SURFRAD store's names.
VALUES = SURFRAD_VARIABLES
#: Every value but the zenith angle carries a QC flag in the daily files.
FLAGS = tuple(f"{name}_flag" for name in VALUES if name != "solar_zenith")
VARIABLES = VALUES + FLAGS

#: Monthly-file column heads to stored names.
MONTHLY_COLUMNS = {
    "DIRECT": "dni",
    "DIFFUSE": "dhi",
    "DIFFUSE2": "dhi",
    "D_GLOBAL": "ghi",
    "U_GLOBAL": "uw_solar",
    "D_IR": "dw_ir",
    "U_IR": "uw_ir",
    "ZENITH": "solar_zenith",
}
DAILY_MISSING = -9999.9
MONTHLY_MISSING = -999.0
_TIME_HEADS = ("Year", "Mn", "Dy", "Hr", "Mi")

STORE_ATTRS = {
    "title": "NOAA GML baseline observatory surface radiation",
    "institution": "NOAA Global Monitoring Laboratory, Radiation group (G-RAD)",
    "source": ARCHIVE_URL,
    "license": "Public domain (NOAA). Acknowledge NOAA/GML/G-RAD in any use.",
    "time_convention": "end of the averaging interval, UTC",
    "flag_meanings": (
        "0 good; 1 physically impossible or missing; 2 questionable; "
        "3 filled from the co-located auxiliary instrument; NaN no flag in the source"
    ),
}


def daily_url(site: str, day: pd.Timestamp) -> str:
    """URL of one site-day file."""
    day = pd.Timestamp(day)
    return DAILY_URL.format(site=site, year=day.year, yy=f"{day.year % 100:02d}", doy=day.dayofyear)


def monthly_url(site: str, month: pd.Timestamp) -> str:
    """URL of one site-month zip."""
    month = pd.Timestamp(month)
    return MONTHLY_URL.format(site=site, year=month.year, month=month.month)


def read_daily(path: str | pathlib.Path) -> pd.DataFrame:
    """Parse a daily SURFRAD-format baseline file.

    Args:
        path: The ``.dat`` file.

    Returns:
        A frame indexed by naive UTC time (end of interval) with the columns of
        :data:`VARIABLES` that the file has, values NaN where the source says missing.
    """
    from pvlib.iotools.surfrad import SURFRAD_COLUMNS, VARIABLE_MAP

    text = pathlib.Path(path).read_text(errors="replace")
    # Two header lines: the station name, then latitude, longitude and elevation.
    body = text.split("\n", 2)[2] if text.count("\n") >= 2 else ""
    frame = pd.read_csv(io.StringIO(body), sep=r"\s+", header=None, names=SURFRAD_COLUMNS)
    frame = frame.dropna(subset=["year", "jday", "hour", "minute"])
    stamps = (
        frame["year"].astype(int).astype(str)
        + frame["jday"].astype(int).map("{:03d}".format)
        + frame["hour"].astype(int).map("{:02d}".format)
        + frame["minute"].astype(int).map("{:02d}".format)
    )
    index = pd.DatetimeIndex(pd.to_datetime(stamps, format="%Y%j%H%M"), name="time")
    frame = frame.rename(columns=VARIABLE_MAP).set_axis(index)
    out = pd.DataFrame(index=index)
    for name in VARIABLES:
        if name not in frame.columns:
            continue
        values = pd.to_numeric(frame[name], errors="coerce").to_numpy("float64")
        if not name.endswith("_flag"):
            values[np.isclose(values, DAILY_MISSING, rtol=0, atol=1e-6)] = np.nan
        out[name] = values
    return out


def monthly_columns(header: List[str]) -> List[str]:
    """The data columns of a monthly file, in order, from its two column-head lines.

    The heads of the value columns alternate between the two lines (``DIRECT`` on the
    first, ``DIFFUSE2`` on the second, ``D_GLOBAL`` on the first, ...), each right
    aligned over its column, so they are ordered by where they end.

    Args:
        header: The two lines naming the columns, the second starting with ``Year``.

    Returns:
        ``year, month, day, hour, minute`` and then the source heads, upper case.
    """
    heads = []
    for line in header:
        for match in re.finditer(r"\S+", line):
            if match.group() not in _TIME_HEADS:
                heads.append((match.end(), match.group().upper()))
    return ["year", "month", "day", "hour", "minute", *(h for _, h in sorted(heads))]


def read_monthly(raw: bytes) -> pd.DataFrame:
    """Parse the table inside a monthly zip.

    Args:
        raw: The zip's bytes, or the ``.dat`` table's.

    Returns:
        A frame indexed by naive UTC time (end of interval) with the stored names of the
        columns the file has; values NaN where the source says missing.

    Raises:
        ValueError: The file has no ``Year Mn Dy Hr Mi`` column-head line.
    """
    if raw[:2] == b"PK":
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:
            members = [n for n in archive.namelist() if n.lower().endswith(".dat")]
            if not members:
                raise ValueError("no .dat table in the zip")
            raw = archive.read(members[0])
    lines = raw.decode("latin-1").splitlines()
    try:
        heads = next(i for i, line in enumerate(lines) if line.split()[:1] == ["Year"])
    except StopIteration as exc:
        raise ValueError("no 'Year Mn Dy Hr Mi' column-head line") from exc
    columns = monthly_columns(lines[heads - 1 : heads + 1])
    body = "\n".join(lines[heads + 1 :])
    frame = pd.read_csv(io.StringIO(body), sep=r"\s+", header=None, names=columns)
    frame = frame.dropna(subset=["year", "month", "day", "hour", "minute"])
    index = pd.DatetimeIndex(
        pd.to_datetime(
            frame[["year", "month", "day", "hour", "minute"]].astype(int),
            errors="coerce",
        ),
        name="time",
    )
    out = pd.DataFrame(index=index)
    for head in columns[5:]:
        name = MONTHLY_COLUMNS.get(head)
        if name is None:
            logger.warning(f"gml_radiation: unknown monthly column {head!r}; dropped")
            continue
        values = pd.to_numeric(frame[head], errors="coerce").to_numpy("float64")
        values[np.isclose(values, MONTHLY_MISSING, rtol=0, atol=1e-6)] = np.nan
        out[name] = values if name not in out else out[name].fillna(pd.Series(values, index))
    return out[~out.index.isna()]


class GMLRadiationProvider(StationObservationProvider):
    """One-minute GML baseline radiation, one partition per UTC day."""

    name = "gml_radiation"
    store_prefix = STORE_PREFIX
    source_url = ARCHIVE_URL

    partition_freq = "D"
    sample_freq = "1min"
    # Pre-1998 rows are three-minute averages; snapping would invent readings.
    align_how = "exact"
    variables = VARIABLES
    max_workers = 4

    def all_stations(self) -> list[Station]:
        return [Station(id=site, name=SITE_NAMES.get(site)) for site in SITES]

    def station_filename(self, station: Station, it: pd.Timestamp) -> str:
        day = pd.Timestamp(it)
        if station.id in MONTHLY_SITES:
            return f"{station.safe_id}_{day:%Y%m%d}.csv"
        return f"{station.safe_id}{day.year % 100:02d}{day.dayofyear:03d}.dat"

    @property
    def monthly_cache(self) -> pathlib.Path:
        """Where the monthly zips are kept, so a month is downloaded once for its days."""
        return self.config.data_dir / "gml_radiation" / "monthly"

    def _month(self, site: str, month: pd.Timestamp) -> pd.DataFrame | None:
        """One site-month from the monthly zips, downloading it once; None if absent."""
        month = pd.Timestamp(month)
        dest = self.monthly_cache / f"{site}_{month:%Y_%m}.zip"
        if not dest.exists() and download_or_none(monthly_url(site, month), dest) is None:
            return None
        return read_monthly(dest.read_bytes())

    def fetch_station(
        self,
        station: Station,
        it: pd.Timestamp,
        temp_dir: pathlib.Path,
    ) -> pathlib.Path | None:
        day = pd.Timestamp(it).normalize()
        dest = temp_dir / self.station_filename(station, day)
        if station.id not in MONTHLY_SITES:
            # The archive answers 403, not 404, for a day a station has no file.
            return download_or_none(daily_url(station.id, day), dest, missing=(403, 404))
        # A month's table ends with 00:00 of the next month's first day, so the first of
        # a month also needs the month before.
        months = [day - pd.offsets.MonthBegin(1)] if day.day == 1 else []
        months.append(day.replace(day=1))
        frames: List[pd.DataFrame] = []
        for month in months:
            frame = self._month(station.id, month)
            if frame is not None:
                frames.append(frame)
        if not frames:
            return None
        rows = pd.concat(frames)
        rows = rows[(rows.index >= day) & (rows.index < day + pd.Timedelta(days=1))]
        if rows.empty:
            return None
        return save_frame(rows, dest)

    def read_station(
        self,
        path: pathlib.Path,
        station: Station,
        it: pd.Timestamp,
    ) -> pd.DataFrame | None:
        try:
            frame = load_frame(path) if path.suffix == ".csv" else read_daily(path)
        except (ValueError, OSError, pd.errors.ParserError) as exc:
            logger.warning(f"{self.name}: could not parse {path.name} ({exc})")
            return None
        keep = [v for v in self.variables if v in frame.columns]
        return frame[keep] if keep else None

    def dataset_attrs(self) -> Dict[str, str]:
        """Provenance and licence attributes written onto the dataset."""
        return {**super().dataset_attrs(), **STORE_ATTRS}


__all__ = [
    "DAILY_SITES",
    "FIRST_DAY",
    "GMLRadiationProvider",
    "MONTHLY_SITES",
    "SETTLE_DAYS",
    "SITES",
    "STORE_PREFIX",
    "VARIABLES",
    "daily_url",
    "monthly_columns",
    "monthly_url",
    "read_daily",
    "read_monthly",
]
