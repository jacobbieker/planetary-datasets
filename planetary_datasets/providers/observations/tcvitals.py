"""NHC tropical cyclone vitals (TCVitals) from the ATCF archive.

One point store, ``bkr/obs/tc/tcvitals.icechunk`` (:class:`TCVitalsProvider`): the real-time
tropical cyclone "vital statistics" messages the National Hurricane Center (Atlantic,
eastern and central Pacific) issues for initialising numerical models, one row per
message, 2011 to the present (the years for which the ATCF archive holds ``tcvitals``).
Fetched from ``https://ftp.nhc.noaa.gov/atcf/archive/<year>/tcvitals/<id>-tcvitals-arch.dat``,
the per-storm file of every vitals message (the sibling ``<id>-tcvitals.dat`` holds only the
last). Exact duplicate messages are dropped. Older TCVitals (1975-2010) and JTWC vitals are
not in this archive and are not covered.

Record layout (EMC, https://www.emc.ncep.noaa.gov/HWRF/tcvitals-draft.html), read by byte
position because some separators carry a one-letter source flag (``C`` climatology,
``P`` persistence):

* ``time`` UTC (``YYYYMMDD HHMM``), ``latitude``/``longitude`` in degrees (file: tenths,
  with an N/S, E/W letter);
* ``motion_direction`` (deg from north) and ``motion_speed`` (m/s, file: tenths);
* ``central_pressure`` and ``environmental_pressure`` (hPa), ``radius_outer_isobar`` (km),
  ``max_wind`` (m/s, 1-min 10 m) and ``radius_max_wind`` (km);
* ``radius_34kt_*``, ``radius_50kt_*``, ``radius_64kt_*`` for ``ne``/``se``/``sw``/``nw`` (km);
* ``storm_depth`` (S shallow, M medium, D deep, X unknown), ``forecast_hours`` (maximum
  forecast period, h) with the ``forecast_latitude``/``forecast_longitude`` position at it,
  ``storm_type`` and ``priority`` (only in some messages), and the flag letters
  ``*_source``.

Missing values (-999, -99, -9, ``XX``) are NaN or empty. ``storm_id`` is the vitals id
(``11L``), ``atcf_id`` the ATCF storm id of the file (``al112017``), ``org`` the issuer.

Licence: US Government work. NHC states "The information on government servers are in the
public domain, unless specifically annotated otherwise, and may be used freely by the
public." (https://www.nhc.noaa.gov/disclaimer.shtml). NHC's ATCF NOTICE
(https://ftp.nhc.noaa.gov/atcf/NOTICE) singles out ECMWF a-deck data as CC BY 4.0; no such
data is in the vitals.
"""

from __future__ import annotations

import pathlib
import re
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    naive_utc,
    widen_string_vars,
)

ARCHIVE_URL = "https://ftp.nhc.noaa.gov/atcf/archive"
FIRST_YEAR = 2011
USER_AGENT = "planetary-datasets (tcvitals)"
LICENSE = (
    '"The information on government servers are in the public domain, unless specifically '
    'annotated otherwise, and may be used freely by the public." NHC, '
    "https://www.nhc.noaa.gov/disclaimer.shtml"
)
CITATION = "NOAA National Hurricane Center, ATCF archive TCVitals, https://ftp.nhc.noaa.gov/atcf/"

#: Byte ranges (0-based, end exclusive) of the numeric fields, from the EMC layout.
NUMERIC_FIELDS: dict[str, tuple[int, int, float]] = {
    "motion_direction": (44, 47, 1.0),
    "motion_speed": (48, 51, 0.1),
    "central_pressure": (52, 56, 1.0),
    "environmental_pressure": (57, 61, 1.0),
    "radius_outer_isobar": (62, 66, 1.0),
    "max_wind": (67, 69, 1.0),
    "radius_max_wind": (70, 73, 1.0),
    "radius_34kt_ne": (74, 78, 1.0),
    "radius_34kt_se": (79, 83, 1.0),
    "radius_34kt_sw": (84, 88, 1.0),
    "radius_34kt_nw": (89, 93, 1.0),
    "radius_50kt_ne": (96, 100, 1.0),
    "radius_50kt_se": (101, 105, 1.0),
    "radius_50kt_sw": (106, 110, 1.0),
    "radius_50kt_nw": (111, 115, 1.0),
    "forecast_hours": (116, 118, 1.0),
    "radius_64kt_ne": (130, 134, 1.0),
    "radius_64kt_se": (135, 139, 1.0),
    "radius_64kt_sw": (140, 144, 1.0),
    "radius_64kt_nw": (145, 149, 1.0),
}
#: Bytes holding the C/P source flag of a field.
FLAG_FIELDS: dict[str, int] = {
    "motion_direction_source": 43,
    "motion_speed_source": 47,
    "central_pressure_source": 51,
    "environmental_pressure_source": 56,
    "radius_outer_isobar_source": 61,
    "max_wind_source": 66,
    "storm_depth_source": 93,
}
UNITS = {
    "latitude": "degrees_north",
    "longitude": "degrees_east",
    "forecast_latitude": "degrees_north",
    "forecast_longitude": "degrees_east",
    "motion_direction": "degree",
    "motion_speed": "m s-1",
    "central_pressure": "hPa",
    "environmental_pressure": "hPa",
    "radius_outer_isobar": "km",
    "max_wind": "m s-1",
    "radius_max_wind": "km",
    "forecast_hours": "hour",
    **{n: "km" for n in NUMERIC_FIELDS if n.startswith("radius_")},
}
TEXT_FIELDS = (
    "org",
    "storm_id",
    "atcf_id",
    "storm_name",
    "record_marker",
    "storm_depth",
    "storm_type",
    *FLAG_FIELDS,
)
_ID = re.compile(r"^\d{2}[A-Z]$")


def _number(text: str, scale: float) -> float:
    """A numeric field as a float, negative codes (-9, -99, -999) being missing."""
    try:
        value = float(text)
    except ValueError:
        return float("nan")
    return float("nan") if value < 0 else value * scale


def _position(number: str, hemisphere: str) -> float:
    """Tenths of a degree and a hemisphere letter as signed degrees."""
    try:
        value = int(number) / 10.0
    except ValueError:
        return float("nan")
    return -value if hemisphere in ("S", "W") else value


def parse_vitals_line(line: str, atcf_id: str = "") -> dict | None:
    """One TCVitals message as a row, or None for a line that is not one."""
    line = line.rstrip("\r\n")
    if len(line) < 118 or not _ID.match(line[5:8]):
        return None
    try:
        time = pd.Timestamp(f"{line[19:27]} {line[28:32]}")
    except ValueError:
        return None
    row: dict = {
        "time": time,
        "org": line[0:4].strip(),
        "storm_id": line[5:8],
        "atcf_id": atcf_id,
        "storm_name": line[9:18].strip(),
        "record_marker": line[18:19].strip(),
        "latitude": _position(line[33:36], line[36:37]),
        "longitude": _position(line[38:42], line[42:43]),
        "storm_depth": line[94:95].strip(),
    }
    for name, (start, end, scale) in NUMERIC_FIELDS.items():
        row[name] = _number(line[start:end].strip(), scale)
    row["forecast_latitude"] = (
        _position(line[119:122], line[122:123]) if line[119:122].strip().isdigit() else np.nan
    )
    row["forecast_longitude"] = (
        _position(line[124:128], line[128:129]) if line[124:128].strip().isdigit() else np.nan
    )
    storm_type = line[150:152].strip()
    row["storm_type"] = "" if storm_type == "XX" else storm_type
    priority = line[153:155].strip()
    row["priority"] = _number(priority, 1.0) if priority != "99" else float("nan")
    for name, index in FLAG_FIELDS.items():
        row[name] = line[index : index + 1].strip()
    if row["storm_depth"] == "X":
        row["storm_depth"] = ""
    return row


def read_vitals(path: str | pathlib.Path, atcf_id: str = "") -> List[dict]:
    """Rows of one vitals file, exact duplicate messages dropped, in file order."""
    seen: set[str] = set()
    rows = []
    for line in pathlib.Path(path).read_text(encoding="latin-1").splitlines():
        if line in seen:
            continue
        seen.add(line)
        row = parse_vitals_line(line, atcf_id)
        if row is None:
            if line.strip():
                logger.warning(f"tcvitals: skipping unparseable line {line!r}")
            continue
        rows.append(row)
    return rows


def vitals_to_dataset(rows: List[dict], source: str = ARCHIVE_URL) -> xr.Dataset:
    """Point dataset on ``time`` from parsed rows, sorted by ``(time, storm_id)``."""
    frame = pd.DataFrame(rows).sort_values(["time", "atcf_id", "storm_id"], kind="stable")
    frame = frame.drop_duplicates().reset_index(drop=True)
    data = {}
    for name in frame.columns:
        if name == "time":
            continue
        values = frame[name].to_numpy()
        if name not in TEXT_FIELDS:
            wide = "latitude" in name or "longitude" in name
            values = values.astype("float64" if wide else "float32")
        data[name] = ("time", values, {"units": UNITS[name]} if name in UNITS else {})
    ds = xr.Dataset(
        data,
        coords={"time": ("time", frame["time"].to_numpy().astype("datetime64[ns]"))},
        attrs={
            "title": "NHC tropical cyclone vitals (TCVitals)",
            "source": source,
            "source_url": source,
            "institution": "NOAA National Hurricane Center",
            "license": LICENSE,
            "attribution": CITATION,
            "references": "https://www.emc.ncep.noaa.gov/HWRF/tcvitals-draft.html",
        },
    )
    return widen_string_vars(ds)


def _get(url: str, retries: int = 3) -> requests.Response:
    """GET with a few retries."""
    for attempt in range(retries):
        try:
            response = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=60)
            if response.status_code == 404:
                return response
            response.raise_for_status()
            return response
        except requests.RequestException:
            if attempt == retries - 1:
                raise
    raise RuntimeError("unreachable")


def list_year(year: int, base: str = ARCHIVE_URL) -> List[str]:
    """Names of a year's ``*-tcvitals-arch.dat`` files, or [] when it has no directory."""
    response = _get(f"{base}/{year}/tcvitals/")
    if response.status_code == 404:
        return []
    return sorted(set(re.findall(r'href="([a-z]{2}\d{6}-tcvitals-arch\.dat)"', response.text)))


class TCVitalsProvider(PointObservationProvider):
    """One calendar year of NHC TCVitals messages per partition.

    The year is the year of the message time, so a storm that straddles New Year is split.
    Files are listed by the ATCF year they are filed under, which can lag one year behind.
    """

    name = "tcvitals"
    append_dim = "time"
    store_prefix = "bkr/obs/tc/tcvitals.icechunk"
    partition_freq = "YS"
    guard_memory = False

    def __init__(self, base: str = ARCHIVE_URL, config=None):
        """Set the archive root (overridden in tests)."""
        super().__init__(config=config)
        self.base = base

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the year's per-storm vitals files and return their paths."""
        year = naive_utc(it).year
        paths = []
        # A storm is filed under the year it began, so the previous year's directory holds
        # the January messages of storms that crossed the year boundary.
        for filed in (year - 1, year):
            names = list_year(filed, self.base)
            if not names:
                logger.info(f"{self.name}: no tcvitals directory for {filed}")
                continue
            directory = (
                pathlib.Path(temp_dir) / str(filed)
                if temp_dir
                else self.local_dir("tcvitals", str(filed))
            )
            directory.mkdir(parents=True, exist_ok=True)
            for name in names:
                response = _get(f"{self.base}/{filed}/tcvitals/{name}")
                if response.status_code != 200:
                    raise RuntimeError(f"could not download {name}: HTTP {response.status_code}")
                path = directory / name
                path.write_bytes(response.content)
                paths.append(str(path))
        return paths

    def process(
        self, input_files: List[str], it, temp_dir: pathlib.Path | None = None, **kwargs
    ) -> xr.Dataset:
        """Parse the files into the year's rows, clipped to the partition window."""
        start, end = self.partition_bounds(it)
        rows = []
        for path in input_files:
            rows += read_vitals(path, atcf_id=pathlib.Path(path).name.split("-")[0])
        logger.info(f"{self.name}: {len(rows)} messages from {len(input_files)} files")
        ds = vitals_to_dataset(rows, f"{self.base}/{start.year}/tcvitals/")
        return clip_to_window(ds, start, end)
