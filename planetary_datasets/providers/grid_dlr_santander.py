"""Measured overhead-line conductor temperature and weather, Santander (Universidad de Cantabria).

Three small open Zenodo records, each a 1-minute or 10-minute time series from an
instrumented span on a rooftop in Santander, Spain, usable to validate dynamic line rating
(DLR) thermal models (IEEE 738, CIGRE TB 601) against a measured conductor temperature:

``la125``
    Zenodo 23042616, LA-125 conductor, one 3.5 m span, 2026-04-25 to 2026-09-25, 1 minute,
    219,758 rows. Time is UTC (``timestamp_utc``).
``htls_conductor``
    Zenodo 14274381, a high-temperature low-sag (HTLS) conductor with two conductor
    temperature probes, 1 minute, Excel workbook.
``htls_climate``
    Zenodo 21598700, HTLS conductor with rainfall (AEMET), 10 minute, Excel workbook.

No LA-110 record exists on Zenodo under these authors (searched 2026-12-22).

Layout of the store
-------------------
One store, ``bkr/obs/grid/dlr_santander.icechunk``, with one zarr group per record, each with a
``time`` dimension. Each record is static, so a group is written once in a single
partition (the nominal partition time is :data:`PARTITION`); a group that already holds data
is never touched again. Source variable names are mapped to the ones above, units follow the
source. Missing values stay NaN: nothing is interpolated.

The two workbooks do not state a time zone; their times are stored as published and the
group attribute ``time_zone`` says so. The workbooks list newest first; the store is sorted.
A repeated timestamp keeps its first row.

No credentials are needed.
"""

from __future__ import annotations

import pathlib
import re
import zipfile
from typing import Iterator, List
from xml.etree import ElementTree as ET

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import download_one
from planetary_datasets.common.store import existing_times
from planetary_datasets.providers._timestamps import NaiveUTCPartitions

#: Nominal partition time: every record is one partition.
PARTITION = pd.Timestamp("2000-01-01")
LICENSE_TEXT = (
    "Creative Commons Attribution 4.0 International (CC BY 4.0), "
    "https://creativecommons.org/licenses/by/4.0/legalcode"
)
USER_AGENT = "planetary-datasets (dlr-santander)"
TIME_CHUNK = 65536
_NS = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
_EXCEL_EPOCH = pd.Timestamp("1899-12-30")


def read_xlsx_rows(path, sheet: str = "xl/worksheets/sheet1.xml") -> Iterator[dict[str, object]]:
    """Rows of the first worksheet of an ``.xlsx`` as ``{column letter: value}`` dicts.

    Reads with the standard library (a workbook is a zip of XML) so no spreadsheet package
    is needed. Strings come from the shared-string table, numbers as ``float`` (error cells
    such as ``#DIV/0!`` as text); empty cells are absent from the dict. Rows stream, so a
    150 MB sheet is not held whole.
    """
    with zipfile.ZipFile(path) as z:
        strings: list[str] = []
        if "xl/sharedStrings.xml" in z.namelist():
            root = ET.fromstring(z.read("xl/sharedStrings.xml"))
            strings = ["".join(t.text or "" for t in si.iter(_NS + "t")) for si in root]
        with z.open(sheet) as f:
            for _, el in ET.iterparse(f):
                if el.tag != _NS + "row":
                    continue
                row: dict[str, object] = {}
                for c in el:
                    v = c.find(_NS + "v")
                    if v is None or v.text is None:
                        continue
                    col = re.match(r"[A-Z]+", c.get("r")).group()
                    kind = c.get("t")
                    if kind == "s":
                        row[col] = strings[int(v.text)]
                    elif kind in ("e", "str", "b", "inlineStr"):
                        row[col] = v.text  # an error such as #DIV/0!, or text: not a number
                    else:
                        row[col] = float(v.text)
                el.clear()
                yield row


def excel_times(serial: np.ndarray) -> pd.DatetimeIndex:
    """Excel day serials to timestamps, rounded to the second."""
    return (_EXCEL_EPOCH + pd.to_timedelta(np.asarray(serial, "float64"), unit="D")).round("s")


def _numeric(value) -> float:
    return float(value) if isinstance(value, float) else np.nan


def sheet_frame(path, columns: dict[str, str]) -> pd.DataFrame:
    """Worksheet to a frame indexed by time, columns renamed per ``columns`` (letter -> name).

    The first row whose column A is numeric starts the data; rows above it are headings.
    A text cell in a data row (the source writes ``NULL``) is NaN.
    """
    times, cols = [], {name: [] for name in columns.values()}
    for row in read_xlsx_rows(path):
        stamp = row.get("A")
        if not isinstance(stamp, float):
            continue
        times.append(stamp)
        for letter, name in columns.items():
            cols[name].append(_numeric(row.get(letter)))
    frame = pd.DataFrame(cols, index=excel_times(np.array(times)))
    frame.index.name = "time"
    return frame


def tidy(frame: pd.DataFrame) -> pd.DataFrame:
    """Sorted by time, a repeated timestamp keeping its first row."""
    frame = frame.sort_index(kind="stable")
    return frame[~frame.index.duplicated(keep="first")]


class _DlrSet(NaiveUTCPartitions, BaseProvider):
    """One Zenodo record, written as one group of the shared Santander store."""

    append_dim = "time"
    store_prefix = "bkr/obs/grid/dlr_santander.icechunk"
    names_in_writer = True
    guard_memory = True

    record: str
    filename: str
    title: str
    interval: str
    time_zone: str
    #: variable -> (units, long_name)
    variables: dict[str, tuple[str, str]]
    notes: str = ""
    #: Overridable for tests.
    base_url = "https://zenodo.org/api/records"

    def missing_timesteps(self, desired):
        """The partition, unless this record's group already holds data."""
        desired = list(desired)
        if existing_times(self.get_icechunk_repo(), self.append_dim, self.group).size:
            return []
        return desired

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        if pd.Timestamp(it) != PARTITION:
            return []
        url = f"{self.base_url}/{self.record}/files/{self.filename.replace(' ', '%20')}/content"
        path = download_one(
            url, temp_dir / "source", storage_options={"headers": {"User-Agent": USER_AGENT}}
        )
        if path is None:
            raise RuntimeError(f"{self.name}: download of record {self.record} failed")
        return [str(path)]

    def read(self, path) -> pd.DataFrame:
        """The record's data as a frame indexed by time, columns named as :attr:`variables`."""
        raise NotImplementedError

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        frame = tidy(self.read(input_files[0]))
        logger.info(f"{self.name}: {len(frame)} rows {frame.index[0]} .. {frame.index[-1]}")
        ds = xr.Dataset(
            {name: ("time", frame[name].to_numpy("float32")) for name in self.variables},
            coords={"time": frame.index.to_numpy("datetime64[ns]")},
        )
        for name, (units, long_name) in self.variables.items():
            ds[name].attrs = {"units": units, "long_name": long_name}
        ds.attrs = {
            "title": self.title,
            "source": "Universidad de Cantabria via Zenodo",
            "source_url": f"https://doi.org/10.5281/zenodo.{self.record}",
            "license": LICENSE_TEXT,
            "attribution": f"Universidad de Cantabria. Zenodo record {self.record}, "
            f"https://doi.org/10.5281/zenodo.{self.record}, licensed {LICENSE_TEXT}",
            "citation": f"{self.title}. Zenodo. https://doi.org/10.5281/zenodo.{self.record}",
            "time_zone": self.time_zone,
            "interval": self.interval,
            "site": "Universidad de Cantabria rooftop, Santander, Spain (43.472685 N, 3.799267 W)",
            "notes": self.notes,
        }
        return ds

    def prepare_for_write(self, processed: xr.Dataset) -> xr.Dataset:
        return super().prepare_for_write(processed).chunk({"time": TIME_CHUNK})


class La125Provider(_DlrSet):
    """LA-125 conductor, one span, 1-minute (Zenodo 23042616)."""

    name = "grid-dlr-santander-la125"
    group = "la125"
    record = "23042616"
    filename = "la125_measurements.csv"
    title = "LA-125 Overhead Line Measurements in Santander, Spain"
    interval = "1 min"
    time_zone = "UTC"
    notes = (
        "One 3.5 m span at azimuth 75 deg clockwise from north; 2026-04-25 to 2026-09-25; "
        "missing observations kept missing, no interpolation (as published)."
    )
    variables = {
        "current": ("A", "conductor current"),
        "temperature_conductor": ("degC", "conductor surface temperature"),
        "temperature_ambient": ("degC", "ambient air temperature"),
        "wind_speed": ("m s-1", "wind speed"),
        "wind_direction": ("degree", "wind direction, clockwise from north"),
        "irradiance": ("W m-2", "irradiance"),
        "humidity": ("%", "relative humidity"),
    }

    def read(self, path) -> pd.DataFrame:
        """The CSV as a frame indexed by naive UTC time."""
        frame = pd.read_csv(path)
        frame.index = pd.DatetimeIndex(
            pd.to_datetime(frame.pop("timestamp_utc"), utc=True).dt.tz_localize(None), name="time"
        )
        return frame


class HtlsConductorProvider(_DlrSet):
    """HTLS conductor, two temperature probes, 1-minute (Zenodo 14274381)."""

    name = "grid-dlr-santander-htls-conductor"
    group = "htls_conductor"
    record = "14274381"
    filename = "DATA.xlsx"
    title = "Current and temperature measurements for a HTLS Conductor based in Santander"
    interval = "1 min"
    time_zone = "not stated by the depositors; times as published"
    notes = (
        "High-temperature low-sag conductor. Source columns T1, T2 (conductor temperature "
        "probes), Rad, Current, Tamb, Humidty, Ws, Wdir, Conductor (line azimuth, constant "
        "104 deg), Wind Angle (wind direction minus line azimuth). The source writes NULL "
        "for missing probe readings; stored as NaN. The workbook lists newest first."
    )
    variables = {
        "temperature_conductor_1": ("degC", "conductor temperature, probe T1"),
        "temperature_conductor_2": ("degC", "conductor temperature, probe T2"),
        "irradiance": ("W m-2", "irradiance (source column Rad)"),
        "current": ("A", "conductor current"),
        "temperature_ambient": ("degC", "ambient air temperature"),
        "humidity": ("%", "relative humidity"),
        "wind_speed": ("m s-1", "wind speed"),
        "wind_direction": ("degree", "wind direction"),
        "line_azimuth": ("degree", "azimuth of the line (source column Conductor)"),
        "wind_angle": ("degree", "wind angle to the line, as published"),
    }

    def read(self, path) -> pd.DataFrame:
        """Workbook columns B.. in order as :attr:`variables`."""
        letters = "BCDEFGHIJK"
        return sheet_frame(path, dict(zip(letters, self.variables)))


class HtlsClimateProvider(_DlrSet):
    """HTLS conductor with rainfall, 10-minute (Zenodo 21598700)."""

    name = "grid-dlr-santander-htls-climate"
    group = "htls_climate"
    record = "21598700"
    filename = "HTLS ANC CLIMATE DATA SHEET.xlsx"
    title = "Climate conditions and HTLS measurements"
    interval = "10 min"
    time_zone = "not stated by the depositors; times as published"
    notes = (
        "Sheet headings: rainfall is under AEMET DATA, the rest under STATION'S DATA. "
        "Source columns mm Water, T_Surface, Rad-Sky, Current, T_Air, Humidity, Wind_speed, "
        "Wind_dir, Azimut Line. The depositors give no units for Rad-Sky; the column is kept "
        "as published and can be negative. Current can be slightly negative (offset)."
    )
    variables = {
        "rainfall": ("mm", "rainfall (source column mm Water, AEMET)"),
        "temperature_conductor": ("degC", "conductor surface temperature (T_Surface)"),
        "sky_radiation": ("unspecified", "source column Rad-Sky, units not stated"),
        "current": ("A", "conductor current"),
        "temperature_ambient": ("degC", "air temperature (T_Air)"),
        "humidity": ("%", "relative humidity"),
        "wind_speed": ("m s-1", "wind speed"),
        "wind_direction": ("degree", "wind direction"),
        "line_azimuth": ("degree", "azimuth of the line (source column Azimut Line)"),
    }

    def read(self, path) -> pd.DataFrame:
        """Workbook columns B.. in order as :attr:`variables`."""
        letters = "BCDEFGHIJ"
        return sheet_frame(path, dict(zip(letters, self.variables)))


PROVIDERS = (La125Provider, HtlsConductorProvider, HtlsClimateProvider)
