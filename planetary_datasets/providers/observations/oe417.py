"""DOE OE-417 electric emergency incident and disturbance reports, annual summaries.

One row per reported event, along a ragged ``time`` dimension (event start), in
``bkr/obs/grid/oe417.icechunk``. 2002 onwards; 2000-2001 are PDF only and not ingested.

Source: the annual summary workbooks DOE CESER publishes, now served by the PNNL-run
DOE-417 site: ``https://doe417.pnnl.gov/summaries/<year>_Annual_Summary.xls`` (``.xlsx``
from 2024). The older ``www.oe.netl.doe.gov/OE417_annual_summary.aspx`` page still named in
DOE material no longer resolved when this was written. Nothing is downloaded without a
partition; a year is ingested once, after it ends, since the current year's workbook keeps
changing.

Times are local clock times as the reporter wrote them (events span every US time zone and
the form does not record which), so ``time`` and ``restoration_time`` are not UTC. Where the
reporter gave a date but no readable clock (``Unknown``), the stored time is midnight of that
date and ``time_clock_known`` / ``restoration_clock_known`` are 0. Columns
absent from a year's layout (``alert_criteria`` before 2015, ``nerc_region`` from 2024) are
empty strings; unknown demand loss and customer counts are NaN. The wording of
``event_type`` and ``alert_criteria`` changed over the years and is kept as reported.

Licence: DOE website content "is in the public domain. Public domain information may be
freely distributed and copied, but it is requested that in any subsequent use the
Department of Energy be given appropriate acknowledgement"
(https://www.energy.gov/web-policies). ORNL's OpenEnergyHub lists the 2023 summary as
"Public Domain". Needs ``xlrd`` (``.xls``) and ``openpyxl`` (``.xlsx``).
"""

from __future__ import annotations

import pathlib
import warnings
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    widen_string_vars,
)

BASE_URL = "https://doe417.pnnl.gov/summaries"
USER_AGENT = "planetary-datasets (oe417)"
FIRST_YEAR = 2002
XLSX_FROM = 2024
LICENSE = (
    "Public domain: 'Government information at DOE websites is in the public domain. "
    "Public domain information may be freely distributed and copied, but it is requested "
    "that in any subsequent use the Department of Energy be given appropriate "
    "acknowledgement.' (https://www.energy.gov/web-policies)"
)
ATTRIBUTION = "U.S. Department of Energy, Office of Cybersecurity, Energy Security, and Emergency Response (CESER), OE-417 annual summaries"

#: Output column -> header spellings across the years, matched on lower-case text.
COLUMNS = {
    "began_date": ("date event began", "date began", "date"),
    "began_time": ("time event began", "time began", "time"),
    "restored_date": ("date of restoration", "date restored"),
    "restored_time": ("time of restoration", "time restored"),
    "restoration": ("restoration time", "restoration"),
    "area_affected": ("area affected", "area"),
    "nerc_region": ("nerc region",),
    "alert_criteria": ("alert criteria",),
    "event_type": ("event type", "type of disturbance"),
    "demand_loss_mw": ("demand loss (mw)", "loss (megawatts)"),
    "customers_affected": ("number of customers affected", "customers affected"),
}


def summary_url(year: int) -> str:
    """Download URL of one year's annual summary."""
    return f"{BASE_URL}/{year}_Annual_Summary.{'xlsx' if year >= XLSX_FROM else 'xls'}"


def _header_row(raw: pd.DataFrame) -> int:
    for i in range(min(12, len(raw))):
        cells = [str(v).strip().lower() for v in raw.iloc[i] if str(v) != "nan"]
        if len(cells) >= 5 and any(c.startswith("date") for c in cells):
            return i
    raise ValueError("no header row with a date column found")


def _match(header: list[str]) -> dict[str, int]:
    found: dict[str, int] = {}
    lowered = [h.strip().lower().rstrip("0123456789[] ").strip() for h in header]
    for col, names in COLUMNS.items():
        for name in names:
            if name in lowered and col not in found:
                found[col] = lowered.index(name)
    return found


def _stamp(date: pd.Series, clock: pd.Series | None) -> pd.Series:
    """Combine a date column and an optional clock column; unparseable -> NaT."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # free text such as "8:00 a.m F" is expected
        day = pd.to_datetime(date.astype(str).str.slice(0, 10), errors="coerce", format="mixed")
        if clock is None:
            return day
        text = clock.astype(str).str.strip().str.replace(r"^\d{4}-\d\d-\d\d ", "", regex=True)
        clock_parsed = pd.to_datetime(text, errors="coerce", format="mixed")
    delta = pd.to_timedelta(clock_parsed.dt.strftime("%H:%M:%S"), errors="coerce")
    return day + delta.fillna(pd.Timedelta(0))


def _clock_known(clock: pd.Series | None, index) -> pd.Series:
    """True where the clock text parses; where it does not, ``_stamp`` stores midnight."""
    if clock is None:
        return pd.Series(False, index=index)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        text = clock.astype(str).str.strip().str.replace(r"^\d{4}-\d\d-\d\d ", "", regex=True)
        return pd.to_datetime(text, errors="coerce", format="mixed").notna()


def parse_summary(raw: pd.DataFrame) -> pd.DataFrame:
    """Parse one sheet read with ``header=None`` into a tidy event table.

    Month banner rows, notes and rows whose start date does not parse are dropped.
    """
    start = _header_row(raw)
    header = [str(v) if str(v) != "nan" else "" for v in raw.iloc[start]]
    found = _match(header)
    if "began_date" not in found:
        raise ValueError(f"no event start date column in {header}")
    body = raw.iloc[start + 1 :].reset_index(drop=True)

    def col(name):
        return body.iloc[:, found[name]] if name in found else None

    began = _stamp(col("began_date"), col("began_time"))
    if "restored_date" in found:
        restored = _stamp(col("restored_date"), col("restored_time"))
    elif "restoration" in found:
        restored = _stamp(col("restoration"), col("restoration"))
    else:
        restored = pd.Series(pd.NaT, index=body.index)

    def text(name):
        series = col(name)
        if series is None:
            return pd.Series("", index=body.index)
        return series.astype(str).where(series.notna(), "").str.strip()

    def number(name):
        series = col(name)
        if series is None:
            return pd.Series(np.nan, index=body.index)
        return pd.to_numeric(series, errors="coerce")

    out = pd.DataFrame(
        {
            "time": began,
            "restoration_time": restored,
            "time_clock_known": _clock_known(col("began_time"), body.index),
            "restoration_clock_known": _clock_known(
                col("restored_time") if "restored_date" in found else col("restoration"),
                body.index,
            ),
            "area_affected": text("area_affected"),
            "nerc_region": text("nerc_region"),
            "alert_criteria": text("alert_criteria"),
            "event_type": text("event_type"),
            "demand_loss_mw": number("demand_loss_mw"),
            "customers_affected": number("customers_affected"),
        }
    )
    return out[out["time"].notna()].reset_index(drop=True)


def read_workbook(path: str) -> pd.DataFrame:
    """Read the first sheet of a summary workbook and parse it."""
    engine = "openpyxl" if str(path).endswith("x") else "xlrd"
    return parse_summary(pd.read_excel(path, sheet_name=0, header=None, engine=engine))


def to_dataset(events: pd.DataFrame) -> xr.Dataset:
    """Event table -> dataset on a ragged ``time`` dimension, oldest first."""
    events = events.sort_values("time", kind="stable").reset_index(drop=True)
    ds = xr.Dataset(
        {
            "restoration_time": ("time", events["restoration_time"].to_numpy("datetime64[ns]")),
            "time_clock_known": ("time", events["time_clock_known"].to_numpy("int8")),
            "restoration_clock_known": (
                "time",
                events["restoration_clock_known"].to_numpy("int8"),
            ),
            "area_affected": ("time", events["area_affected"].to_numpy(object)),
            "nerc_region": ("time", events["nerc_region"].to_numpy(object)),
            "alert_criteria": ("time", events["alert_criteria"].to_numpy(object)),
            "event_type": ("time", events["event_type"].to_numpy(object)),
            "demand_loss_mw": ("time", events["demand_loss_mw"].to_numpy("float32")),
            "customers_affected": ("time", events["customers_affected"].to_numpy("float64")),
        },
        coords={"time": events["time"].to_numpy("datetime64[ns]")},
    )
    ds["demand_loss_mw"].attrs = {"long_name": "demand loss", "units": "MW"}
    ds["customers_affected"].attrs = {"long_name": "customers affected", "units": "1"}
    for name in ("time_clock_known", "restoration_clock_known"):
        ds[name].attrs = {
            "long_name": "1 where the clock time was reported, 0 where only the date was "
            "(the stored time is then midnight of that date)"
        }
    ds.attrs = {
        "title": "DOE OE-417 electric emergency incident and disturbance reports",
        "source": "DOE CESER OE-417 annual summaries",
        "source_url": "https://doe417.pnnl.gov/",
        "license": LICENSE,
        "attribution": ATTRIBUTION,
        "time_note": "local clock time as reported, not UTC",
    }
    return widen_string_vars(ds, 256)


class OE417Provider(PointObservationProvider):
    """DOE OE-417 annual summaries, one partition per calendar year."""

    name = "oe417"
    append_dim = "time"
    store_prefix = "bkr/obs/grid/oe417.icechunk"
    partition_freq = "YS"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the year's workbook; ``[]`` when DOE has not published it."""
        year = self.partition_bounds(it)[0].year
        if year < FIRST_YEAR:
            return []
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("oe417")
        dest = dest_dir / pathlib.Path(summary_url(year)).name
        response = requests.get(summary_url(year), headers={"User-Agent": USER_AGENT}, timeout=120)
        if response.status_code == 404 or "html" in response.headers.get("content-type", ""):
            logger.info(f"OE-417 has no summary for {year}")
            return []
        response.raise_for_status()
        dest.write_bytes(response.content)
        return [str(dest)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Parse the workbook and keep the events that started in the year."""
        start, end = self.partition_bounds(it)
        events = pd.concat([read_workbook(path) for path in input_files], ignore_index=True)
        return clip_to_window(to_dataset(events), start, end)
