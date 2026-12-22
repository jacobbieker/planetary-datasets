"""CPUC Public Safety Power Shutoff (PSPS) events from the utilities' post-season data reports.

One row per de-energization event, along a ragged ``time`` dimension (first de-energization,
in UTC), in ``bkr/obs/grid/cpuc_psps.icechunk``. Each California IOU (PG&E, SCE, SDG&E), Liberty
and PacifiCorp files an annual Post-Season Data Report workbook with the CPUC; its
``Dashboard`` sheet holds one column per event and one numbered metric per row (the
same 32 metrics since 2021). Those columns become rows here. Which workbooks exist per
season is listed in :data:`WORKBOOKS`, copied from
https://www.cpuc.ca.gov/consumer-support/psps/utility-company-psps-reports-post-event-and-post-season
(file names are irregular, so they cannot be derived). Seasons 2021-2025 are covered.

Times in the workbooks are California local time; ``time`` and ``restoration_time`` are
converted to UTC. Metrics a utility reports as text ("NA", "Refer to remark") are NaN. The
2021 submissions "have not been reviewed or evaluated by the CPUC" (CPUC page).

Licence: the CPUC site states "In general, information presented on this web site, unless
otherwise indicated, is considered in the public domain. It may be distributed or copied as
permitted by law." (https://www.cpuc.ca.gov/about-cpuc/conditions-of-use). The figures are
utility filings; no dataset-specific licence is given, and ORNL OpenEnergyHub records "No
license, or terms of use, asserted by data producer". Treat as opt-in research data: it has
no default schedule. Needs ``openpyxl``.
"""

from __future__ import annotations

import datetime as dt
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
    widen_string_vars,
)

USER_AGENT = "planetary-datasets (cpuc-psps)"
_PSDR = (
    "https://www.cpuc.ca.gov/-/media/cpuc-website/divisions/safety-and-enforcement-division/"
    "reports/psdrs-post-season-data-reports/"
)
#: season -> utility -> workbook URL.
WORKBOOKS: dict[int, dict[str, str]] = {
    2021: {
        "PG&E": _PSDR + "copy-of-pge_psdr_4-1-2022---data-report_public.xlsx",
        "SDG&E": _PSDR + "copy-of-public_sdge_psdr_4-1-2022.xlsx",
        "SCE": _PSDR + "copy-of-public_sce_psdr_4-1-2022.xlsx",
        "PacifiCorp": _PSDR + "copy-of-pacificorp_psdr_4-1-2022---redacted.xlsx",
    },
    2022: {"SCE": _PSDR + "sce-2022-psdr.xlsx"},
    2023: {
        "PG&E": _PSDR + "pge_psdr_3-1-2024_public.xlsx",
        "SDG&E": _PSDR + "sdge_psdr_public_4-1-2024.xlsx",
        "SCE": _PSDR + "public_-sce_psdr_4-1-2024.xlsx",
    },
    2024: {
        "PG&E": _PSDR + "pge_psdr_2024_public.xlsx",
        "SDG&E": _PSDR + "sdge_psdr_public_4-1-2025.xlsx",
        "SCE": _PSDR + "01_public_sce_psdr_5-1-20251.xlsx",
        "Liberty": _PSDR + "liberty_psdr_5-01-2025.xlsx",
    },
    2025: {
        "PG&E": _PSDR + "pge_psdr_2025_public.xlsx",
        "SDG&E": _PSDR + "sdge_psdr_3-16-2026_public.xlsx",
        "SCE": _PSDR + "public_sce_psdr_3-2-2026.xlsx",
        "Liberty": _PSDR + "liberty_psdr_03-01-2026.xlsx",
    },
}
LICENSE = (
    "CPUC Conditions of Use: 'In general, information presented on this web site, unless "
    "otherwise indicated, is considered in the public domain. It may be distributed or "
    "copied as permitted by law.' (https://www.cpuc.ca.gov/about-cpuc/conditions-of-use). "
    "Utility-filed data; no dataset-specific licence stated. Opt-in research use."
)
LOCAL_TZ = "America/Los_Angeles"

#: Dashboard metric number -> (variable, units). Metrics 1-5 and 16, 27, 29, 30 are text.
METRICS = {
    6: ("hours_deenergized", "h"),
    8: ("accounts_notified", "1"),
    10: ("accounts_deenergized", "1"),
    11: ("accounts_residential_deenergized", "1"),
    12: ("accounts_mbl_notified", "1"),
    13: ("accounts_mbl_deenergized", "1"),
    14: ("accounts_life_support", "1"),
    15: ("accounts_afn", "1"),
    19: ("counties_deenergized", "1"),
    20: ("tribes_deenergized", "1"),
    21: ("accounts_cfci", "1"),
    22: ("transmission_circuits", "1"),
    24: ("transmission_line_miles", "mile"),
    25: ("distribution_circuits", "1"),
    26: ("distribution_line_miles", "mile"),
    31: ("damages", "1"),
    32: ("hazards", "1"),
}
_NUMBERED = re.compile(r"^\s*(\d{1,2})\s*\.")


def _combine(day, clock) -> pd.Timestamp:
    """Date cell plus clock cell (a time, or a full datetime) as a naive local timestamp."""
    day = pd.to_datetime(day, errors="coerce", format="mixed")
    if pd.isna(day):
        return pd.NaT
    if isinstance(clock, dt.time):
        clock = dt.datetime.combine(dt.date(2000, 1, 1), clock)
    clock = pd.to_datetime(clock, errors="coerce", format="mixed")
    if pd.isna(clock):
        return day.normalize()
    return day.normalize() + pd.Timedelta(
        hours=int(clock.hour), minutes=int(clock.minute), seconds=int(clock.second)
    )


def _to_utc(stamp: pd.Timestamp) -> pd.Timestamp:
    if pd.isna(stamp):
        return pd.NaT
    local = stamp.tz_localize(LOCAL_TZ, ambiguous=True, nonexistent="shift_forward")
    return local.tz_convert("UTC").tz_localize(None)


def parse_dashboard(raw: pd.DataFrame, utility: str) -> pd.DataFrame:
    """Turn a ``Dashboard`` sheet (read with ``header=None``) into one row per event.

    Event columns are those whose ``Event Name`` cell is filled; the template's ``EXAMPLE``
    column, trendlines and annual totals are skipped.
    """
    labels = raw.iloc[:, 0].astype(str)
    numbered = {}
    for i, label in labels.items():
        m = _NUMBERED.match(label)
        if m and int(m.group(1)) not in numbered:
            numbered[int(m.group(1))] = i
    if not {1, 2, 3, 4, 5} <= set(numbered):
        raise ValueError("dashboard has no event summary rows 1-5")
    top = raw.iloc[numbered[1]]
    heads = raw.iloc[: numbered[1]].astype(str).agg(" ".join, axis=0)
    rows = []
    for col in range(1, raw.shape[1]):
        name = top.iloc[col]
        if pd.isna(name) or re.search(r"example|trend|annual|cumulative", heads.iloc[col], re.I):
            continue
        began = _combine(raw.iat[numbered[2], col], raw.iat[numbered[3], col])
        ended = _combine(raw.iat[numbered[4], col], raw.iat[numbered[5], col])
        if pd.isna(began):
            continue
        row = {
            "time": _to_utc(began),
            "restoration_time": _to_utc(ended),
            "utility": utility,
            "event_name": (
                f"{name:%Y-%m-%d}"
                if isinstance(name, (dt.date, dt.datetime))
                else str(name).strip()
            ),
        }
        for number, (var, _) in METRICS.items():
            cell = raw.iat[numbered[number], col] if number in numbered else np.nan
            row[var] = pd.to_numeric(cell, errors="coerce")
        rows.append(row)
    return pd.DataFrame(rows)


def read_workbook(path: str, utility: str) -> pd.DataFrame:
    """Parse the ``Dashboard`` sheet of a post-season data report workbook."""
    sheets = pd.ExcelFile(path, engine="openpyxl")
    name = next(s for s in sheets.sheet_names if "dashboard" in s.lower())
    return parse_dashboard(sheets.parse(name, header=None), utility)


def to_dataset(events: pd.DataFrame) -> xr.Dataset:
    """Event table -> dataset on a ragged ``time`` dimension, oldest first."""
    events = events.sort_values(["time", "utility"], kind="stable").reset_index(drop=True)
    data = {
        "restoration_time": ("time", events["restoration_time"].to_numpy("datetime64[ns]")),
        "utility": ("time", events["utility"].to_numpy(object)),
        "event_name": ("time", events["event_name"].to_numpy(object)),
    }
    for var, units in METRICS.values():
        data[var] = ("time", events[var].to_numpy("float64"))
    ds = xr.Dataset(data, coords={"time": events["time"].to_numpy("datetime64[ns]")})
    for var, units in METRICS.values():
        ds[var].attrs = {"units": units}
    ds.attrs = {
        "title": "CPUC PSPS events from utility post-season data reports",
        "source": "CPUC PSPS Post-Season Data Reports (Dashboard sheet)",
        "source_url": "https://www.cpuc.ca.gov/consumer-support/psps/utility-company-psps-reports-post-event-and-post-season",
        "license": LICENSE,
        "attribution": "California Public Utilities Commission; data filed by PG&E, SCE, SDG&E, Liberty, PacifiCorp",
        "time_note": "first de-energization and last restoration, converted from California local time to UTC",
    }
    return widen_string_vars(ds, 128)


class CPUCPSPSProvider(PointObservationProvider):
    """CPUC PSPS post-season data reports, one partition per season (calendar year)."""

    name = "cpuc_psps"
    append_dim = "time"
    store_prefix = "bkr/obs/grid/cpuc_psps.icechunk"
    partition_freq = "YS"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the season's workbooks as ``<utility>.xlsx``; ``[]`` when none are listed."""
        year = self.partition_bounds(it)[0].year
        urls = WORKBOOKS.get(year, {})
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("cpuc_psps")
        paths = []
        for utility, url in urls.items():
            dest = dest_dir / f"{year}_{re.sub(r'[^A-Za-z]', '', utility)}.xlsx"
            response = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=300)
            response.raise_for_status()
            dest.write_bytes(response.content)
            paths.append(str(dest))
        if not paths:
            logger.info(f"no PSPS post-season workbooks listed for {year}")
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Parse each workbook and keep events that started in the season's year."""
        year = self.partition_bounds(it)[0].year
        by_name = {re.sub(r"[^A-Za-z]", "", u): u for u in WORKBOOKS.get(year, {})}
        frames = [
            read_workbook(p, by_name[pathlib.Path(p).stem.split("_", 1)[1]]) for p in input_files
        ]
        events = pd.concat([f for f in frames if not f.empty], ignore_index=True)
        start, end = self.partition_bounds(it)
        return clip_to_window(to_dataset(events), start, end)
