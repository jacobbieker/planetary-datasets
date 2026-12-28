"""US ACS 5-year tract tables from the keyless table-based summary file.

Tables B01001 (age/sex), B11001 (households), B19013 (median household income), B25001
(housing units), B25003 (tenure), B25024 (units in structure), B25034 (year built) and
B25040 (house heating fuel), estimate and margin of error, for every census tract (summary
level 140) in ``bkr/obs/demographics/acs5_tract.icechunk``.

Layout: a ragged table on ``time`` (the vintage, the first day of the 5-year period's last
year), one row per tract per vintage, with ``geoid`` (``1400000US`` + 11-digit FIPS),
``state_fips``, ``county_fips`` and one float32 variable per table cell: ``B25040_E002``
(estimate) and ``B25040_M002`` (margin of error). Census
annotation codes (e.g. -666666666, no sample) are stored as NaN. Vintages available from the
table-based summary file: 2021 onward. Tract boundaries change between vintages: join on
``geoid`` within a vintage.

Source: https://www2.census.gov/programs-surveys/acs/summary_file/<vintage>/table-based-SF/
(no key; ``api.census.gov`` is not used). Licence: U.S. Census Bureau statistical product,
a U.S. Government work (17 U.S.C. 105), public domain; cite the Census Bureau.
"""

from __future__ import annotations

import pathlib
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

BASE = "https://www2.census.gov/programs-surveys/acs/summary_file"
USER_AGENT = "planetary-datasets (acs5-tract)"
FIRST_VINTAGE = "2021-01-01"
TABLES = ("b01001", "b11001", "b19013", "b25001", "b25003", "b25024", "b25034", "b25040")
TRACT_PREFIX = "1400000US"
#: Census annotation sentinels (-666666666 etc.) are all at or below this.
SENTINEL_MAX = -222222222
LICENSE = (
    "U.S. Census Bureau American Community Survey 5-year estimates: a statistical product of "
    "a U.S. federal agency, a U.S. Government work in the public domain (17 U.S.C. 105)."
)
CITATION = (
    "U.S. Census Bureau, American Community Survey 5-Year Estimates, Table-Based Summary File, "
    "https://www.census.gov/programs-surveys/acs/data/summary-file.html"
)


def base_url(vintage: int) -> str:
    """Directory of the vintage's 5-year table files."""
    return f"{BASE}/{vintage}/table-based-SF"


def tract_lines(url: str, dest: pathlib.Path) -> pathlib.Path:
    """Stream one table file, keeping the header and tract rows only."""
    with requests.get(url, headers={"User-Agent": USER_AGENT}, stream=True, timeout=(30, 300)) as r:
        r.raise_for_status()
        with open(dest, "w", encoding="utf-8") as out:
            first = True
            for raw in r.iter_lines(chunk_size=1 << 20):
                line = raw.decode("utf-8", "replace")
                if first or line.startswith(TRACT_PREFIX):
                    out.write(line + "\n")
                first = False
    return dest


def read_tract_table(path: str) -> pd.DataFrame:
    """A filtered table file as a frame indexed by GEO_ID, annotation codes as NaN."""
    df = pd.read_csv(path, sep="|", dtype={"GEO_ID": str}, na_values=[""], low_memory=False)
    df = df.set_index("GEO_ID")
    df = df.apply(pd.to_numeric, errors="coerce")
    return df.mask(df <= SENTINEL_MAX)


def shell_names(vintage: int) -> dict[str, str]:
    """Cell id (``B25040_001``) -> label, from the vintage's table shells; empty on failure."""
    url = f"{base_url(vintage)}/documentation/ACS{vintage}5YR_Table_Shells.txt"
    try:
        r = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=120)
        r.raise_for_status()
    except requests.RequestException as exc:
        logger.warning(f"table shells unavailable: {exc}")
        return {}
    names = {}
    for line in r.text.splitlines()[1:]:
        f = line.split("|")
        if len(f) > 6 and f[0].lower() in TABLES:
            names[f[3]] = f"{f[5]}: {f[4]}"
    return names


def to_dataset(
    frame: pd.DataFrame, vintage: int, names: dict[str, str] | None = None
) -> xr.Dataset:
    """Tract frame (index GEO_ID) -> dataset on ``time`` (one row per tract)."""
    frame = frame.sort_index()
    geoid = frame.index.astype(str).to_numpy(object)
    stamp = np.datetime64(f"{vintage}-01-01", "ns")
    data = {
        "geoid": ("time", geoid),
        "state_fips": ("time", np.array([g[9:11] for g in geoid], dtype=object)),
        "county_fips": ("time", np.array([g[9:14] for g in geoid], dtype=object)),
    }
    for col in frame.columns:
        data[col] = ("time", frame[col].to_numpy("float32"))
    ds = xr.Dataset(data, coords={"time": np.full(len(geoid), stamp, dtype="datetime64[ns]")})
    for col in frame.columns:
        cell = col.replace("_E", "_").replace("_M", "_")
        kind = "margin of error (90%)" if "_M" in col else "estimate"
        label = (names or {}).get(cell, "")
        ds[col].attrs = {"long_name": f"{label} ({kind})".strip(), "table": col.split("_")[0]}
    ds["time"].attrs = {"long_name": "ACS 5-year vintage (January 1 of the last year)"}
    ds["geoid"].attrs = {"long_name": "tract GEO_ID, 1400000US + state+county+tract FIPS"}
    ds.attrs = {
        "title": (
            "ACS 5-year tract tables "
            "(B01001, B11001, B19013, B25001, B25003, B25024, B25034, B25040)"
        ),
        "source": "U.S. Census Bureau ACS table-based summary file",
        "source_url": f"{base_url(vintage)}/data/5YRData/",
        "license": LICENSE,
        "citation": CITATION,
        "attribution": "U.S. Census Bureau, American Community Survey",
        "snapshot_date": pd.Timestamp.now("UTC").strftime("%Y-%m-%d"),
        "note": "one row per tract per vintage; annotation codes (<= -222222222) are NaN",
    }
    return widen_string_vars(ds, 32)


class ACS5TractProvider(PointObservationProvider):
    """One partition per ACS 5-year vintage."""

    name = "acs5-tract"
    append_dim = "time"
    store_prefix = "bkr/obs/demographics/acs5_tract.icechunk"
    partition_freq = "YS"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the tract rows of every table; ``[]`` if the vintage is unpublished."""
        year = self.partition_bounds(it)[0].year
        dest = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("acs5", str(year))
        paths = []
        for table in TABLES:
            url = f"{base_url(year)}/data/5YRData/acsdt5y{year}-{table}.dat"
            try:
                paths.append(str(tract_lines(url, dest / f"{table}.dat")))
            except requests.HTTPError as exc:
                if exc.response is not None and exc.response.status_code == 404:
                    logger.info(f"ACS {year} 5-year not published ({url})")
                    return []
                raise
        return paths

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """Join the tables on GEO_ID into the vintage's dataset."""
        start, end = self.partition_bounds(it)
        frames = [read_tract_table(p) for p in input_files]
        frame = pd.concat(frames, axis=1, join="outer")
        ds = to_dataset(frame, start.year, shell_names(start.year))
        return clip_to_window(ds, start, end)
