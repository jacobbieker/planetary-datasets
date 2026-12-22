"""England and Wales Census 2021 bulk tables (ONS via Nomis) as one area table.

Tables TS001 (residence type), TS003 (household composition), TS007A (age, 5-year bands),
TS017 (household size), TS044 (accommodation type), TS045 (cars or vans), TS046 (central
heating) and TS054 (tenure), from ``https://www.nomisweb.co.uk/output/census/2021/``.
Each bulk zip holds one CSV per geography: output area (OA), LSOA, MSOA, lower and upper
tier local authority, region and country. All levels are stored in one ragged table, one
row per area per level on ``time`` (the census date, repeated), with ``area_level``,
``area_code`` and ``area_name`` variables and one count variable per table category,
named ``tsNNN_<category>``. Counts are as published, including ONS disclosure control
(small-cell swapping); coarser levels are published values, not sums of finer ones.

Licence: Open Government Licence v3.0 (Nomis copyright page), source accreditation
"Source: Office for National Statistics".
"""

from __future__ import annotations

import pathlib
import re
import zipfile
from typing import List

import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.download import download_one
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    widen_string_vars,
)

BASE_URL = "https://www.nomisweb.co.uk/output/census/2021"
TABLES = {
    "ts001": "Residence type",
    "ts003": "Household composition",
    "ts007a": "Age",
    "ts017": "Household size",
    "ts044": "Accommodation type",
    "ts045": "Number of cars or vans",
    "ts046": "Type of central heating in household",
    "ts054": "Tenure of household",
}
LEVELS = ("oa", "lsoa", "msoa", "ltla", "utla", "rgn", "ctry")
CENSUS_DATE = "2021-03-21"
USER_AGENT = "planetary-datasets (uk_census2021)"
LICENSE = (
    "Open Government Licence v3.0: under the terms of the Open Government Licence (OGL) and "
    "UK Government Licensing Framework, anyone wishing to use or re-use ONS material, whether "
    "commercially or privately, may do so freely (https://www.nomisweb.co.uk/home/copyright.asp); "
    "users should include a source accreditation to ONS: Source: Office for National Statistics"
)
ATTRIBUTION = (
    "Source: Office for National Statistics. Contains public sector information "
    "licensed under the Open Government Licence v3.0."
)


def slug(header: str, table: str) -> str:
    """Variable name for a CSV column header."""
    text = re.sub(r"; measures: \w+", "", header)
    parts = [p for p in re.split(r"\s*:\s*", text)][1:]
    body = re.sub(r"[^a-z0-9]+", "_", "_".join(parts).lower()).strip("_")
    return f"{table}_{body[:70].rstrip('_')}"


def read_table(zip_path: str, table: str) -> pd.DataFrame:
    """One bulk zip -> rows for every geography level, columns renamed to variables."""
    frames = []
    with zipfile.ZipFile(zip_path) as zf:
        names = {n.rsplit("-", 1)[-1][:-4]: n for n in zf.namelist() if n.endswith(".csv")}
        names["utla"] = names.get("utla") or names.get("ulta")
        for level in LEVELS:
            with zf.open(names[level]) as fh:
                df = pd.read_csv(fh)
            df.insert(0, "area_level", level)
            frames.append(df)
    df = pd.concat(frames, ignore_index=True)
    value_cols = list(df.columns[4:])
    rename = {c: slug(c, table) for c in value_cols}
    if len(set(rename.values())) != len(rename):
        rename = {
            c: f"{table}_{i:02d}_{slug(c, table)[len(table) + 1 :][:50]}"
            for i, c in enumerate(value_cols)
        }
    df = df.rename(columns={"geography": "area_name", "geography code": "area_code", **rename})
    df.attrs["long_names"] = {rename[c]: " ".join(c.split()) for c in value_cols}
    return df.drop(columns="date")


def to_dataset(zips: dict[str, str]) -> xr.Dataset:
    """Merge the tables on (level, code) into one dataset on ``time``."""
    merged, long_names = None, {}
    for table, path in zips.items():
        df = read_table(path, table)
        long_names.update(df.attrs["long_names"])
        if merged is None:
            merged = df
        else:
            names = df[["area_level", "area_code", "area_name"]]
            merged = merged.merge(
                df.drop(columns="area_name"), on=["area_level", "area_code"], how="outer"
            )
            missing = merged["area_name"].isna()
            if missing.any():
                lookup = names.set_index(["area_level", "area_code"])["area_name"]
                keys = pd.MultiIndex.from_frame(merged.loc[missing, ["area_level", "area_code"]])
                merged.loc[missing, "area_name"] = lookup.reindex(keys).to_numpy()
    merged["area_level"] = pd.Categorical(merged["area_level"], LEVELS, ordered=True)
    merged = merged.sort_values(["area_level", "area_code"], kind="stable").reset_index(drop=True)
    n = len(merged)
    data = {
        c: ("time", merged[c].astype(object).fillna("").astype(str).to_numpy(object))
        for c in ("area_level", "area_code", "area_name")
    }
    for col, long_name in long_names.items():
        data[col] = ("time", pd.to_numeric(merged[col]).to_numpy("float64"))
    ds = xr.Dataset(
        data, coords={"time": pd.to_datetime([CENSUS_DATE] * n).to_numpy("datetime64[ns]")}
    )
    for col, long_name in long_names.items():
        ds[col].attrs = {"long_name": long_name, "units": "count"}
    ds["area_level"].attrs = {"long_name": "geography level", "flag_values": ",".join(LEVELS)}
    ds["area_code"].attrs = {"long_name": "ONS geography code (OA21, LSOA21, MSOA21, LAD, ...)"}
    ds["time"].attrs = {"long_name": "census reference date (repeated per area)"}
    ds.attrs = {
        "title": "Census 2021 England and Wales bulk tables (ONS via Nomis)",
        "source": "Office for National Statistics, Census 2021, via Nomis bulk download",
        "source_url": f"{BASE_URL}/",
        "license": LICENSE,
        "attribution": ATTRIBUTION,
        "citation": (
            "Office for National Statistics, Census 2021 "
            "(TS001, TS003, TS007A, TS017, TS044, TS045, TS046, TS054)"
        ),
        "tables": ",".join(TABLES),
        "snapshot_date": CENSUS_DATE,
        "geography_levels": ",".join(LEVELS),
        "note": "England and Wales only; counts include ONS disclosure control",
    }
    return widen_string_vars(ds, 64)


class UKCensus2021Provider(PointObservationProvider):
    """One partition (2021) holding all areas of all levels."""

    name = "uk_census2021"
    append_dim = "time"
    store_prefix = "bkr/obs/demographics/uk_census2021.icechunk"
    partition_freq = "YS"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the bulk zips; ``[]`` for any year but 2021."""
        if pd.Timestamp(it).year != 2021:
            return []
        dest_dir = (
            pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("uk_census2021")
        )
        paths = []
        for table in TABLES:
            url = f"{BASE_URL}/census2021-{table}.zip"
            path = download_one(
                url, dest_dir / f"census2021-{table}.zip",
                storage_options={"headers": {"User-Agent": USER_AGENT}},
            )  # fmt: skip
            if path is None:
                raise RuntimeError(f"could not download {url}")
            paths.append(str(path))
        return paths

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """Merge the zips into the area table."""
        zips = {pathlib.Path(p).stem.split("-")[-1]: p for p in input_files}
        start, end = self.partition_bounds(it)
        ds = to_dataset({t: zips[t] for t in TABLES})
        logger.info(f"census 2021: {ds.sizes['time']} area rows, {len(ds.data_vars)} variables")
        return clip_to_window(ds, start, end)
