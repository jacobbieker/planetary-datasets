"""Ember hourly European day-ahead wholesale electricity prices (``bkr/obs/energy/ember_prices_hourly.icechunk``).

One row per country and UTC hour along the ragged ``time`` dimension, taken from the
``all_countries.csv`` member of Ember's ``european_wholesale_electricity_price_data_hourly.zip``
(``Datetime (UTC)``, ``Datetime (Local)``, ``Price (EUR/MWhe)``). Monthly partitions of the
observation time; only complete months are written, from the latest release of the file
(Ember interpolates missing values and may revise the recent past, so a written month is
not revised later). Sibling of ``ember.icechunk``, which holds the monthly/daily tables.

Resolution: the file is hourly throughout. Ember states that in countries with a 15-minute
and a 60-minute exchange the average is taken, and the file has no sub-hourly stamps after
the day-ahead market moved to 15-minute products (2025-10-01). ``resolution_minutes`` is
the spacing of the stamps of that country in the written window (60 here, 15 if Ember ever
publishes sub-hourly rows), so the native resolution is kept either way. Countries start
at different dates (e.g. Germany 2015-01, Kosovo 2024-01, Moldova 2025-12) and have gaps.

Source: https://files.ember-energy.org/public-downloads/price/outputs/european_wholesale_electricity_price_data_hourly.zip
(page https://ember-energy.org/data/european-wholesale-electricity-price-data/; data from
ENTSO-E, EMR (UK) and SEMOpx (Ireland)).

Licence: "Ember content is released under a Creative Commons Attribution Licence
(CC-BY-4.0)" (https://ember-energy.org/creative-commons/).
"""

from __future__ import annotations

import pathlib
import zipfile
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

URL = (
    "https://files.ember-energy.org/public-downloads/price/outputs/"
    "european_wholesale_electricity_price_data_hourly.zip"
)
MEMBER = "all_countries.csv"
USER_AGENT = "planetary-datasets (ember prices hourly)"
FIRST_MONTH = "2015-01-01"
LICENSE = (
    "Ember content is released under a Creative Commons Attribution Licence (CC-BY-4.0) "
    "(https://ember-energy.org/creative-commons/)"
)
CITATION = (
    "Ember, European Wholesale Electricity Price Data (hourly), "
    "https://ember-energy.org/data/european-wholesale-electricity-price-data/"
)
RENAME = {
    "Country": "country",
    "ISO3 Code": "iso3",
    "Datetime (UTC)": "time",
    "Datetime (Local)": "local_time",
    "Price (EUR/MWhe)": "price_eur_mwh",
}


def load_table(path: str) -> pd.DataFrame:
    """Ember hourly CSV -> sorted, deduplicated frame with ``resolution_minutes``."""
    table = pd.read_csv(path).rename(columns=RENAME)
    table["time"] = pd.to_datetime(table["time"])
    table["local_time"] = pd.to_datetime(table["local_time"])
    table = table.drop_duplicates(["country", "time"], keep="last")
    table = table.sort_values(["time", "country"], kind="stable").reset_index(drop=True)
    return table[["time", "country", "iso3", "local_time", "price_eur_mwh"]]


def resolution_minutes(table: pd.DataFrame) -> np.ndarray:
    """Per row, the smallest gap (minutes, at most 60) to the neighbouring stamps of its country."""
    out = np.full(len(table), 60, dtype="int16")
    for _, idx in table.groupby("country").indices.items():
        stamps = table["time"].to_numpy("datetime64[s]")[idx].astype("int64")
        gaps = np.diff(stamps) // 60
        if gaps.size == 0:
            continue
        step = np.minimum(np.r_[gaps, gaps[-1]], np.r_[gaps[0], gaps])
        out[idx] = np.clip(step, 1, 60)
    return out


def to_dataset(table: pd.DataFrame, snapshot_date: str) -> xr.Dataset:
    """Frame -> dataset on ``time`` (observation hour, repeated across countries)."""
    ds = xr.Dataset(
        {
            "country": ("time", table["country"].astype(str).to_numpy(object)),
            "iso3": ("time", table["iso3"].fillna("").astype(str).to_numpy(object)),
            "local_time": ("time", table["local_time"].to_numpy("datetime64[ns]")),
            "price_eur_mwh": (
                "time",
                pd.to_numeric(table["price_eur_mwh"], errors="coerce").to_numpy("float32"),
            ),
            "resolution_minutes": ("time", resolution_minutes(table)),
        },
        coords={"time": table["time"].to_numpy("datetime64[ns]")},
    )
    ds["price_eur_mwh"].attrs = {"units": "EUR/MWh", "long_name": "day-ahead wholesale price"}
    ds["resolution_minutes"].attrs = {
        "units": "minutes",
        "long_name": "spacing of this country's stamps in the written window (Ember: hourly average)",
    }
    ds["local_time"].attrs = {"long_name": "wall-clock time of the country as published (not UTC)"}
    ds["time"].attrs = {"long_name": "start of the price interval, UTC"}
    ds.attrs = {
        "title": "Ember hourly European day-ahead wholesale electricity prices",
        "source": "Ember (https://ember-energy.org/data/european-wholesale-electricity-price-data/)",
        "source_url": URL,
        "license": LICENSE,
        "license_url": "https://ember-energy.org/creative-commons/",
        "citation": CITATION,
        "attribution": "Ember (data from ENTSO-E, EMR and SEMOpx)",
        "snapshot_date": snapshot_date,
        "note": (
            "hourly averages; 15-minute day-ahead products (from 2025-10-01) are averaged by "
            "Ember; per-country start dates differ; Ember interpolates missing values"
        ),
    }
    return widen_string_vars(ds, 96)


class EmberPricesHourlyProvider(PointObservationProvider):
    """One partition per complete observation month."""

    name = "ember_prices_hourly"
    append_dim = "time"
    store_prefix = "bkr/obs/energy/ember_prices_hourly.icechunk"
    partition_freq = "MS"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the zip and extract the compiled CSV; ``[]`` for the current/future month."""
        start, end = self.partition_bounds(it)
        if end > pd.Timestamp.now("UTC").tz_localize(None):
            logger.info(f"{start:%Y-%m} is not complete yet; skipping")
            return []
        dest = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("ember_prices")
        archive = dest / "hourly.zip"
        with requests.get(URL, headers={"User-Agent": USER_AGENT}, timeout=600, stream=True) as r:
            r.raise_for_status()
            with open(archive, "wb") as fh:
                for block in r.iter_content(1 << 20):
                    fh.write(block)
        with zipfile.ZipFile(archive) as zf:
            with zf.open(MEMBER) as src, open(dest / MEMBER, "wb") as out:
                while block := src.read(1 << 20):
                    out.write(block)
        archive.unlink()
        return [str(dest / MEMBER)]

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """Rows of the month, sorted by time."""
        start, end = self.partition_bounds(it)
        table = load_table(input_files[0])
        table = table[(table["time"] >= start) & (table["time"] < end)]
        ds = to_dataset(table, pd.Timestamp.now("UTC").strftime("%Y-%m-%d"))
        return clip_to_window(ds, start, end)
