"""Ember electricity data (generation, demand, emissions, wholesale prices) as dated snapshots.

One row per country/region, date and electricity source along the ragged ``time`` dimension
(the snapshot month, first of month), in ``bkr/obs/energy/ember.icechunk``. Four tables are
stacked, told apart by ``dataset``: ``generation_monthly`` and ``generation_yearly`` (TWh,
share, emissions, capacity; sources include ``Demand``, ``Total generation`` and
``Net imports``; global, countries and regions) and ``price_monthly`` / ``price_daily``
(European day-ahead wholesale price, EUR/MWh). ``date`` is the observation date (the
first of the month, or 1 January for yearly rows). Ember revises past values, so each
snapshot repeats the whole history; take the latest snapshot at or before the time you
want to emulate. Year-on-year columns, hourly prices (``..._hourly.zip``, 3 M rows)
and the emissions share/YoY columns are not stored.

Source: ``https://files.ember-energy.org/public-downloads/`` (links on
https://ember-energy.org/data/monthly-electricity-data/ and the yearly and European price
pages). Only the current month is accepted as a partition because the files hold the latest
release, not an archive.

Licence: "Ember content is released under a Creative Commons Attribution Licence
(CC-BY-4.0)" (https://ember-energy.org/creative-commons/).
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
    naive_utc,
    widen_string_vars,
)

BASE = "https://files.ember-energy.org/public-downloads"
FILES = {
    "generation_monthly": f"{BASE}/generation/outputs/release_generation_monthly_global.csv",
    "generation_yearly": f"{BASE}/generation/outputs/release_generation_yearly_global.csv",
    "price_monthly": f"{BASE}/price/outputs/european_wholesale_electricity_price_data_monthly.csv",
    "price_daily": f"{BASE}/price/outputs/european_wholesale_electricity_price_data_daily.csv",
}
USER_AGENT = "planetary-datasets (ember)"
FIRST_MONTH = "2026-12-01"
LICENSE = (
    "Ember content is released under a Creative Commons Attribution Licence (CC-BY-4.0) "
    "(https://ember-energy.org/creative-commons/)"
)
CITATION = "Ember, Electricity Data (monthly, yearly) and European Wholesale Electricity Price Data, https://ember-energy.org/data/"

RENAME = {
    "Area": "area",
    "ISO 3 code": "iso3",
    "ISO3 Code": "iso3",
    "Country": "area",
    "Area type": "area_type",
    "Electricity source": "source",
    "Continent": "continent",
    "Ember region": "ember_region",
    "Generation (TWh)": "generation_twh",
    "Share of generation (%)": "share_of_generation_pct",
    "Capacity (GW)": "capacity_gw",
    "Emissions (MtCO2e)": "emissions_mtco2e",
    "Emissions intensity (gCO2e/kWh)": "emissions_intensity_gco2e_kwh",
    "Price (EUR/MWhe)": "price_eur_mwh",
    "Is aggregated source": "is_aggregated",
    "EU member": "eu_member",
    "OECD member": "oecd_member",
    "G20 member": "g20_member",
    "G7 member": "g7_member",
    "ASEAN member": "asean_member",
}
TEXT = ["dataset", "area", "iso3", "area_type", "source", "continent", "ember_region"]
FLOAT = {
    "generation_twh": ("TWh", "electricity generation (or demand / net imports for those sources)"),
    "share_of_generation_pct": ("percent", "share of total generation"),
    "capacity_gw": ("GW", "installed capacity (yearly only)"),
    "emissions_mtco2e": ("MtCO2e", "power-sector emissions"),
    "emissions_intensity_gco2e_kwh": ("gCO2e/kWh", "emissions intensity"),
    "price_eur_mwh": ("EUR/MWh", "day-ahead wholesale price"),
}
FLAGS = ["is_aggregated", "eu_member", "oecd_member", "g20_member", "g7_member", "asean_member"]


def snapshot_month(now: pd.Timestamp | None = None) -> pd.Timestamp:
    """First of the current month, UTC."""
    now = pd.Timestamp.now("UTC") if now is None else pd.Timestamp(now)
    return naive_utc(now).normalize().replace(day=1)


def load_table(name: str, path: str) -> pd.DataFrame:
    """One Ember CSV in the unified column layout, ``date`` as a timestamp."""
    raw = pd.read_csv(path)
    raw = raw.rename(columns={"Year": "Date"})
    raw["Date"] = raw["Date"].astype(str)
    if name == "generation_yearly":
        raw["Date"] = raw["Date"] + "-01-01"
    table = raw.rename(columns=RENAME)
    table["date"] = pd.to_datetime(table.pop("Date"))
    table["dataset"] = name
    if name.startswith("price"):
        table["source"] = "Price"
        table["area_type"] = "Country or economy"
    for col in TEXT:
        if col not in table:
            table[col] = ""
    for col in FLOAT:
        if col not in table:
            table[col] = np.nan
    for col in FLAGS:
        if col not in table:
            table[col] = np.nan
    return table[["date", *TEXT, *FLOAT, *FLAGS]]


def to_dataset(table: pd.DataFrame, snapshot: pd.Timestamp, snapshot_date: str) -> xr.Dataset:
    """Stacked tables -> dataset on ``time`` (= snapshot month, repeated)."""
    table = table.sort_values(["dataset", "area", "source", "date"], kind="stable")
    data = {"date": ("time", table["date"].to_numpy("datetime64[ns]"))}
    for name in TEXT:
        data[name] = ("time", table[name].astype(object).fillna("").astype(str).to_numpy(object))
    for name in FLOAT:
        data[name] = ("time", pd.to_numeric(table[name], errors="coerce").to_numpy("float32"))
    for name in FLAGS:
        flag = table[name].astype(float).fillna(-1).to_numpy("int8")
        data[name] = ("time", flag)
    ds = xr.Dataset(data, coords={"time": np.full(len(table), np.datetime64(snapshot, "ns"))})
    for name, (units, long_name) in FLOAT.items():
        ds[name].attrs = {"units": units, "long_name": long_name}
    ds["date"].attrs = {"long_name": "observation date (month or year start)"}
    for name in FLAGS:
        ds[name].attrs = {"flag_values": "-1 unknown, 0 no, 1 yes"}
    ds["time"].attrs = {"long_name": "snapshot month"}
    ds.attrs = {
        "title": "Ember electricity data and European wholesale electricity prices",
        "source": "Ember (https://ember-energy.org/data/)",
        "source_url": "https://ember-energy.org/data/",
        "license": LICENSE,
        "citation": CITATION,
        "attribution": "Ember",
        "snapshot_date": snapshot_date,
        "note": (
            "time is the snapshot month; each snapshot holds the full history of the four "
            "tables named in `dataset`; date is the observation date"
        ),
    }
    return widen_string_vars(ds, 96)


class EmberProvider(PointObservationProvider):
    """One partition per snapshot month; only the current month can be fetched."""

    name = "ember"
    append_dim = "time"
    store_prefix = "bkr/obs/energy/ember.icechunk"
    partition_freq = "MS"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the four CSVs; ``[]`` unless ``it`` is the current month."""
        start, _ = self.partition_bounds(it)
        if start != snapshot_month():
            logger.info(
                f"{start:%Y-%m} is not the current month; Ember serves only the latest release"
            )
            return []
        dest = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("ember")
        paths = []
        for name, url in FILES.items():
            path = dest / f"{name}.csv"
            with requests.get(
                url, headers={"User-Agent": USER_AGENT}, timeout=600, stream=True
            ) as r:
                r.raise_for_status()
                with open(path, "wb") as fh:
                    for block in r.iter_content(1 << 20):
                        fh.write(block)
            paths.append(str(path))
        return paths

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """Stack the CSVs into the snapshot dataset."""
        start, end = self.partition_bounds(it)
        tables = [load_table(pathlib.Path(p).stem, p) for p in input_files]
        ds = to_dataset(
            pd.concat(tables, ignore_index=True),
            start,
            pd.Timestamp.now("UTC").strftime("%Y-%m-%d"),
        )
        return clip_to_window(ds, start, end)
