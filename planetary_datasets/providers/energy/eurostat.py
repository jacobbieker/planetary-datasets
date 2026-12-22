"""Eurostat energy, economy and NUTS-3 demographic tables as dated snapshots (SDMX 2.1 API).

Two stores, each a long table (one row per observation) along the ragged ``time``
dimension (the snapshot month, first of month):

* ``bkr/obs/energy/eurostat_energy.icechunk``: ``nrg_chdd_a`` / ``nrg_chdd_m`` (annual and
  monthly heating and cooling degree days, country and NUTS-2), ``nrg_pc_204`` / ``nrg_pc_205``
  (household / non-household electricity prices, half-yearly) and ``sts_inpr_m`` (industrial
  production index, 2021=100, seasonally adjusted, sections B-D, C and D).
* ``bkr/obs/demographics/eurostat_nuts.icechunk``: ``nama_10r_3gdp`` (GDP by NUTS 3) and
  ``demo_r_pjangrp3`` (population by sex and age group, NUTS 3).

``dataset`` names the table, ``date`` is the start of the observation period, ``period`` the
raw TIME_PERIOD, and the dimension columns (``unit``, ``indic_nrg``, ``siec``, ``nrg_cons``,
``tax``, ``currency``, ``indic_bt``, ``nace_r2``, ``s_adj``, ``sex``, ``age``) hold the SDMX
codes (empty where a table lacks the dimension). ``value`` is OBS_VALUE, ``flag`` OBS_FLAG.
Eurostat revises past values, so each snapshot repeats the full tables; only the current
month can be fetched.

Source: ``https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/<code>?format=SDMX-CSV``.

Licence (https://ec.europa.eu/eurostat/help/copyright-notice): "Reuse of statistical data,
metadata, publications, and other dissemination tools published on this website for
commercial or non-commercial purposes is authorised provided the source is acknowledged."
The exceptions (data for countries other than EU, EFTA and acceding/candidate countries,
third-party data, some trade data) do not occur in these tables.
"""

from __future__ import annotations

import io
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

API = "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data"
USER_AGENT = "planetary-datasets (eurostat)"
FIRST_MONTH = "2026-12-01"
LICENSE = (
    "Eurostat: reuse of statistical data for commercial or non-commercial purposes is "
    "authorised provided the source is acknowledged "
    "(https://ec.europa.eu/eurostat/help/copyright-notice)"
)
ENERGY_TABLES = {
    "nrg_chdd_a": "nrg_chdd_a",
    "nrg_chdd_m": "nrg_chdd_m",
    "nrg_pc_204": "nrg_pc_204",
    "nrg_pc_205": "nrg_pc_205",
    "sts_inpr_m": "sts_inpr_m/M.PRD.B-D+C+D.SCA.I21.",
}
NUTS_TABLES = {"nama_10r_3gdp": "nama_10r_3gdp", "demo_r_pjangrp3": "demo_r_pjangrp3"}
DIMS = [
    "freq", "geo", "unit", "indic_nrg", "siec", "nrg_cons", "tax", "currency",
    "indic_bt", "nace_r2", "s_adj", "sex", "age",
]  # fmt: skip


def snapshot_month(now=None) -> pd.Timestamp:
    """First of the current month, UTC."""
    now = pd.Timestamp.now("UTC") if now is None else pd.Timestamp(now)
    return naive_utc(now).normalize().replace(day=1)


def period_start(period: pd.Series) -> pd.Series:
    """TIME_PERIOD (``2011``, ``2011-03``, ``2011-S2``, ``2011-Q3``) -> first day."""
    p = period.astype(str)
    year = p.str.slice(0, 4)
    rest = p.str.slice(5)
    month = pd.Series("01", index=p.index)
    month[rest.str.fullmatch(r"\d\d")] = rest
    month[rest.str.fullmatch(r"S2")] = "07"
    q = rest.str.fullmatch(r"Q\d")
    month[q] = (rest[q].str.slice(1).astype(int) * 3 - 2).astype(str).str.zfill(2)
    return pd.to_datetime(year + "-" + month + "-01", errors="coerce")


def load_table(name: str, path: str) -> pd.DataFrame:
    """One SDMX-CSV file in the unified column layout."""
    raw = pd.read_csv(path, dtype=str, keep_default_na=False)
    table = pd.DataFrame(index=raw.index)
    table["dataset"] = name
    table["date"] = period_start(raw["TIME_PERIOD"])
    table["period"] = raw["TIME_PERIOD"]
    for dim in DIMS:
        table[dim] = raw[dim] if dim in raw else ""
    table["value"] = pd.to_numeric(raw["OBS_VALUE"], errors="coerce")
    table["flag"] = raw["OBS_FLAG"] if "OBS_FLAG" in raw else ""
    return table


def to_dataset(table: pd.DataFrame, snapshot: pd.Timestamp, attrs: dict) -> xr.Dataset:
    """Stacked tables -> dataset on ``time`` (= snapshot month, repeated)."""
    table = table.sort_values(["dataset", "geo", "date"], kind="stable")
    data = {"date": ("time", table["date"].to_numpy("datetime64[ns]"))}
    for name in ["dataset", "period", *DIMS, "flag"]:
        data[name] = ("time", table[name].astype(object).fillna("").astype(str).to_numpy(object))
    data["value"] = ("time", table["value"].to_numpy("float64"))
    ds = xr.Dataset(data, coords={"time": np.full(len(table), np.datetime64(snapshot, "ns"))})
    ds["date"].attrs = {"long_name": "start of the observation period"}
    ds["value"].attrs = {"long_name": "OBS_VALUE; unit in `unit`"}
    ds["time"].attrs = {"long_name": "snapshot month"}
    ds.attrs = {
        **attrs,
        "source": "Eurostat SDMX 2.1 dissemination API",
        "source_url": "https://ec.europa.eu/eurostat/web/main/data/web-services",
        "license": LICENSE,
        "attribution": "Source: Eurostat (online data codes in `dataset`)",
        "snapshot_date": pd.Timestamp.now("UTC").strftime("%Y-%m-%d"),
        "note": "time is the snapshot month; each snapshot holds the full tables",
    }
    return widen_string_vars(ds, 48)


class _EurostatProvider(PointObservationProvider):
    """One partition per snapshot month; only the current month can be fetched."""

    append_dim = "time"
    partition_freq = "MS"
    tables: dict = {}
    title = ""

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the SDMX-CSV tables; ``[]`` unless ``it`` is the current month."""
        start, _ = self.partition_bounds(it)
        if start != snapshot_month():
            logger.info(f"{start:%Y-%m} is not the current month; Eurostat serves the latest data")
            return []
        dest = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir(self.name)
        paths = []
        for name, key in self.tables.items():
            path = dest / f"{name}.csv"
            url = f"{API}/{key}?format=SDMX-CSV"
            with requests.get(
                url, headers={"User-Agent": USER_AGENT}, timeout=900, stream=True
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
        """Stack the tables into the snapshot dataset."""
        start, end = self.partition_bounds(it)
        tables = [load_table(pathlib.Path(p).stem, p) for p in input_files]
        ds = to_dataset(pd.concat(tables, ignore_index=True), start, {"title": self.title})
        return clip_to_window(ds, start, end)


class EurostatEnergyProvider(_EurostatProvider):
    """Degree days, electricity prices and industrial production."""

    name = "eurostat_energy"
    store_prefix = "bkr/obs/energy/eurostat_energy.icechunk"
    tables = ENERGY_TABLES
    title = "Eurostat degree days, electricity prices and industrial production"


class EurostatNutsProvider(_EurostatProvider):
    """NUTS-3 GDP and population by age."""

    name = "eurostat_nuts"
    store_prefix = "bkr/obs/demographics/eurostat_nuts.icechunk"
    tables = NUTS_TABLES
    title = "Eurostat NUTS-3 GDP and population by sex and age group"
