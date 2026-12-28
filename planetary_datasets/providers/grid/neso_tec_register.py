"""NESO connection registers (TEC, embedded, interconnector) as dated snapshots.

NESO publishes three project-level registers on its CKAN data portal
(``https://api.neso.energy``, no key): the Transmission Entry Capacity (TEC) register, the
Embedded register and the Interconnector register. Each is one CSV that is replaced about
twice a week, named for its date (``tec-register-17-december-2026.csv``); there is no
archive, so each snapshot is stored as it is seen.

One row per project per register per snapshot, on ``time`` (the snapshot date, repeated),
with ``register`` (``tec``, ``embedded`` or ``interconnector``). Columns the register
does not have (import/export MW exist only for interconnectors; agreement type only for TEC)
are empty/NaN. NESO renames two TEC columns on 29 December 2026 (``MW Increase / Decrease`` to
``MW Change``, ``Cumulative Total Capacity (MW)`` to ``MW Cumulative Total Capacity``); both
spellings are read.

Licence: National Energy SO Open Data Licence v1.0 (based on OGL v3.0), attribution
"Supported by National Energy SO Open Data".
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

from planetary_datasets.common.download import download_one
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    widen_string_vars,
)

API = "https://api.neso.energy/api/3/action/package_show"
LICENSE_URL = "https://www.neso.energy/data-portal/ngeso-open-licence"
USER_AGENT = "planetary-datasets (neso_tec_register)"
FIRST_DAY = "2026-12-01"
PACKAGES = {
    "tec": "transmission-entry-capacity-tec-register",
    "embedded": "embedded-register",
    "interconnector": "interconnector-register",
}
LICENSE = (
    "National Energy SO Open Data Licence v1.0, based on version 3.0 of the Open Government "
    "Licence: free to copy, publish, distribute, transmit, adapt and exploit commercially and "
    "non-commercially, acknowledging NESO with the statement 'Supported by National Energy SO "
    f"Open Data' ({LICENSE_URL})"
)
ATTRIBUTION = "Supported by National Energy SO Open Data"
TEXT = {
    "Project Name": "project_name",
    "Customer Name": "customer_name",
    "Connection Site": "connection_site",
    "Stage": "stage",
    "Project Status": "project_status",
    "Agreement Type": "agreement_type",
    "HOST TO": "host_to",
    "Plant Type": "plant_type",
    "Project ID": "project_id",
    "Project Number": "project_number",
    "Gate": "gate",
}
FLOAT = {
    "MW Connected": "mw_connected",
    "MW Increase / Decrease": "mw_change",
    "MW Change": "mw_change",
    "Cumulative Total Capacity (MW)": "mw_cumulative_total",
    "MW Cumulative Total Capacity": "mw_cumulative_total",
    "MW Import - Current": "mw_import_current",
    "MW Export - Current": "mw_export_current",
    "MW Import - Increase / Decrease": "mw_import_change",
    "MW Export - Increase / Decrease": "mw_export_change",
    "MW Import - Total": "mw_import_total",
    "MW Export - Total": "mw_export_total",
}
TEXT_VARS = ["register", *dict.fromkeys(TEXT.values())]
FLOAT_VARS = list(dict.fromkeys(FLOAT.values()))


def snapshot_date(url: str, last_modified: str | None) -> pd.Timestamp | None:
    """Snapshot day from the file name (``...-17-december-2026.csv``), else last-modified."""
    match = re.search(r"(\d{1,2})-([a-z]+)-(\d{4})\.csv", url.lower())
    if match:
        stamp = pd.to_datetime(" ".join(match.groups()), format="%d %B %Y", errors="coerce")
        if pd.notna(stamp):
            return stamp
    if last_modified:
        return pd.Timestamp(last_modified).tz_localize(None).normalize()
    return None


def current_resources(
    session: requests.Session | None = None,
) -> dict[str, tuple[str, pd.Timestamp]]:
    """Register -> (CSV URL, snapshot day) of the file NESO currently publishes."""
    http = session or requests.Session()
    out = {}
    for key, package in PACKAGES.items():
        resp = http.get(
            API, params={"id": package}, headers={"User-Agent": USER_AGENT}, timeout=120
        )
        resp.raise_for_status()
        for res in resp.json()["result"]["resources"]:
            if str(res.get("format", "")).upper() == "CSV":
                day = snapshot_date(res["url"], res.get("last_modified"))
                if day is not None:
                    out[key] = (res["url"], day)
                    break
    return out


def read_register(path: str, register: str) -> pd.DataFrame:
    """One register CSV with canonical column names."""
    df = pd.read_csv(path, dtype=str, encoding="utf-8-sig", keep_default_na=False)
    df.columns = [c.strip() for c in df.columns]
    unknown = [
        c for c in df.columns if c not in TEXT and c not in FLOAT and c != "MW Effective From"
    ]
    if unknown:
        logger.warning(f"{register}: ignoring unknown columns {unknown}")
    out = pd.DataFrame(index=df.index)
    out["register"] = register
    for col, name in TEXT.items():
        if col in df:
            out[name] = df[col].str.strip()
    for col, name in FLOAT.items():
        if col in df:
            out[name] = pd.to_numeric(df[col].str.replace(",", ""), errors="coerce")
    out["mw_effective_from"] = pd.to_datetime(
        df.get("MW Effective From", pd.Series("", index=df.index)),
        format="%d/%m/%Y",
        errors="coerce",
    )
    return out


def to_dataset(tables: dict[str, tuple[pd.Timestamp, pd.DataFrame]]) -> xr.Dataset:
    """Registers (each with its snapshot day) -> dataset on ``time``."""
    table = pd.concat([t for _, t in tables.values()], ignore_index=True)
    times = np.concatenate(
        [np.full(len(t), day.to_datetime64(), "datetime64[ns]") for day, t in tables.values()]
    )
    day = max(d for d, _ in tables.values())
    data = {}
    for name in TEXT_VARS:
        col = table[name] if name in table else pd.Series("", index=table.index)
        data[name] = ("time", col.astype(object).fillna("").astype(str).to_numpy(object))
    for name in FLOAT_VARS:
        col = table[name] if name in table else pd.Series(np.nan, index=table.index)
        data[name] = ("time", col.to_numpy("float64"))
    data["mw_effective_from"] = ("time", table["mw_effective_from"].to_numpy("datetime64[ns]"))
    ds = xr.Dataset(data, coords={"time": times})
    for name in FLOAT_VARS:
        ds[name].attrs = {"units": "MW"}
    ds["register"].attrs = {"long_name": "tec, embedded or interconnector register"}
    ds["time"].attrs = {"long_name": "snapshot date of the register file (repeated per project)"}
    ds.attrs = {
        "title": "NESO TEC, embedded and interconnector registers (dated snapshots)",
        "source": "National Energy System Operator (NESO) data portal",
        "source_url": (
            "https://www.neso.energy/data-portal/transmission-entry-capacity-tec-register"
        ),
        "license": LICENSE,
        "attribution": ATTRIBUTION,
        "citation": (
            "NESO, TEC, Embedded and Interconnector registers. "
            "Supported by National Energy SO Open Data"
        ),
        "snapshot_date": f"{day:%Y-%m-%d}",
        "note": "one row per project per register per snapshot; time is the snapshot date",
    }
    return widen_string_vars(ds, 128)


class NesoTecRegisterProvider(PointObservationProvider):
    """One partition per day; holds registers whose file is dated that day or the day before.

    The window reaches back one day because NESO publishes a file dated D during D+1, so
    the partition for D (run at midnight) may not see it yet but the one for D+1 will.
    """

    name = "neso_tec_register"
    append_dim = "time"
    store_prefix = "bkr/obs/grid/neso_tec_register.icechunk"
    partition_freq = "D"

    def partition_bounds(self, it) -> tuple[pd.Timestamp, pd.Timestamp]:
        """``[D - 1 day, D + 1 day)``: snapshot days a partition may write."""
        start, end = super().partition_bounds(it)
        return start - pd.Timedelta(1, "D"), end

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the registers dated this day; ``[]`` if none is."""
        start, end = self.partition_bounds(it)
        due = {
            key: (url, day) for key, (url, day) in current_resources().items() if start <= day < end
        }
        if not due:
            logger.info(
                f"no NESO register file dated {start:%Y-%m-%d} to {end:%Y-%m-%d} (exclusive)"
            )
            return []
        dest_dir = (
            pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("neso_tec_register")
        )
        paths = []
        for key, (url, day) in due.items():
            path = download_one(
                url,
                dest_dir / f"{key}__{day:%Y%m%d}__{url.rsplit('/', 1)[-1]}",
                storage_options={"headers": {"User-Agent": USER_AGENT}},
            )
            if path is None:
                raise RuntimeError(f"could not download {url}")
            paths.append(str(path))
        return paths

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """Read the day's register files into the snapshot dataset."""
        start, end = self.partition_bounds(it)
        tables = {}
        for path in input_files:
            key, stamp, _ = pathlib.Path(path).name.split("__", 2)
            tables[key] = (pd.Timestamp(stamp), read_register(path, key))
        return clip_to_window(to_dataset(tables), start, end)
