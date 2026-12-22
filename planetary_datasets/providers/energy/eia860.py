"""EIA-860 / EIA-860M generator register as dated snapshots, via PUDL.

One row per generator per snapshot along a ragged ``time`` dimension (the snapshot month,
first of month), in ``bkr/obs/energy/eia860.icechunk``. Location (plant latitude/longitude),
technology, fuel, nameplate and summer/winter capacity, status, operating, retirement and
planned dates. Capacity at any past date is the snapshot at or before it, or filter
``generator_operating_date`` / ``generator_retirement_date``.

Source: Catalyst Cooperative's PUDL ``out_eia__monthly_generators`` parquet
(``https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/stable/``), which merges the annual
EIA-860 (``data_maturity`` final), the year-to-date and the monthly EIA-860M updates. EIA's
own site (www.eia.gov) answers non-browser clients with HTTP 403 (Akamai), so the PUDL
copy is used instead. PUDL fills months between releases forward; a month is written only
when it is a January or its generator count, capacity or status counts differ from the
previous month (:func:`snapshot_months`), so every stored snapshot is a real change.
Solar tilt/azimuth/tracking (860 solar schedule) are not included.

Licence: raw EIA data is U.S. Government work (public domain,
https://www.usa.gov/publicdomain/label/1.0/); PUDL's processed version is CC-BY-4.0
(https://creativecommons.org/licenses/by/4.0), attribution to Catalyst Cooperative.
"""

from __future__ import annotations

import pathlib
from typing import List

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
    widen_string_vars,
)

BASE = "https://s3.us-west-2.amazonaws.com/pudl.catalyst.coop/stable"
TABLE_URL = f"{BASE}/out_eia__monthly_generators.parquet"
USER_AGENT = "planetary-datasets (eia860)"
FIRST_MONTH = "2001-01-01"
LICENSE = (
    "Source data: U.S. Energy Information Administration, Form EIA-860 and EIA-860M, U.S. "
    "Government work in the public domain (https://www.usa.gov/publicdomain/label/1.0/). "
    "Processed version: PUDL, Creative Commons Attribution 4.0 (CC-BY-4.0, "
    "https://creativecommons.org/licenses/by/4.0), Catalyst Cooperative."
)
CITATION = (
    "Catalyst Cooperative, The Public Utility Data Liberation Project (PUDL), "
    "https://docs.catalyst.coop/pudl, from U.S. EIA Forms 860 and 860M"
)

TEXT = (
    "generator_id plant_name_eia utility_name_eia balancing_authority_code_eia "
    "technology_description energy_source_code_1 prime_mover_code fuel_type_code_pudl "
    "operational_status state county county_id_fips data_maturity"
).split()
FLOAT = {
    "plant_id_eia": ("1", "EIA plant id"),
    "utility_id_eia": ("1", "EIA utility id"),
    "latitude": ("degrees_north", "plant latitude"),
    "longitude": ("degrees_east", "plant longitude"),
    "capacity_mw": ("MW", "nameplate capacity"),
    "summer_capacity_mw": ("MW", "net summer capacity"),
    "winter_capacity_mw": ("MW", "net winter capacity"),
    "net_capacity_mwdc": ("MW", "net DC capacity (solar)"),
    "energy_storage_capacity_mwh": ("MWh", "energy storage capacity"),
    "planned_new_capacity_mw": ("MW", "planned new capacity"),
    "turbines_num": ("1", "number of wind turbines"),
}
DATES = {
    "generator_operating_date": "operating date",
    "generator_retirement_date": "retirement date",
    "planned_generator_retirement_date": "planned retirement date",
    "current_planned_generator_operating_date": "planned operating date",
}
FLAGS = ("distributed_generation",)
COLUMNS = ["report_date", *TEXT, *FLOAT, *DATES, *FLAGS]


def snapshot_months(path: str) -> set[pd.Timestamp]:
    """Months worth a snapshot: every January, and each month that differs from the last."""
    cols = pq.read_table(
        path, columns=["report_date", "capacity_mw", "operational_status"]
    ).to_pandas()
    cols["report_date"] = pd.to_datetime(cols["report_date"])
    cols["status"] = cols["operational_status"].astype(str)
    g = cols.groupby("report_date")
    sig = pd.DataFrame({"n": g.size(), "cap": g["capacity_mw"].sum().round(3)}).join(
        cols.groupby(["report_date", "status"]).size().unstack(fill_value=0)
    )
    changed = (sig != sig.shift()).any(axis=1)
    keep = changed | (sig.index.month == 1)
    return set(sig.index[keep])


def to_dataset(table: pd.DataFrame, version: str) -> xr.Dataset:
    """Generator table -> dataset on ``time`` (= report_date, repeated)."""
    table = table.sort_values(["report_date", "plant_id_eia", "generator_id"], kind="stable")
    data = {}
    for name in TEXT:
        data[name] = ("time", table[name].astype(object).fillna("").astype(str).to_numpy(object))
    for name in FLOAT:
        data[name] = ("time", pd.to_numeric(table[name], errors="coerce").to_numpy("float64"))
    for name in DATES:
        data[name] = (
            "time",
            pd.to_datetime(table[name], errors="coerce").to_numpy("datetime64[ns]"),
        )
    for name in FLAGS:
        flag = table[name].astype("Int64").fillna(-1).to_numpy("int8")
        data[name] = ("time", flag)
    ds = xr.Dataset(
        data, coords={"time": pd.to_datetime(table["report_date"]).to_numpy("datetime64[ns]")}
    )
    for name, (units, long_name) in FLOAT.items():
        ds[name].attrs = {"units": units, "long_name": long_name}
    for name, long_name in DATES.items():
        ds[name].attrs = {"long_name": long_name}
    ds["distributed_generation"].attrs = {
        "long_name": "distributed generation",
        "flag_values": "-1 unknown, 0 no, 1 yes",
    }
    ds["time"].attrs = {"long_name": "snapshot month"}
    ds.attrs = {
        "title": "EIA-860 / EIA-860M generator register (via PUDL)",
        "source": "U.S. EIA Forms 860 and 860M, processed by Catalyst Cooperative PUDL",
        "source_url": "https://docs.catalyst.coop/pudl",
        "license": LICENSE,
        "citation": CITATION,
        "attribution": "U.S. Energy Information Administration; Catalyst Cooperative (PUDL)",
        "pudl_version": version,
        "note": "time is the snapshot month, repeated per generator; changed months and Januaries are appended",
    }
    return widen_string_vars(ds, 128)


class EIA860Provider(PointObservationProvider):
    """One partition per snapshot month."""

    name = "eia860"
    append_dim = "time"
    store_prefix = "bkr/obs/energy/eia860.icechunk"
    partition_freq = "MS"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the PUDL table; ``[]`` if the month is not a snapshot month."""
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("eia860")
        dest = dest_dir / "out_eia__monthly_generators.parquet"
        headers = {"User-Agent": USER_AGENT}
        if not dest.exists():
            with requests.get(TABLE_URL, headers=headers, timeout=600, stream=True) as resp:
                resp.raise_for_status()
                with open(dest, "wb") as fh:
                    for block in resp.iter_content(1 << 20):
                        fh.write(block)
            meta = requests.get(
                f"{BASE}/pudl_parquet_datapackage.json", headers=headers, timeout=120
            )
            meta.raise_for_status()
            (dest_dir / "version.txt").write_text(str(meta.json().get("version", "")))
        start, _ = self.partition_bounds(it)
        if start not in snapshot_months(str(dest)):
            logger.info(f"{start:%Y-%m} is not an EIA-860 snapshot month")
            return []
        return [str(dest)]

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """Read the month's generators into the snapshot dataset."""
        start, end = self.partition_bounds(it)
        path = pathlib.Path(input_files[0])
        table = pq.read_table(str(path), columns=COLUMNS).to_pandas()
        table["report_date"] = pd.to_datetime(table["report_date"])
        table = table[(table["report_date"] >= start) & (table["report_date"] < end)]
        version = path.with_name("version.txt")
        return clip_to_window(
            to_dataset(table, version.read_text() if version.exists() else ""), start, end
        )
