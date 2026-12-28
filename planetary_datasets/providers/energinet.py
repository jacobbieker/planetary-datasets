"""Energinet Energi Data Service (Denmark): production, balance, forecasts, system right now.

Source: the keyless JSON API ``https://api.energidataservice.dk/dataset/<name>``.

Licence, as stated on https://www.energidataservice.dk/terms-and-conditions: "Data published on
Energi Data Service is subject to the conditions of Creative Commons CC-BY 4.0." and "Users may
copy, change and distribute data freely, even for commercial purposes." Attribution: "Source:
Energinet (www.energidataservice.dk)." The licence does NOT apply to the portal's price datasets
(Day-Ahead Prices, Elspot Prices, Imbalance Price, gas prices); none of those is stored here.

Store ``bkr/obs/grid/energinet.icechunk``, one Zarr group per dataset, naive UTC ``time``::

    production_settlement  ProductionConsumptionSettlement, hourly, area DK1/DK2, 2005 on (MWh)
    balance                ElectricityBalanceNonv, hourly, area DK1/DK2, 2017 on (MWh)
    forecasts              Forecasts_Hour, hourly, area x wind and solar type, 2019-11 on
    system_now             PowerSystemRightNow, 1 minute, whole system, 2018-10 on (MW)

Times are as published (hourly, 15-minute where the portal changed step). Months are written
once complete (three days after the end). The API throttles hard, so requests are spaced and a
429 waits for the time the portal asks for.
"""

from __future__ import annotations

import pathlib
import re
import time
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.store import existing_times

BASE_URL = "https://api.energidataservice.dk/dataset"
USER_AGENT = "planetary-datasets (energinet)"
LICENSE = (
    "Data published on Energi Data Service is subject to the conditions of Creative Commons "
    "CC-BY 4.0. Users may copy, change and distribute data freely, even for commercial purposes."
)
LICENSE_URL = "https://www.energidataservice.dk/terms-and-conditions"
ATTRIBUTION = "Source: Energinet (www.energidataservice.dk)"
LAG = pd.Timedelta("3D")
AREAS = ["DK1", "DK2"]
FORECAST_TYPES = ["Solar", "Onshore Wind", "Offshore Wind"]
_SLEEP_S = 4.0

#: Per dataset: portal name, time field, first month, area flag, long-format key.
DATASETS = {
    "production_settlement": dict(
        id="ProductionConsumptionSettlement", field="HourUTC", first="2005-01", area=True
    ),
    "balance": dict(id="ElectricityBalanceNonv", field="HourUTC", first="2017-01", area=True),
    "forecasts": dict(id="Forecasts_Hour", field="HourUTC", first="2019-11", area=True, kind=True),
    "system_now": dict(id="PowerSystemRightNow", field="Minutes1UTC", first="2018-11", area=False),
}
_DROP = re.compile(r"(DK$|^Hour|^Minutes1|^Timestamp|^PriceArea$|^ForecastType$)")


def get_records(dataset_id: str, field: str, start, end, session=None) -> list[dict]:
    """All rows with ``start <= field < end`` (naive UTC), waiting out the throttle."""
    params = {
        "start": f"{start:%Y-%m-%dT%H:%M}",
        "end": f"{end:%Y-%m-%dT%H:%M}",
        "limit": 0,
        "sort": f"{field} asc",
        "timezone": "utc",
    }
    getter = session or requests
    for _ in range(12):
        resp = getter.get(
            f"{BASE_URL}/{dataset_id}",
            params=params,
            headers={"User-Agent": USER_AGENT},
            timeout=300,
        )
        if resp.status_code == 429:
            match = re.search(r"(\d+) seconds", resp.text)
            time.sleep(int(match.group(1)) + 5 if match else 60)
            continue
        resp.raise_for_status()
        time.sleep(_SLEEP_S)
        return resp.json()["records"]
    raise RuntimeError(f"Energinet {dataset_id} still throttled")


def to_dataset(records: list[dict], spec: dict) -> xr.Dataset:
    """Rows to a dataset on ``time`` (and ``area``) at the times the portal published.

    The portal moved some hourly datasets to 15-minute steps, so no fixed grid is imposed.
    """
    df = pd.DataFrame(records)
    if df.empty:
        return xr.Dataset()
    df["time"] = pd.to_datetime(df[spec["field"]])
    values = [c for c in df.columns if not _DROP.search(c) and c != "time"]
    df[values] = df[values].apply(pd.to_numeric, errors="coerce").astype("float32")
    if not spec["area"]:
        ds = xr.Dataset.from_dataframe(
            df.drop_duplicates("time", keep="last").set_index("time")[values]
        )
        return ds
    if spec.get("kind"):
        df["variable"] = df["ForecastType"].str.lower().str.replace(" ", "_")
        wide = df.pivot_table(
            index=["time", "PriceArea"], columns="variable", values=values, aggfunc="last"
        )
        wide.columns = [f"{a}_{b}" for a, b in wide.columns]
        wide = wide.reset_index().rename(columns={"PriceArea": "area"})
    else:
        wide = df.rename(columns={"PriceArea": "area"})[["time", "area", *values]]
    wide = wide.drop_duplicates(["time", "area"], keep="last")
    ds = xr.Dataset.from_dataframe(wide.set_index(["time", "area"]))
    ds = ds.reindex(area=AREAS)
    return ds.astype("float32")


def _window(start: pd.Timestamp) -> tuple[pd.Timestamp, pd.Timestamp]:
    a = pd.Timestamp(start)
    return a, a + pd.offsets.MonthBegin(1)


class EnerginetProvider(BaseProvider):
    """One month of one Energinet dataset per partition, written once complete.

    Args:
        dataset: Key of :data:`DATASETS`.
    """

    name = "energinet"
    append_dim = "time"
    store_prefix = "bkr/obs/grid/energinet.icechunk"
    guard_memory = False

    def __init__(self, dataset: str = "production_settlement", config=None):
        if dataset not in DATASETS:
            raise ValueError(f"unknown dataset {dataset!r}; one of {sorted(DATASETS)}")
        super().__init__(config=config)
        self.dataset = dataset
        self.spec = DATASETS[dataset]
        self.group = dataset
        self.name = f"energinet_{dataset}"

    def partitions(self, start=None, end=None) -> pd.DatetimeIndex:
        """Month starts from ``start`` (default: the dataset's first) that are final."""
        start = pd.Timestamp(start or self.spec["first"] + "-01")
        end = pd.Timestamp(end) if end is not None else pd.Timestamp.now("UTC").tz_localize(None)
        return pd.DatetimeIndex(
            [s for s in pd.date_range(start, end, freq="MS") if _window(s)[1] + LAG <= end]
        )

    def missing_timesteps(self, desired):
        """Partitions in ``desired`` with no stored time inside their month."""
        desired = list(desired)
        stored = existing_times(self.get_icechunk_repo(), append_dim="time", group=self.group)
        if stored.size == 0:
            return desired
        out = []
        for t in desired:
            a, b = _window(pd.Timestamp(t))
            if not ((stored >= np.datetime64(a, "ns")) & (stored < np.datetime64(b, "ns"))).any():
                out.append(t)
        return out

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        a, b = _window(pd.Timestamp(it))
        records = get_records(self.spec["id"], self.spec["field"], a, b)
        if not records:
            return []
        path = pathlib.Path(temp_dir) / f"{self.dataset}_{a:%Y%m}.parquet"
        pd.DataFrame(records).to_parquet(path)
        return [str(path)]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        ds = to_dataset(pd.read_parquet(input_files[0]).to_dict("records"), self.spec)
        ds.attrs.update(
            title=f"Energinet Energi Data Service {self.spec['id']}",
            source=f"Energi Data Service dataset {self.spec['id']}",
            source_dataset=self.spec["id"],
            source_url=f"https://www.energidataservice.dk/tso-electricity/{self.spec['id']}",
            license=LICENSE,
            license_url=LICENSE_URL,
            attribution=ATTRIBUTION,
            time_convention="UTC; start of the interval",
        )
        return ds

    def run_partition(self, it, check_present: bool = True) -> bool:
        """As the base, but an empty month is nothing to do."""
        repo = self.get_icechunk_repo()
        if check_present and not self.missing_timesteps(pd.DatetimeIndex([it])):
            return False
        with self.local_tempdir() as temp_dir:
            files = self.fetch(it, temp_dir=temp_dir)
            if not files:
                logger.info(f"{self.name}: nothing for {it}")
                return False
            ds = self.process(files, it, temp_dir=temp_dir)
            return self.write_to_icechunk(self.store_for(ds, repo), self.prepare_names(ds, repo))
