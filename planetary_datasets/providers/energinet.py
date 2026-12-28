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
    system_now             PowerSystemRightNow, 1 minute, whole system, 2018-11 on (MW)

Each group has a dense preallocated ``time`` axis to ``HORIZON`` (15 minutes; 1 minute for
``system_now``) and an ``ingested`` flag per step. Hourly rows land on the :00 steps and the
rest are NaN; steps without a row are NaN. A month is written into its own slot by index, so
``time`` stays sorted in any order, a partial month is completed in place, and stored values
never change. Months are written once complete (three days after the end). The API throttles
hard, so requests are spaced and a 429 waits for the time the portal asks for.
"""

from __future__ import annotations

import pathlib
import re
from typing import List

import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import get_json_with_retries
from planetary_datasets.common.store import (
    dense_grid,
    ingested_times,
    missing_windows,
    write_dense_region,
)

BASE_URL = "https://api.energidataservice.dk/dataset"
USER_AGENT = "planetary-datasets (energinet)"
LICENSE = (
    "Data published on Energi Data Service is subject to the conditions of Creative Commons "
    "CC-BY 4.0. Users may copy, change and distribute data freely, even for commercial purposes."
)
LICENSE_URL = "https://www.energidataservice.dk/terms-and-conditions"
ATTRIBUTION = "Source: Energinet (www.energidataservice.dk)"
LAG = pd.Timedelta("3D")
#: Months re-fetched on every scheduled run to pick up upstream revisions. Energinet corrects
#: settled values for a while after first publication (no formal lag is documented), so the last
#: three months are rechecked.
REVISION_MONTHS = 3
#: End of the preallocated time axis; a month past it needs the axis extended first.
HORIZON = "2030-01-01"
AREAS = ["DK1", "DK2"]
FORECAST_TYPES = ["Solar", "Onshore Wind", "Offshore Wind"]
_SLEEP_S = 4.0

#: Per dataset: portal name, time field, first month, area flag, long-format key.
DATASETS = {
    "production_settlement": dict(
        id="ProductionConsumptionSettlement",
        field="HourUTC",
        first="2005-01",
        area=True,
        step="15min",
    ),
    "balance": dict(
        id="ElectricityBalanceNonv", field="HourUTC", first="2017-01", area=True, step="15min"
    ),
    "forecasts": dict(
        id="Forecasts_Hour", field="HourUTC", first="2019-11", area=True, kind=True, step="15min"
    ),
    "system_now": dict(
        id="PowerSystemRightNow", field="Minutes1UTC", first="2018-11", area=False, step="1min"
    ),
}
_DROP = re.compile(r"(DK$|^Hour|^Minutes1|^Timestamp|^PriceArea$|^ForecastType$)")


def _throttle_wait(resp) -> float | None:
    """Seconds the portal asks us to wait, from its 429 message."""
    match = re.search(r"(\d+) seconds", resp.text)
    return int(match.group(1)) + 5 if match else None


def get_records(dataset_id: str, field: str, start, end, session=None) -> list[dict]:
    """All rows with ``start <= field < end`` (naive UTC), waiting out the throttle."""
    params = {
        "start": f"{start:%Y-%m-%dT%H:%M}",
        "end": f"{end:%Y-%m-%dT%H:%M}",
        "limit": 0,
        "sort": f"{field} asc",
        "timezone": "utc",
    }
    body = get_json_with_retries(
        f"{BASE_URL}/{dataset_id}",
        session=session,
        params=params,
        headers={"User-Agent": USER_AGENT},
        timeout=300,
        attempts=12,
        status_wait=60,
        pause=_SLEEP_S,
        wait_hint=_throttle_wait,
    )
    return body["records"]


def to_dataset(records: list[dict], spec: dict, start, end) -> xr.Dataset:
    """Rows to a dataset on ``time`` (and ``area``) over ``[start, end)``.

    Steps without a row become NaN, so a month always holds ``(end - start) / step`` times.
    """
    df = pd.DataFrame(records)
    if df.empty:
        return xr.Dataset()
    df["time"] = pd.to_datetime(df[spec["field"]])
    values = [c for c in df.columns if not _DROP.search(c) and c != "time"]
    df[values] = df[values].apply(pd.to_numeric, errors="coerce").astype("float64")
    grid = pd.date_range(start, end, freq=spec["step"], inclusive="left")
    keys = ["time", "area"] if spec["area"] else ["time"]
    if spec["area"]:
        df = df.rename(columns={"PriceArea": "area"})
    if spec.get("kind"):
        df["variable"] = df["ForecastType"].str.lower().str.replace(" ", "_")
        df = df.pivot_table(index=keys, columns="variable", values=values, aggfunc="last")
        df.columns = [f"{a}_{b}" for a, b in df.columns]
        df = df.reset_index()
        values = [c for c in df.columns if c not in keys]
    duplicated = df.duplicated(keys, keep=False)
    if duplicated.any():
        differing = int(
            (df[duplicated].groupby(keys)[values].nunique(dropna=False) > 1).any(axis=1).sum()
        )
        logger.warning(
            f"Energinet {spec['id']}: {int(duplicated.sum())} duplicate rows, "
            f"{differing} keys with differing values; keeping the last"
        )
        df = df.drop_duplicates(keys, keep="last")
    ds = xr.Dataset.from_dataframe(df.set_index(keys)[values])
    ds = ds.reindex(time=grid, area=AREAS) if spec["area"] else ds.reindex(time=grid)
    return ds.astype("float64")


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
        """Partitions in ``desired`` whose month does not have every step ingested yet."""
        stored = ingested_times(self.get_icechunk_repo(), self.group)
        step = pd.Timedelta(self.spec["step"])

        def window(t):
            a, b = _window(pd.Timestamp(t))
            return a, b, int((b - a) / step)

        return missing_windows(stored, desired, window)

    def refresh_recent(self, now=None, months: int = REVISION_MONTHS) -> int:
        """Re-fetch the last ``months`` final months and apply upstream revisions.

        Args:
            now: Reference time, naive UTC (default: the current time).
            months: How many of the most recent final months to recheck.

        Returns:
            The number of months in which something was written.
        """
        recent = self.partitions(end=now)[-months:]
        return sum(bool(self.run_partition(month, refresh=True)) for month in recent)

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        a, b = _window(pd.Timestamp(it))
        records = get_records(self.spec["id"], self.spec["field"], a, b)
        if not records:
            return []
        path = pathlib.Path(temp_dir) / f"{self.dataset}_{a:%Y%m}.parquet"
        pd.DataFrame(records).to_parquet(path)
        return [str(path)]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        a, b = _window(pd.Timestamp(it))
        ds = to_dataset(pd.read_parquet(input_files[0]).to_dict("records"), self.spec, a, b)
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

    def run_partition(self, it, check_present: bool = True, refresh: bool = False) -> bool:
        """Write a month into its slot of the dense grid.

        Only steps not yet ingested are written. With ``refresh`` the month is fetched again
        even if complete and upstream revisions of stored steps are applied in a new commit
        (the old values stay in history; see :func:`write_dense_region`).
        """
        repo = self.get_icechunk_repo()
        if check_present and not refresh and not self.missing_timesteps(pd.DatetimeIndex([it])):
            return False
        with self.local_tempdir() as temp_dir:
            files = self.fetch(it, temp_dir=temp_dir)
            if not files:
                logger.info(f"{self.name}: nothing for {it}")
                return False
            ds = self.process(files, it, temp_dir=temp_dir)
            step = self.spec["step"]
            grid = dense_grid(self.spec["first"] + "-01", HORIZON, step)
            chunk = 10080 if step == "1min" else 672
            message = f"Write {self.dataset} {pd.Timestamp(it):%Y-%m}"
            return (
                write_dense_region(repo, ds, self.group, grid, chunk, message, revise=refresh) > 0
            )
