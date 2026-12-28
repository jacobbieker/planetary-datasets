"""REE REData (Spain): daily electricity balance and demand. NON-COMMERCIAL, opt-in only.

Source: the keyless JSON API ``https://apidatos.ree.es/en/datos`` of Red Electrica de Espana
(the Spanish TSO). The national widgets accept only daily or coarser steps (``hour`` is rejected
with HTTP 400), so this store holds one value per Spanish calendar day.

Licence: REE legal notice, section 5.1 (https://www.ree.es/en/legal-notice-privacy-policy). It
restricts "the reproduction, transformation, distribution, publication, offer, extraction, reuse,
resending or any other use" of the content unless authorised, and allows publishing it "as long as
it is for information only, and not for commercial purposes", provided the user mentions the
Company "clearly and explicitly as the source of the information and data", does not "alter nor
distort the meaning of the information or data" and mentions "the date of the latest update". This
is a non-commercial licence: the store is a separate, research-only opt-in (``redata_nc``) and
must never be part of a default reader or bundle.

Store ``bkr/obs/grid/redata_nc.icechunk``, naive ``time`` = the Spanish local calendar day at
00:00 (not UTC), on a dense preallocated daily axis to ``HORIZON`` with an ``ingested`` flag::

    balance  balance/balance-electrico: generation by technology, storage, exchange, demand
             at busbars (MWh per day)
    demand   demanda/evolucion: demand (MWh per day)

Technology titles vary over time (``Fuel + Gas`` before 2019, ``Battery`` lines from 2025); the
variable set is fixed (:data:`BALANCE_VARIABLES`), absent ones are NaN, and a title not in the set
is logged and skipped. Months are written once complete (three days after the end).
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

BASE_URL = "https://apidatos.ree.es/en/datos"
USER_AGENT = "planetary-datasets (redata, non-commercial research)"
LICENSE = (
    "REE legal notice 5.1: use of the content is allowed 'as long as it is for information only, "
    "and not for commercial purposes'; mention the Company clearly and explicitly as the source; "
    "do not alter nor distort the meaning of the information or data; mention the date of the "
    "latest update. NON-COMMERCIAL."
)
LICENSE_URL = "https://www.ree.es/en/legal-notice-privacy-policy"
ATTRIBUTION = "Red Electrica de Espana (REE), REData (apidatos.ree.es); non-commercial use only"
LAG = pd.Timedelta("3D")
HORIZON = "2030-01-01"
FIRST = "2014-01"
CHUNK_STEPS = 366
STEP = "1D"
_SLEEP_S = 8.0
REVISION_MONTHS = 3

BALANCE_VARIABLES = [
    "hydro", "wind", "solar_photovoltaic", "thermal_solar", "hydroeolian", "biofuels",
    "other_renewables", "renewable_waste", "renewable_generation", "nuclear", "combined_cycle",
    "coal", "internal_combustion_engine", "gas_turbine", "steam_turbine", "fuel_gas",
    "cogeneration", "non_renewable_waste", "non_renewable_generation", "total_generation",
    "pumping_turbine", "pumping_consumption", "battery_delivery", "battery_charging",
    "storage_balance", "cross_border_exchange_balance", "demand_at_busbars",
]  # fmt: skip
DATASETS = {
    "balance": dict(path="balance/balance-electrico", variables=BALANCE_VARIABLES),
    "demand": dict(path="demanda/evolucion", variables=["demand"]),
}


def _name(title: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", title.lower()).strip("_")


def get_widget(path: str, start, end, session=None) -> dict:
    """The widget JSON for ``[start, end]`` (local days), daily steps."""
    params = {
        "start_date": f"{start:%Y-%m-%dT%H:%M}",
        "end_date": f"{end:%Y-%m-%dT%H:%M}",
        "time_trunc": "day",
    }
    return get_json_with_retries(
        f"{BASE_URL}/{path}",
        session=session,
        params=params,
        headers={"User-Agent": USER_AGENT},
        timeout=120,
        attempts=6,
        retry_statuses=(429, 503),
        status_wait=60,
        pause=_SLEEP_S,
    )


def to_dataset(body: dict, spec: dict, start, end) -> xr.Dataset:
    """A widget response to a dataset on the local-day grid ``[start, end)``."""
    grid = pd.date_range(start, end, freq=STEP, inclusive="left")
    found = {}
    for item in body.get("included", []):
        for entry in item["attributes"].get("content") or [item]:
            found[_name(entry["attributes"]["title"])] = entry["attributes"]["values"]
    for name in found.keys() - set(spec["variables"]):
        logger.warning(f"REData: variable {name!r} is not in the fixed set; skipped")
    data = {}
    for name in spec["variables"]:
        values = found.get(name, [])
        series = pd.Series(
            [v["value"] for v in values],
            index=pd.to_datetime([v["datetime"][:10] for v in values]),
            dtype="float32",
        )
        data[name] = ("time", series.reindex(grid).to_numpy(dtype="float32"))
    ds = xr.Dataset(data, coords={"time": grid})
    ds.attrs["last_update"] = str(body["data"]["attributes"].get("last-update", ""))
    for name in ds.data_vars:
        ds[name].attrs["units"] = "MWh"
    return ds


def _window(start) -> tuple[pd.Timestamp, pd.Timestamp]:
    a = pd.Timestamp(start)
    return a, a + pd.offsets.MonthBegin(1)


def _month_window(start) -> tuple[pd.Timestamp, pd.Timestamp, int]:
    a, b = _window(start)
    return a, b, int((b - a) / pd.Timedelta(STEP))


class RedataProvider(BaseProvider):
    """One month of one REData widget per partition. NON-COMMERCIAL, opt-in only.

    Args:
        dataset: Key of :data:`DATASETS`.
    """

    name = "redata"
    append_dim = "time"
    store_prefix = "bkr/obs/grid/redata_nc.icechunk"
    guard_memory = False

    def __init__(self, dataset: str = "balance", config=None):
        if dataset not in DATASETS:
            raise ValueError(f"unknown dataset {dataset!r}; one of {sorted(DATASETS)}")
        super().__init__(config=config)
        self.dataset = dataset
        self.spec = DATASETS[dataset]
        self.group = dataset
        self.name = f"redata_{dataset}"

    def partitions(self, start=None, end=None) -> pd.DatetimeIndex:
        """Month starts from ``start`` (default: 2014-01) that are final."""
        start = pd.Timestamp(start or FIRST + "-01")
        end = pd.Timestamp(end) if end is not None else pd.Timestamp.now("UTC").tz_localize(None)
        return pd.DatetimeIndex(
            [s for s in pd.date_range(start, end, freq="MS") if _window(s)[1] + LAG <= end]
        )

    def missing_timesteps(self, desired):
        """Partitions in ``desired`` whose month does not have every day ingested yet."""
        stored = ingested_times(self.get_icechunk_repo(), self.group)
        return missing_windows(stored, desired, _month_window)

    def refresh_recent(self, now=None, months: int = REVISION_MONTHS) -> int:
        """Re-fetch the last ``months`` final months and apply upstream revisions."""
        recent = self.partitions(end=now)[-months:]
        return sum(bool(self.run_partition(month, refresh=True)) for month in recent)

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        import json

        a, b = _window(pd.Timestamp(it))
        body = get_widget(self.spec["path"], a, b - pd.Timedelta("1min"))
        if not body.get("included"):
            return []
        path = pathlib.Path(temp_dir) / f"{self.dataset}_{a:%Y%m}.json"
        path.write_text(json.dumps(body))
        return [str(path)]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        import json

        a, b = _window(pd.Timestamp(it))
        body = json.loads(pathlib.Path(input_files[0]).read_text())
        ds = to_dataset(body, self.spec, a, b)
        ds.attrs.update(
            title=f"REE REData {self.spec['path']}",
            source=f"REE REData API {self.spec['path']}",
            source_url=f"{BASE_URL}/{self.spec['path']}",
            license=LICENSE,
            license_url=LICENSE_URL,
            attribution=ATTRIBUTION,
            non_commercial="true",
            time_convention="Spanish local calendar day at 00:00 (not UTC)",
        )
        return ds

    def run_partition(self, it, check_present: bool = True, refresh: bool = False) -> bool:
        """Write a month into its slot of the dense grid; ``refresh`` applies revisions."""
        repo = self.get_icechunk_repo()
        if check_present and not refresh and not self.missing_timesteps(pd.DatetimeIndex([it])):
            return False
        with self.local_tempdir() as temp_dir:
            files = self.fetch(it, temp_dir=temp_dir)
            if not files:
                logger.info(f"{self.name}: nothing for {it}")
                return False
            ds = self.process(files, it, temp_dir=temp_dir)
            grid = dense_grid(FIRST + "-01", HORIZON, STEP)
            message = f"Write {self.dataset} {pd.Timestamp(it):%Y-%m}"
            written = write_dense_region(
                repo, ds, self.group, grid, CHUNK_STEPS, message, revise=refresh
            )
            return written > 0
