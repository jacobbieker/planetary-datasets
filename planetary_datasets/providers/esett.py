"""eSett Open Data (Nordic imbalance settlement): prices, imbalances, consumption, production.

Source: the keyless JSON API ``https://api.opendata.esett.com`` (eSett Oy, the imbalance
settlement responsible for Energinet, Fingrid, Statnett and Svenska kraftnat).

Licence, as stated on https://opendata.esett.com/: "All data is provided in accordance with the
Creative Commons CC Zero License." (CC0 1.0). Credit is not required; eSett Oy is recorded in
the store attrs.

Store ``bkr/obs/grid/esett.icechunk``, one Zarr group per endpoint, dims ``(time, mba)`` with the
12 market balance areas DK1 DK2 FI NO1-NO5 SE1-SE4 (an area an endpoint does not serve is NaN)::

    prices               EXP14 single-price imbalance prices, 2022-01 on (EUR/MWh)
    prices_two_price     EXP08 two-price imbalance prices, 2017-07 to 2021-12
    imbalance            EXP13 imbalance volumes, 2022-01 on (MWh)
    imbalance_two_price  EXP09 two-price imbalance volumes, 2017-07 to 2021-12
    consumption          EXP15 metered/profiled/flex consumption, 2017-07 on (MWh)
    production           EXP16 production by unit type, 2017-07 on (MWh)

Each group has a dense preallocated ``time`` axis to ``HORIZON`` at 15 minutes (hourly rows,
before the Nordic move to 15-minute settlement, land on the :00 steps and the rest are NaN) and an
``ingested`` flag per step. A month is written into its own slot by index, so ``time`` stays
sorted in any order and a partial month is completed in place. ``run_partition(..., refresh=True)``
applies upstream revisions in a new commit (see ``write_dense_region``). Months are written once
complete (three days after the end).

Values are stored as float64, exactly as published (up to six decimals; float32 would not keep
them). Values that are not numeric are set to NaN, logged, and counted in the group attribute
``coerced_to_nan`` (absent when there were none). A month for which eSett publishes nothing is
listed in the group attribute ``upstream_empty_months`` (a JSON list of ``YYYY-MM``), so that
"no data upstream" can be told from "not ingested yet". Signs are not changed
(:data:`SIGN_CONVENTION`).
"""

from __future__ import annotations

import json
import pathlib
from typing import List

import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import get_json_with_retries
from planetary_datasets.common.store import (
    RefreshRecentMixin,
    add_group_count,
    add_group_item,
    dense_grid,
    ingested_times,
    missing_windows,
    month_steps,
    month_window,
    write_dense_region,
)

BASE_URL = "https://api.opendata.esett.com"
USER_AGENT = "planetary-datasets (esett)"
LICENSE = "All data is provided in accordance with the Creative Commons CC Zero License."
LICENSE_URL = "https://opendata.esett.com/"
ATTRIBUTION = "eSett Oy (opendata.esett.com), CC0 1.0"
LAG = pd.Timedelta("3D")
#: A month that ended longer ago than this and has no rows is recorded as empty upstream.
EMPTY_AFTER = pd.Timedelta("60D")
HORIZON = "2030-01-01"
CHUNK_STEPS = 672
STEP = "15min"
_SLEEP_S = 0.5

#: Market balance area name -> code.
MBAS = {
    "DK1": "10YDK-1--------W",
    "DK2": "10YDK-2--------M",
    "FI": "10YFI_1________U",
    "NO1": "10YNO_1________2",
    "NO2": "10YNO_2________T",
    "NO3": "10YNO_3________J",
    "NO4": "10YNO_4________9",
    "NO5": "10Y1001A1001A48H",
    "SE1": "10Y1001A1001A44P",
    "SE2": "10Y1001A1001A45N",
    "SE3": "10Y1001A1001A46L",
    "SE4": "10Y1001A1001A47J",
}
#: Per group: endpoint, first month, last month (None: open) and the units of its variables.
DATASETS = {
    "prices": dict(path="EXP14/Prices", first="2022-01", last=None, units="EUR/MWh"),
    "prices_two_price": dict(path="EXP08/Prices", first="2017-07", last="2021-12", units="EUR/MWh"),
    "imbalance": dict(path="EXP13/ImbalancePowerVolume", first="2022-01", last=None, units="MWh"),
    "imbalance_two_price": dict(
        path="EXP09/ImbalancePowerVolume", first="2017-07", last="2021-12", units="MWh"
    ),
    "consumption": dict(path="EXP15/Consumption", first="2017-07", last=None, units="MWh"),
    "production": dict(path="EXP16/Volumes", first="2017-07", last=None, units="MWh"),
}
#: eSett publishes no sign documentation on opendata.esett.com or in its API; values are passed
#: through unchanged. Observed in the data: consumption (EXP15) is published negative, production
#: (EXP16) positive.
SIGN_CONVENTION = (
    "Values are stored exactly as published by eSett Oy (opendata.esett.com), whose API documents "
    "no sign convention: imbalance volumes (EXP13/EXP09) keep the source sign, consumption "
    "(EXP15) is published negative and production (EXP16) positive; no sign is changed."
)
_NOT_VALUES = {"timestamp", "timestampUTC", "mba"}


def get_rows(path: str, mba_code: str, start, end, session=None) -> list[dict]:
    """Rows of one endpoint and area with ``start <= timestampUTC < end`` (naive UTC)."""
    params = {
        "start": f"{start:%Y-%m-%dT%H:%M:%S}.000Z",
        "end": f"{end:%Y-%m-%dT%H:%M:%S}.000Z",
        "mba": mba_code,
    }
    return get_json_with_retries(
        f"{BASE_URL}/{path}",
        session=session,
        params=params,
        headers={"User-Agent": USER_AGENT},
        timeout=300,
        attempts=6,
        retry_statuses=(429, 503),
        status_wait=30,
        pause=_SLEEP_S,
    )


def to_dataset(rows: list[dict], start, end, units: str) -> xr.Dataset:
    """Rows of all areas to a dataset on ``(time, mba)`` over ``[start, end)``."""
    df = pd.DataFrame(rows)
    if df.empty:
        return xr.Dataset(attrs={"coerced_to_nan": 0})
    df["time"] = pd.to_datetime(df["timestampUTC"], utc=True).dt.tz_convert(None)
    values = [c for c in df.columns if c not in _NOT_VALUES | {"time"}]
    numeric = df[values].apply(pd.to_numeric, errors="coerce").astype("float64")
    coerced = int((numeric.isna() & df[values].notna()).to_numpy().sum())
    if coerced:
        logger.warning(f"eSett: {coerced} non-numeric values set to NaN")
    df[values] = numeric
    duplicated = df.duplicated(["time", "mba"], keep=False)
    if duplicated.any():
        differing = int(
            (df[duplicated].groupby(["time", "mba"])[values].nunique(dropna=False) > 1)
            .any(axis=1)
            .sum()
        )
        logger.warning(
            f"eSett: {int(duplicated.sum())} duplicate rows, {differing} keys with differing "
            "values; keeping the last"
        )
        df = df.drop_duplicates(["time", "mba"], keep="last")
    grid = pd.date_range(start, end, freq=STEP, inclusive="left")
    ds = xr.Dataset.from_dataframe(df.set_index(["time", "mba"])[values])
    ds = ds.reindex(time=grid, mba=list(MBAS)).astype("float64")
    for name in values:
        ds[name].attrs["units"] = units
    ds.attrs["coerced_to_nan"] = coerced
    return ds


def _month_window(start) -> tuple[pd.Timestamp, pd.Timestamp, int]:
    """The month at ``start``, its end, and the number of steps it holds."""
    return month_steps(start, STEP)


class EsettProvider(RefreshRecentMixin, BaseProvider):
    """One month of one eSett endpoint, all areas, per partition, written once complete.

    Args:
        dataset: Key of :data:`DATASETS`.
    """

    #: Months re-fetched on every scheduled run to pick up upstream revisions. eSett settles and
    #: corrects values after first publication (no formal lag is documented), so the last three
    #: months are rechecked.
    revision_months = 3

    name = "esett"
    append_dim = "time"
    store_prefix = "bkr/obs/grid/esett.icechunk"
    guard_memory = False

    def __init__(self, dataset: str = "prices", config=None):
        if dataset not in DATASETS:
            raise ValueError(f"unknown dataset {dataset!r}; one of {sorted(DATASETS)}")
        super().__init__(config=config)
        self.dataset = dataset
        self.spec = DATASETS[dataset]
        self.group = dataset
        self.name = f"esett_{dataset}"

    def partitions(self, start=None, end=None) -> pd.DatetimeIndex:
        """Month starts from ``start`` (default: the first) to the last, that are final."""
        start = pd.Timestamp(start or self.spec["first"] + "-01")
        now = pd.Timestamp.now("UTC").tz_localize(None)
        end = pd.Timestamp(end) if end is not None else now
        if self.spec["last"]:
            end = min(end, pd.Timestamp(self.spec["last"] + "-01") + pd.offsets.MonthBegin(1) + LAG)
        return pd.DatetimeIndex(
            [s for s in pd.date_range(start, end, freq="MS") if month_window(s)[1] + LAG <= end]
        )

    def missing_timesteps(self, desired):
        """Partitions in ``desired`` whose month does not have every step ingested yet."""
        stored = ingested_times(self.get_icechunk_repo(), self.group)
        return missing_windows(stored, desired, _month_window)

    def refresh_recent(self, now=None, months: int | None = None) -> int:
        """Recheck the last months; 0 for a closed group, whose months are final."""
        if self.spec["last"]:
            return 0
        return super().refresh_recent(now, months)

    def _is_settled_empty(self, it, now=None) -> bool:
        """Whether an empty month can be recorded as "no data upstream".

        Only in a closed group (its last month is past) or for a month that ended more than
        ``EMPTY_AFTER`` ago; a recent month of an open group may simply not be published yet.
        """
        if self.spec["last"]:
            return True
        now = pd.Timestamp(now) if now is not None else pd.Timestamp.now("UTC").tz_localize(None)
        return month_window(it)[1] + EMPTY_AFTER <= now

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        a, b = month_window(pd.Timestamp(it))
        rows = []
        for code in MBAS.values():
            rows.extend(get_rows(self.spec["path"], code, a, b))
        if not rows:
            return []
        path = pathlib.Path(temp_dir) / f"{self.dataset}_{a:%Y%m}.json"
        path.write_text(json.dumps(rows))
        return [str(path)]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        a, b = month_window(pd.Timestamp(it))
        rows = json.loads(pathlib.Path(input_files[0]).read_text())
        ds = to_dataset(rows, a, b, self.spec["units"])
        ds.attrs.update(
            title=f"eSett Open Data {self.spec['path']}",
            source=f"eSett Open Data API {self.spec['path']}",
            source_url=f"{BASE_URL}/{self.spec['path']}",
            license=LICENSE,
            license_url=LICENSE_URL,
            attribution=ATTRIBUTION,
            time_convention="UTC; start of the settlement period",
            sign_convention=SIGN_CONVENTION,
            dtype_note="float64: values are stored as published (up to 6 decimals)",
            mba_codes=", ".join(f"{n}={c}" for n, c in MBAS.items()),
        )
        return ds

    def run_partition(self, it, check_present: bool = True, refresh: bool = False) -> bool:
        """Write a month into its slot of the dense grid.

        Only steps not yet ingested are written. With ``refresh`` the month is fetched again
        even if complete and upstream revisions of stored steps are applied in a new commit.
        """
        repo = self.get_icechunk_repo()
        if check_present and not refresh and not self.missing_timesteps(pd.DatetimeIndex([it])):
            return False
        with self.local_tempdir() as temp_dir:
            files = self.fetch(it, temp_dir=temp_dir)
            if not files:
                logger.info(f"{self.name}: nothing for {it}")
                if self._is_settled_empty(it):
                    month = f"{pd.Timestamp(it):%Y-%m}"
                    add_group_item(repo, self.group, "upstream_empty_months", month)
                return False
            ds = self.process(files, it, temp_dir=temp_dir)
            coerced = int(ds.attrs.pop("coerced_to_nan", 0))
            grid = dense_grid(self.spec["first"] + "-01", HORIZON, STEP)
            message = f"Write {self.dataset} {pd.Timestamp(it):%Y-%m}"
            written = write_dense_region(
                repo,
                ds,
                self.group,
                grid,
                CHUNK_STEPS,
                message,
                revise=refresh,
                unlist=("upstream_empty_months", f"{pd.Timestamp(it):%Y-%m}"),
            )
            add_group_count(repo, self.group, "coerced_to_nan", coerced)
            return written > 0
