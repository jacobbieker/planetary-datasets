"""Svenska kraftnat Data Service (Sweden): physical power flows and reserve capacity markets.

Source: the open CKAN API ``https://data.svk.se/sv/api/3/action/datastore_search`` (no key, token
or registration; see https://data.svk.se/blog/api_guide).

Licence, from https://data.svk.se/about: "The information available on Svenska kraftnat's Data
Service is covered by an open license: Creative Commons Attribution (CC BY 4.0)", commercial use
allowed. Required credit: "Source: Svenska kraftnat (data.svk.se)".

Store ``bkr/obs/grid/svk.icechunk``, one Zarr group per dataset::

    physical_flows  net_cross_border_physical_flows, 15 min from 2022-01, ``power`` (MW) on
                    ``(time, link)`` for the 28 directed bidding-zone links ``FROM>TO``
    afrr_capacity   aFRR capacity market, hourly from 2022-05, ``price`` (EUR/MW) and ``volume``
                    (MW) on ``(time, zone, direction)`` for SE1-SE4 and up/down
    mfrr_capacity   mFRR capacity market, hourly from 2023-10, same layout

Each group has a dense preallocated ``time`` axis (naive UTC, start of the period) to ``HORIZON``
and an ``ingested`` flag per step, so a month is written into its own slot and ``time`` stays
sorted in any order; ``run_partition(..., refresh=True)`` applies upstream revisions in a new
commit (see ``write_dense_region``). Months are written once complete (three days after the end).

The API has no range filter, so a month is located by a binary search on the sorted
``start_time_utc`` and read with ``limit``/``offset`` pages. A link or zone/direction outside
the fixed sets raises an error rather than being dropped. Values are float64 as published; a
value that is not numeric is set to NaN, logged and counted in the group attribute
``coerced_to_nan``. Flows are directed: the row ``FROM>TO`` is the power flowing from ``FROM`` to
``TO``; the opposite direction is its own link and is NaN at steps where Svenska kraftnat
published only one direction. Values are passed through unchanged.
"""

from __future__ import annotations

import json
import pathlib
from typing import List

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import get_json_with_retries
from planetary_datasets.common.store import (
    add_group_count,
    dense_grid,
    ingested_times,
    missing_windows,
    write_dense_region,
)

API = "https://data.svk.se/sv/api/3/action/datastore_search"
USER_AGENT = "planetary-datasets (svk)"
LICENSE = (
    "The information available on Svenska kraftnat's Data Service is covered by an open license: "
    "Creative Commons Attribution (CC BY 4.0)."
)
LICENSE_URL = "https://data.svk.se/about"
ATTRIBUTION = "Source: Svenska kraftnat (data.svk.se)"
LAG = pd.Timedelta("3D")
REVISION_MONTHS = 3
HORIZON = "2030-01-01"
PAGE = 32000
_SLEEP_S = 0.3

LINKS = [
    "DELU>SE4", "DK1>SE3", "DK2>SE4", "FI>SE1", "FI>SE3", "LT>SE4", "NO1>SE3", "NO3>SE2",
    "NO4>SE1", "NO4>SE2", "PL>SE4", "SE1>FI", "SE1>NO4", "SE1>SE2", "SE2>NO3", "SE2>NO4",
    "SE2>SE1", "SE2>SE3", "SE3>DK1", "SE3>FI", "SE3>NO1", "SE3>SE2", "SE3>SE4", "SE4>DELU",
    "SE4>DK2", "SE4>LT", "SE4>PL", "SE4>SE3",
]  # fmt: skip
ZONES = ["SE1", "SE2", "SE3", "SE4"]
DIRECTIONS = ["up", "down"]
DATASETS = {
    "physical_flows": dict(
        resource="4aa94b88-9f42-4f0a-a6a8-8e47aadc782a",
        first="2022-01",
        step="15min",
        chunk_steps=672,
        title="Physical power flows between bidding zones",
    ),
    "afrr_capacity": dict(
        resource="6351d2cc-1657-43eb-b112-b8408c700529",
        first="2022-05",
        step="1h",
        chunk_steps=720,
        title="aFRR capacity market",
    ),
    "mfrr_capacity": dict(
        resource="0c56e30d-8fce-4c27-afc8-621c230ae34d",
        first="2023-10",
        step="1h",
        chunk_steps=720,
        title="mFRR capacity market",
    ),
}


def _page(resource: str, offset: int, limit: int, session=None) -> list[dict]:
    """One page of records sorted by ``start_time_utc`` (ties by ``_id``)."""
    params = {
        "resource_id": resource,
        "limit": limit,
        "offset": offset,
        "sort": "start_time_utc asc, _id asc",
    }
    body = get_json_with_retries(
        API,
        session=session,
        params=params,
        headers={"User-Agent": USER_AGENT},
        timeout=300,
        attempts=6,
        retry_statuses=(429, 502, 503),
        status_wait=30,
        pause=_SLEEP_S,
    )
    if not body.get("success"):
        raise RuntimeError(f"Svk API error for {resource}: {body.get('error')}")
    return body["result"]["records"]


def first_offset(resource: str, start: pd.Timestamp, session=None) -> int:
    """Offset of the first record with ``start_time_utc >= start`` (binary search)."""
    probe = _page(resource, 0, 1, session)
    if not probe:
        return 0
    total = get_json_with_retries(
        API,
        session=session,
        params={"resource_id": resource, "limit": 0},
        headers={"User-Agent": USER_AGENT},
        pause=_SLEEP_S,
    )["result"]["total"]
    low, high = 0, int(total)
    while low < high:
        mid = (low + high) // 2
        record = _page(resource, mid, 1, session)
        if record and pd.Timestamp(record[0]["start_time_utc"]) < start:
            low = mid + 1
        else:
            high = mid
    return low


def get_rows(resource: str, start, end, session=None) -> list[dict]:
    """Records with ``start <= start_time_utc < end`` (naive UTC)."""
    start, end = pd.Timestamp(start), pd.Timestamp(end)
    offset = first_offset(resource, start, session)
    rows: list[dict] = []
    while True:
        page = _page(resource, offset, PAGE, session)
        if not page:
            break
        offset += len(page)
        for row in page:
            if pd.Timestamp(row["start_time_utc"]) >= end:
                return rows
            rows.append(row)
        if len(page) < PAGE:
            break
    return rows


def _numeric(frame: pd.DataFrame, columns: list[str]) -> tuple[pd.DataFrame, int]:
    """``columns`` as float64, and how many non-numeric values became NaN."""
    numeric = frame[columns].apply(pd.to_numeric, errors="coerce").astype("float64")
    coerced = int((numeric.isna() & frame[columns].notna()).to_numpy().sum())
    if coerced:
        logger.warning(f"Svk: {coerced} non-numeric values set to NaN")
    return numeric, coerced


def to_dataset(rows: list[dict], dataset: str, start, end) -> xr.Dataset:
    """Records to a dataset on the regular grid ``[start, end)`` of ``dataset``.

    Raises:
        ValueError: If a link, zone or direction is outside the fixed sets.
    """
    spec = DATASETS[dataset]
    grid = pd.date_range(start, end, freq=spec["step"], inclusive="left")
    if not rows:
        return xr.Dataset(attrs={"coerced_to_nan": 0})
    df = pd.DataFrame(rows)
    df["time"] = pd.to_datetime(df["start_time_utc"])
    if dataset == "physical_flows":
        df["link"] = df["from_bidding_zone"] + ">" + df["to_bidding_zone"]
        unknown = sorted(set(df["link"]) - set(LINKS))
        keys, values, dims = ["link"], ["power"], ("time", "link")
        coords = {"link": LINKS}
        units = {"power": "MW"}
    else:
        unknown = sorted(
            (set(df["bidding_zone"]) - set(ZONES))
            | (set(df["reserve_direction"]) - set(DIRECTIONS))
        )
        df = df.rename(columns={"bidding_zone": "zone", "reserve_direction": "direction"})
        keys, values, dims = (
            ["zone", "direction"],
            ["price", "volume"],
            ("time", "zone", "direction"),
        )
        coords = {"zone": ZONES, "direction": DIRECTIONS}
        units = {"price": "EUR/MW", "volume": "MW"}
    if unknown:
        raise ValueError(f"Svk {dataset}: unknown values {unknown}; extend the fixed sets")
    numeric, coerced = _numeric(df, values)
    df[values] = numeric
    duplicated = df.duplicated(["time", *keys], keep=False)
    if duplicated.any():
        logger.warning(f"Svk: {int(duplicated.sum())} duplicate rows; keeping the last")
        df = df.drop_duplicates(["time", *keys], keep="last")
    ds = xr.Dataset.from_dataframe(df.set_index(["time", *keys])[values])
    ds = ds.reindex(time=grid, **coords).astype("float64")
    ds = ds.transpose(*dims)
    for name in values:
        ds[name].attrs["units"] = units[name]
    ds.attrs["coerced_to_nan"] = coerced
    return ds


def _window(start) -> tuple[pd.Timestamp, pd.Timestamp]:
    a = pd.Timestamp(start)
    return a, a + pd.offsets.MonthBegin(1)


class SvkProvider(BaseProvider):
    """One month of one Svenska kraftnat dataset per partition, written once complete.

    Args:
        dataset: Key of :data:`DATASETS`.
    """

    name = "svk"
    append_dim = "time"
    store_prefix = "bkr/obs/grid/svk.icechunk"
    guard_memory = False

    def __init__(self, dataset: str = "physical_flows", config=None):
        if dataset not in DATASETS:
            raise ValueError(f"unknown dataset {dataset!r}; one of {sorted(DATASETS)}")
        super().__init__(config=config)
        self.dataset = dataset
        self.spec = DATASETS[dataset]
        self.group = dataset
        self.name = f"svk_{dataset}"

    def _month_window(self, start) -> tuple[pd.Timestamp, pd.Timestamp, int]:
        a, b = _window(start)
        return a, b, int((b - a) / pd.Timedelta(self.spec["step"]))

    def partitions(self, start=None, end=None) -> pd.DatetimeIndex:
        """Month starts from ``start`` (default: the first) to the last that are final."""
        start = pd.Timestamp(start or self.spec["first"] + "-01")
        end = pd.Timestamp(end) if end is not None else pd.Timestamp.now("UTC").tz_localize(None)
        return pd.DatetimeIndex(
            [s for s in pd.date_range(start, end, freq="MS") if _window(s)[1] + LAG <= end]
        )

    def missing_timesteps(self, desired):
        """Partitions in ``desired`` whose month does not have every step ingested yet."""
        stored = ingested_times(self.get_icechunk_repo(), self.group)
        return missing_windows(stored, desired, self._month_window)

    def refresh_recent(self, now=None, months: int = REVISION_MONTHS) -> int:
        """Re-fetch the last ``months`` final months and apply upstream revisions.

        Returns:
            The number of months in which something was written.
        """
        recent = self.partitions(end=now)[-months:]
        return sum(bool(self.run_partition(month, refresh=True)) for month in recent)

    def fetch(self, it, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        a, b = _window(pd.Timestamp(it))
        rows = get_rows(self.spec["resource"], a, b)
        if not rows:
            return []
        path = pathlib.Path(temp_dir) / f"{self.dataset}_{a:%Y%m}.json"
        path.write_text(json.dumps(rows))
        return [str(path)]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        a, b = _window(pd.Timestamp(it))
        rows = json.loads(pathlib.Path(input_files[0]).read_text())
        ds = to_dataset(rows, self.dataset, a, b)
        ds.attrs.update(
            title=f"Svenska kraftnat Data Service: {self.spec['title']}",
            source="Svenska kraftnat Data Service (data.svk.se)",
            source_url=f"https://data.svk.se/sv/dataset/?resource={self.spec['resource']}",
            license=LICENSE,
            license_url=LICENSE_URL,
            attribution=ATTRIBUTION,
            time_convention="UTC; start of the period",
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
            coerced = int(ds.attrs.pop("coerced_to_nan", 0))
            grid = dense_grid(self.spec["first"] + "-01", HORIZON, self.spec["step"])
            message = f"Write {self.dataset} {pd.Timestamp(it):%Y-%m}"
            written = write_dense_region(
                repo, ds, self.group, grid, self.spec["chunk_steps"], message, revise=refresh
            )
            add_group_count(repo, self.group, "coerced_to_nan", coerced)
            return written > 0
