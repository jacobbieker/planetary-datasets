"""SMARD (Bundesnetzagentur) German electricity market data: load, generation, prices, forecasts.

Source: the keyless chart-data JSON behind https://www.smard.de/ (``/app/chart_data``). Each
series has a weekly file of 15-minute values.

Licence, as stated on the SMARD download centre (https://www.smard.de/en/downloadcenter/
download-market-data): "Under the CC BY 4.0 licence, data from SMARD can be downloaded, stored and
used free of charge." The site's own text is licensed "under the Creative Commons Attribution-No
Derivative 4.0 International Licence" (https://www.smard.de/en/impressum); that covers the site
text, which is not copied. Attribution: "Bundesnetzagentur | SMARD.de".

Store ``bkr/obs/grid/smard.icechunk``, one Zarr group per region (``DE``: Germany from
2015-01; ``DE-LU``: the Germany-Luxembourg bidding zone from 2018-10), naive UTC ``time`` on the
15-minute grid. Generation, load and forecast values are MWh per 15-minute step as published
(multiply by 4 for MW); prices are EUR/MWh. Gaps are NaN. Months are written once complete,
three days after they end (day-ahead prices and forecasts run past the end of the data).

Price (``price_day_ahead``, SMARD filter 4169). SMARD serves it only for the DE-LU bidding zone and
only from 2018-10-01 (every region code returns the same series), so it is NaN in the ``DE``
group before then; the earlier DE-AT-LU zone price is not served. Before 2025-10-01 the day-ahead
market had hourly products, so each hourly price appears four times (once per quarter-hour);
from 2025-10-01 it has genuine 15-minute prices. The DE and DE-LU groups overlap from 2018-10:
they hold the same price, while load and generation differ by Luxembourg.

Each group has a dense, preallocated 15-minute ``time`` axis from the region's first month to
``HORIZON`` (NaN until written) and an ``ingested`` int8 flag per step. A month is written into
its own slot by index, so ``time`` stays sorted whatever order months arrive in, and a month
counts as present only when all its steps are flagged; a gap is filled by writing just the
steps not yet flagged, leaving stored values unchanged.
"""

from __future__ import annotations

import pathlib
from typing import List

import numpy as np
import pandas as pd
import requests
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

BASE_URL = "https://www.smard.de/app/chart_data"
USER_AGENT = "planetary-datasets (smard)"
LICENSE = (
    "Under the CC BY 4.0 licence, data from SMARD can be downloaded, stored and used free of "
    "charge."
)
LICENSE_URL = "https://www.smard.de/en/downloadcenter/download-market-data"
SITE_LICENSE = (
    "Unless otherwise indicated, the content of this website is licensed under the Creative "
    "Commons Attribution-No Derivative 4.0 International Licence (site text only, not copied)."
)
ATTRIBUTION = "Bundesnetzagentur | SMARD.de"
LAG = pd.Timedelta("3D")
#: Months re-fetched on every scheduled run to pick up upstream revisions. SMARD republishes
#: corrected generation and load values for a while after the first publication, in practice up
#: to a couple of months (no formal settlement lag is documented), so three months are rechecked.
REVISION_MONTHS = 3
_SLEEP_S = 0.25

#: SMARD filter id -> (variable, long name, units). Forecast ids checked against the published
#: values: ``forecast_wind_pv`` equals offshore + onshore + PV.
SERIES = {
    1223: ("gen_lignite", "Generation: lignite", "MWh"),
    1224: ("gen_nuclear", "Generation: nuclear", "MWh"),
    1225: ("gen_wind_offshore", "Generation: wind offshore", "MWh"),
    1226: ("gen_hydro", "Generation: hydropower", "MWh"),
    1227: ("gen_other_conventional", "Generation: other conventional", "MWh"),
    1228: ("gen_other_renewable", "Generation: other renewable", "MWh"),
    4066: ("gen_biomass", "Generation: biomass", "MWh"),
    4067: ("gen_wind_onshore", "Generation: wind onshore", "MWh"),
    4068: ("gen_solar", "Generation: photovoltaics", "MWh"),
    4069: ("gen_hard_coal", "Generation: hard coal", "MWh"),
    4070: ("gen_pumped_storage", "Generation: pumped storage", "MWh"),
    4071: ("gen_gas", "Generation: natural gas", "MWh"),
    410: ("load_total", "Grid load, total", "MWh"),
    4359: ("load_residual", "Residual load", "MWh"),
    4387: ("load_pumped_storage", "Pumped-storage consumption", "MWh"),
    4169: (
        "price_day_ahead",
        "Day-ahead wholesale price, DE-LU bidding zone (2018-10 on; hourly x4 before 2025-10-01)",
        "EUR/MWh",
    ),
    3791: ("forecast_wind_offshore", "Forecast generation: wind offshore", "MWh"),
    123: ("forecast_wind_onshore", "Forecast generation: wind onshore", "MWh"),
    125: ("forecast_solar", "Forecast generation: photovoltaics", "MWh"),
    5097: ("forecast_wind_pv", "Forecast generation: wind and photovoltaics", "MWh"),
    122: ("forecast_total", "Forecast generation: total", "MWh"),
}
#: End of the preallocated time axis; a month past it needs the axis extended first.
HORIZON = "2030-01-01"
#: Steps per chunk along time (one week of 15-minute steps).
CHUNK_STEPS = 672
#: Region -> first month with data.
REGIONS = {"DE": "2015-01", "DE-LU": "2018-10"}


def _get_json(url: str, session=None) -> dict | None:
    """GET ``url`` as JSON with retries; ``None`` on 404 (no such series or week)."""
    return get_json_with_retries(
        url,
        session=session,
        headers={"User-Agent": USER_AGENT},
        timeout=60,
        attempts=5,
        retry_statuses=(429, 503),
        status_wait=20,
        pause=_SLEEP_S,
        none_on_404=True,
    )


def week_starts(filter_id: int, region: str, session=None) -> np.ndarray:
    """Epoch-millisecond starts of the weekly files published for a series."""
    data = _get_json(f"{BASE_URL}/{filter_id}/{region}/index_quarterhour.json", session)
    return np.asarray(data["timestamps"] if data else [], dtype="int64")


def fetch_series(
    filter_id: int, region: str, start: pd.Timestamp, end: pd.Timestamp, session=None
) -> pd.Series:
    """Values of one series in ``[start, end)`` (naive UTC) on their native timestamps.

    Args:
        filter_id: Key of :data:`SERIES`.
        region: Key of :data:`REGIONS`.
        start: Window start, naive UTC.
        end: Window end (exclusive), naive UTC.
        session: Optional ``requests.Session``.

    Returns:
        float32 Series indexed by naive UTC time, NaN where SMARD has no value.
    """
    lo_ms = int(start.value // 10**6)
    hi_ms = int(end.value // 10**6)
    weeks = week_starts(filter_id, region, session)
    if weeks.size == 0:
        return pd.Series(dtype="float32")
    first = weeks[weeks <= lo_ms].max() if (weeks <= lo_ms).any() else weeks.min()
    picked = weeks[(weeks >= first) & (weeks < hi_ms)]
    stamps, values = [], []
    for week in picked:
        url = f"{BASE_URL}/{filter_id}/{region}/{filter_id}_{region}_quarterhour_{week}.json"
        data = _get_json(url, session)
        for stamp, value in (data or {}).get("series", []):
            if lo_ms <= stamp < hi_ms:
                stamps.append(stamp)
                values.append(np.nan if value is None else value)
    index = pd.to_datetime(np.asarray(stamps, dtype="int64"), unit="ms")
    series = pd.Series(np.asarray(values, dtype="float32"), index=index)
    duplicated = series.index.duplicated(keep=False)
    if duplicated.any():
        spread = series[duplicated].groupby(level=0).nunique(dropna=False)
        logger.warning(
            f"SMARD {filter_id}/{region}: {int(duplicated.sum())} rows share "
            f"{int(spread.size)} timestamps, {int((spread > 1).sum())} with differing values; "
            "keeping the last"
        )
    return series[~series.index.duplicated(keep="last")]


def _window(start: pd.Timestamp) -> tuple[pd.Timestamp, pd.Timestamp]:
    a = pd.Timestamp(start)
    return a, a + pd.offsets.MonthBegin(1)


def _month_window(start) -> tuple[pd.Timestamp, pd.Timestamp, int]:
    """The month at ``start``, its end, and the number of 15-minute steps it holds."""
    a, b = _window(pd.Timestamp(start))
    return a, b, int((b - a) / pd.Timedelta("15min"))


class SmardProvider(BaseProvider):
    """One month of one SMARD region per partition, written once complete.

    Args:
        region: Key of :data:`REGIONS`.
    """

    name = "smard"
    append_dim = "time"
    store_prefix = "bkr/obs/grid/smard.icechunk"
    guard_memory = False

    def __init__(self, region: str = "DE-LU", config=None):
        if region not in REGIONS:
            raise ValueError(f"unknown region {region!r}; one of {sorted(REGIONS)}")
        super().__init__(config=config)
        self.region = region
        self.group = region
        self.name = f"smard_{region.lower().replace('-', '_')}"

    def partitions(self, start=None, end=None) -> pd.DatetimeIndex:
        """Month starts from ``start`` (default: the region's first) that are final."""
        start = pd.Timestamp(start or REGIONS[self.region] + "-01")
        end = pd.Timestamp(end) if end is not None else pd.Timestamp.now("UTC").tz_localize(None)
        return pd.DatetimeIndex(
            [s for s in pd.date_range(start, end, freq="MS") if _window(s)[1] + LAG <= end]
        )

    def missing_timesteps(self, desired):
        """Partitions in ``desired`` whose month does not hold every 15-minute step yet."""
        stored = ingested_times(self.get_icechunk_repo(), self.group)
        return missing_windows(stored, desired, _month_window)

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
        grid = pd.date_range(a, b, freq="15min", inclusive="left")
        frame = pd.DataFrame(index=grid)
        with requests.Session() as session:
            for filter_id, (name, _, _) in SERIES.items():
                series = fetch_series(filter_id, self.region, a, b, session)
                frame[name] = series.reindex(grid)
        if frame.isna().all().all():
            return []
        path = pathlib.Path(temp_dir) / f"smard_{self.region}_{a:%Y%m}.parquet"
        frame.rename_axis("time").to_parquet(path)
        return [str(path)]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        frame = pd.read_parquet(input_files[0])
        ds = xr.Dataset.from_dataframe(frame.astype("float32"))
        for filter_id, (name, long_name, units) in SERIES.items():
            ds[name].attrs.update(long_name=long_name, units=units, smard_filter_id=filter_id)
        ds["price_day_ahead"].attrs.update(
            bidding_zone="DE-LU",
            first_available="2018-10-01",
            resolution_note="hourly price repeated per quarter-hour before 2025-10-01",
        )
        ds.attrs.update(
            title=f"SMARD market data, {self.region}",
            source="SMARD chart-data JSON (Bundesnetzagentur)",
            source_url=LICENSE_URL,
            license=LICENSE,
            license_url=LICENSE_URL,
            site_license=SITE_LICENSE,
            attribution=ATTRIBUTION,
            region=self.region,
            time_convention="UTC; start of the 15-minute interval",
            energy_note="generation/load/forecast values are MWh per 15-minute step; MW = x4",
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
            grid = dense_grid(REGIONS[self.region] + "-01", HORIZON, "15min")
            message = f"Write {self.region} {pd.Timestamp(it):%Y-%m}"
            written = write_dense_region(
                repo, ds, self.group, grid, CHUNK_STEPS, message, revise=refresh
            )
            return written > 0
