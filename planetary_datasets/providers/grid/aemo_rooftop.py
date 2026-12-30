"""AEMO NEM rooftop PV (ROOFTOP_PV_ACTUAL): half-hourly regional rooftop solar output.

AEMO estimates the output of small-scale rooftop PV per NEM region (NSW1, QLD1, SA1, TAS1, VIC1)
every half hour from a sample of monitored systems (``MEASUREMENT``) and from satellite imagery
(``SATELLITE``). The monthly MMSDM archive carries both, with a quality indicator ``QI``. This is
the behind-the-meter generation estimate that AEMO subtracts when reporting operational demand,
so it is an estimate, not a meter reading.

It is written as the group ``rooftop_pv`` of the existing ``bkr/obs/grid/aemo.icechunk`` store
(the 5-minute dispatch data stays in the root group) with its own half-hourly ``time_30min``
axis: interval end, UTC (AEMO market time, UTC+10, minus 10 h). It is not called ``time``: the
root's 5-minute ``time`` is inherited by the group in ``xr.open_datatree``, which refuses a child
whose ``time`` differs from its parent's. Variables ``power_mw`` and ``quality_indicator`` have
dims ``(time_30min, region, source)``, ``source`` being ``measurement`` and ``satellite``. NaN
where a source gave no value. Values are as first published in the monthly archive; the store
keeps the month as ingested. The archive has the table from 2019 on; earlier
months are skipped.

Licence: AEMO Copyright Permissions Notice (see :mod:`planetary_datasets.providers.grid.aemo`).

Environment: none.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.store import existing_times, holds_data
from planetary_datasets.providers.grid.aemo import (
    HALF_HOUR,
    MARKET_OFFSET,
    REGIONS,
    IncompleteMonthError,
    _AemoMonthly,
    attrs,
    month_window,
    numeric,
    to_utc,
)

FIRST_MONTH = "2019-01-01"
GROUP = "rooftop_pv"
#: The group's time dimension and coordinate (the root's ``time`` is the 5-minute dispatch axis).
TIME = "time_30min"
SOURCES = ("measurement", "satellite")
MIN_COVERAGE = 0.99


def half_hour_axis(start: pd.Timestamp, end: pd.Timestamp) -> pd.DatetimeIndex:
    """Interval-end times, UTC, of the half hours of the market month ``[start, end)``."""
    return pd.date_range(start + HALF_HOUR, end, freq="30min") - MARKET_OFFSET


def rooftop_dataset(start: pd.Timestamp, end: pd.Timestamp, rows: pd.DataFrame) -> xr.Dataset:
    """The month's ``(time_30min, region, source)`` cube from the raw ``D`` rows of the table."""
    times = half_hour_axis(start, end)
    shape = (len(times), len(REGIONS), len(SOURCES))
    power = np.full(shape, np.nan, dtype="float32")
    quality = np.full(shape, np.nan, dtype="float32")
    rows = numeric(rows.copy(), ["POWER", "QI"])
    rows["time"] = to_utc(rows["INTERVAL_DATETIME"].str.strip('"')).values
    rows = rows.assign(
        t=times.get_indexer(pd.DatetimeIndex(rows["time"])),
        r=rows["REGIONID"].map({r: i for i, r in enumerate(REGIONS)}),
        s=rows["TYPE"].str.lower().map({s: i for i, s in enumerate(SOURCES)}),
    )
    unknown = rows[rows["r"].isna() | rows["s"].isna()]
    if len(unknown):
        seen = sorted(map(str, set(unknown["REGIONID"]) | set(unknown["TYPE"])))
        logger.warning(
            f"aemo rooftop: dropping {len(unknown)} row(s) with an unknown region or type: "
            f"{seen[:10]}"
        )
    rows = rows.dropna(subset=["r", "s"])
    rows = rows[rows["t"] >= 0]
    # The table also keeps a row per revision; the latest LASTCHANGED wins.
    if "LASTCHANGED" in rows:
        rows = rows.sort_values("LASTCHANGED", kind="stable")
    rows = rows.drop_duplicates(["t", "r", "s"], keep="last")
    index = (rows["t"].to_numpy(int), rows["r"].to_numpy(int), rows["s"].to_numpy(int))
    power[index] = rows["POWER"].to_numpy("float32")
    quality[index] = rows["QI"].to_numpy("float32")
    ds = xr.Dataset(
        {
            "power_mw": (
                (TIME, "region", "source"),
                power,
                {"units": "MW", "long_name": "estimated rooftop PV power, half-hour interval"},
            ),
            "quality_indicator": (
                (TIME, "region", "source"),
                quality,
                {"units": "1", "long_name": "AEMO quality indicator (QI) of the estimate"},
            ),
        },
        coords={
            TIME: times.to_numpy(dtype="datetime64[ns]"),
            "region": np.array(REGIONS, dtype="<U8"),
            "source": np.array(SOURCES, dtype="<U12"),
        },
        attrs=attrs("AEMO NEM rooftop PV estimates (ROOFTOP_PV_ACTUAL), half-hourly by region"),
    )
    ds.attrs["time_convention"] = "end of the half-hour interval, UTC (AEMO market time minus 10 h)"
    ds.attrs["sources"] = "measurement: from monitored systems; satellite: from satellite imagery"
    return ds


class AemoRooftopProvider(_AemoMonthly, BaseProvider):
    """NEM rooftop PV estimates by region, one month a partition, group ``rooftop_pv``."""

    name = "grid-aemo-rooftop"
    store_prefix = "bkr/obs/grid/aemo.icechunk"
    group = GROUP
    append_dim = TIME
    alignment_coords = ("region", "source")
    tables = {"rooftop": ("ROOFTOP_PV_ACTUAL",)}
    required = ("rooftop",)
    guard_memory = False

    def fetch(self, it, temp_dir=None, **kwargs):
        """Download the month's table; [] before 2019 or until published."""
        start, _ = month_window(it)
        if start < pd.Timestamp(FIRST_MONTH):
            return []
        return super().fetch(it, temp_dir=temp_dir, **kwargs)

    def missing_timesteps(self, desired):
        """Months whose first interval is not stored in the group."""
        repo = self.get_icechunk_repo()
        if not holds_data(repo, GROUP):
            return list(desired)
        have = np.asarray(existing_times(repo, TIME, group=GROUP))
        out = []
        for it in desired:
            start, end = month_window(it)
            first = np.datetime64(half_hour_axis(start, end)[0], "ns")
            if not np.isin(first, have).any():
                out.append(it)
        return out

    def process(self, input_files, it, temp_dir=None, **kwargs):
        """Assemble the month.

        Raises if a region's measurement covers under 99% of the intervals; a thin satellite
        series only logs a warning.
        """
        start, end = month_window(it)
        rows = self.load(
            input_files,
            "rooftop",
            ["INTERVAL_DATETIME", "REGIONID", "POWER", "LASTCHANGED", "TYPE", "QI"],
        )
        ds = rooftop_dataset(start, end, rows)
        finite = np.isfinite(ds["power_mw"].values)
        for region_index, region in enumerate(REGIONS):
            for source_index, source in enumerate(SOURCES):
                have = int(finite[:, region_index, source_index].sum())
                if have >= MIN_COVERAGE * ds.sizes[TIME]:
                    continue
                message = (
                    f"{self.name}: {region} {source} covers {have} of {ds.sizes[TIME]} "
                    f"intervals of {start:%Y-%m}"
                )
                if source == "satellite":
                    # The satellite estimate has gaps of a few percent in some months.
                    logger.warning(message)
                else:
                    raise IncompleteMonthError(message)
        return ds


PROVIDERS = (AemoRooftopProvider,)
