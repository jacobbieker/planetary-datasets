"""Dagster assets for the virtual references over the NOAA GEFS v12 reforecast (2000-2019).

One yearly partition per store, run oldest year first: the stores append along ``init_time`` and
refuse a run older than their newest. The archive is closed, so the assets are manual only.
"""

# NOTE: no ``from __future__ import annotations``; Dagster reads the raw annotations.

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.virtualized.gefsv12_reforecast import (
    END,
    START,
    GefsReforecastProvider,
)

YEARLY = dg.StaticPartitionsDefinition(
    [f"{year}-01-01" for year in range(START.year, END.year + 1)]
)


def _reference_year(product: str, context: dg.AssetExecutionContext) -> dg.Output[int]:
    year = pd.Timestamp(context.partition_key).year
    days = pd.date_range(f"{year}-01-01", f"{year}-12-31")
    commits = GefsReforecastProvider(product).run_range(days)
    return dg.Output(value=commits, metadata={"year": dg.MetadataValue.int(year)})


@dg.asset(
    name="gefsv12_reforecast_0p25",
    description="NOAA GEFS v12 reforecast, 0.25 degree Days:1-10 fields as virtual references",
    key_prefix=["gfs"],
    compute_kind="virtualizarr",
    partitions_def=YEARLY,
    tags={SCHEDULE_TAG: "manual"},
    op_tags={"dagster/concurrency_key": "gefsv12_reforecast_0p25"},
)
def gefsv12_reforecast_0p25(context: dg.AssetExecutionContext) -> dg.Output[int]:
    """Reference one year of runs into the 0.25 degree store."""
    return _reference_year("0p25", context)


@dg.asset(
    name="gefsv12_reforecast_0p50",
    description="NOAA GEFS v12 reforecast, 0.5 degree Days:10-16, Days:10-35 and coarse levels",
    key_prefix=["gfs"],
    compute_kind="virtualizarr",
    partitions_def=YEARLY,
    tags={SCHEDULE_TAG: "manual"},
    op_tags={"dagster/concurrency_key": "gefsv12_reforecast_0p50"},
)
def gefsv12_reforecast_0p50(context: dg.AssetExecutionContext) -> dg.Output[int]:
    """Reference one year of runs into the 0.5 degree store."""
    return _reference_year("0p50", context)


__all__ = ["gefsv12_reforecast_0p25", "gefsv12_reforecast_0p50"]
