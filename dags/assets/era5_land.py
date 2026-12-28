"""Dagster asset for ERA5-Land hourly land-surface reanalysis.

One UTC day per partition into ``bkr/ifs/era5_land/hourly.icechunk``; see
:mod:`planetary_datasets.providers.era5_land`. Days newer than the dataset's latency are
skipped by the provider. The asset is kept off the schedules: the history starts in 1950.
"""

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.era5_land import LATENCY_DAYS, ERA5LandProvider

era5_land_partitions = dg.DailyPartitionsDefinition(
    start_date=ERA5LandProvider.start_date.strftime("%Y-%m-%d"), end_offset=-LATENCY_DAYS
)


@dg.asset(
    name="era5_land_hourly",
    description=ERA5LandProvider.__doc__,
    key_prefix=["reanalysis"],
    partitions_def=era5_land_partitions,
    compute_kind="python",
    metadata={"source": dg.MetadataValue.text("copernicus-cds")},
    tags={
        SCHEDULE_TAG: "manual",
        "dagster/concurrency_key": "copernicus-cds",
        "dagster/max_runtime": str(60 * 60 * 6),
    },
)
def era5_land_hourly(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """One day of ERA5-Land hydrology variables."""
    provider = ERA5LandProvider()
    it = pd.Timestamp(context.partition_time_window.start).tz_localize(None)
    written = provider.run_partition(it)
    return dg.MaterializeResult(
        metadata={
            "partition": dg.MetadataValue.text(str(it)),
            "store": dg.MetadataValue.text(provider.store_path),
            "written": dg.MetadataValue.bool(written),
        }
    )
