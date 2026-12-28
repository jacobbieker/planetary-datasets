"""Dagster asset for the daily MODIS snow cover reduced to a 0.05 degree grid.

One daily partition; all the work is in
:class:`~planetary_datasets.providers.modis_snow.ModisSnowProvider`. The archive is closed to
the schedule: it is backfilled on demand.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.modis_snow import START, ModisSnowProvider

modis_snow_asset = make_provider_asset(
    ModisSnowProvider,
    name="modis-snow",
    freq="1D",
    memory_gb=4,
    tags={SCHEDULE_TAG: "manual"},
    partitions_def=dg.DailyPartitionsDefinition(start_date=f"{START:%Y-%m-%d}"),
    description="MODIS Terra/Aqua daily snow cover (10A1) reduced to a 0.05 degree grid",
    kinds={"icechunk", "s3"},
)

__all__ = ["modis_snow_asset"]
