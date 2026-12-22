"""Dagster asset for the EAGLE-I county outage archive (ORNL, Figshare, CC BY 4.0).

ORNL adds one calendar-year file each spring for the previous year, so the asset is
partitioned by year and kept off the schedules: it is run by hand after a release. A year
that is not published yet fetches nothing and counts as skipped.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.grid_eagle_i import FIRST_YEAR, EagleIOutagesProvider

grid_eagle_i_asset = make_provider_asset(
    EagleIOutagesProvider,
    name="grid-eagle-i",
    freq="400D",
    memory_gb=6,
    partitions_def=dg.TimeWindowPartitionsDefinition(
        cron_schedule="0 0 1 1 *", start=f"{FIRST_YEAR}-01-01", fmt="%Y-%m-%d"
    ),
    tags={SCHEDULE_TAG: "manual"},
    description="EAGLE-I county customers-out, 15-minute, one year per partition",
    kinds={"icechunk", "s3"},
)

__all__ = ["grid_eagle_i_asset"]
