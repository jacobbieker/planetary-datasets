"""Dagster asset for the USWTDB wind turbine snapshots (``bkr/obs/energy/uswtdb.icechunk``).

Daily partitions keyed by release date; run the partition of a new USGS release (about
quarterly). No schedule.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.energy.uswtdb import FIRST_RELEASE, USWTDBProvider

uswtdb_asset = make_provider_asset(
    USWTDBProvider,
    freq="D",
    memory_gb=2,
    partitions_def=dg.DailyPartitionsDefinition(start_date=FIRST_RELEASE),
    tags={SCHEDULE_TAG: "manual"},
    description="USGS US Wind Turbine Database, dated release snapshots (public domain)",
    kinds={"icechunk", "s3"},
)

__all__ = ["uswtdb_asset"]
