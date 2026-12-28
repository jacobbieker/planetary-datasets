"""Dagster asset for the GHCNh station archive (``bkr/obs/ghcnh_stations.icechunk``).

One partition per calendar year. The archive is closed and backfilled by hand, so the
asset is kept off the schedules. Years may be materialised in any order; each partition
resumes at the first station block not yet committed.
"""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.ghcnh_archive import (
    FIRST_YEAR,
    GHCNHourlyArchiveProvider,
)

ghcnh_stations_asset = make_provider_asset(
    GHCNHourlyArchiveProvider,
    name="ghcnh-stations",
    freq="YS",
    memory_gb=6,
    max_runtime_hours=24,
    partitions_def=dg.TimeWindowPartitionsDefinition(
        start=f"{FIRST_YEAR}", cron_schedule="0 0 1 1 *", fmt="%Y", end_offset=-1
    ),
    tags={SCHEDULE_TAG: "manual"},
    description="NOAA GHCN-hourly station observations, one year per partition",
    kinds={"icechunk", "s3"},
)

__all__ = ["ghcnh_stations_asset"]
