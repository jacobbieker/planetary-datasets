"""Dagster asset for the NWM v3.0 CONUS reach geometry (chunk references, one snapshot)."""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.virtualized.nwm_routelink import NwmRouteLinkProvider

nwm_routelink_asset = make_provider_asset(
    NwmRouteLinkProvider,
    name="nwm-routelink",
    freq="1D",
    memory_gb=4,
    # One static snapshot: a single day partition, whose date means nothing.
    partitions_def=dg.DailyPartitionsDefinition(start_date="2023-01-01", end_date="2023-01-02"),
    tags={SCHEDULE_TAG: "manual"},
    description="NWM v3.0 CONUS reach geometry as references into the NOAA retrospective bucket",
    kinds={"icechunk", "s3"},
)

__all__ = ["nwm_routelink_asset"]
