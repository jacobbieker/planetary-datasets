"""Dagster asset for the measured-GIC store built from open Zenodo records (closed archive)."""

# No `from __future__ import annotations`: Dagster inspects the `context` annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.gic_published import GICPublishedProvider

# The sources span 2000-2021; one monthly partition each, so the definition covers them
# and the months with no source write nothing.
gic_published = make_provider_asset(
    GICPublishedProvider,
    freq="MS",
    memory_gb=8,
    max_runtime_hours=4,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date="2000-07-01", end_date="2021-11-01"),
    tags={SCHEDULE_TAG: "manual"},
    kinds={"icechunk", "s3"},
)

__all__ = ["gic_published"]
