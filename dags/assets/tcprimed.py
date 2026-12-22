"""Dagster asset for the TC PRIMED file index; one calendar year per partition, by hand."""

# No `from __future__ import annotations`: Dagster inspects the `context` annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.tcprimed import FIRST_YEAR, TCPrimedIndexProvider

tcprimed_index = make_provider_asset(
    TCPrimedIndexProvider,
    name="tcprimed_index",
    freq="YS",
    memory_gb=1,
    partitions_def=dg.TimeWindowPartitionsDefinition(
        start=f"{FIRST_YEAR}-01-01", cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d", end_offset=-1
    ),
    description="Index of NOAA NCEI TC PRIMED files (S3 URIs), one year per partition",
    tags={SCHEDULE_TAG: "manual", "dagster/concurrency_key": "noaa-s3"},
    kinds={"icechunk", "s3"},
)

__all__ = ["tcprimed_index"]
