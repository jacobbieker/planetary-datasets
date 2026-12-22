"""Dagster asset for the Census 2021 bulk tables (``bkr/obs/demographics/uk_census2021.icechunk``).

One closed-archive partition (2021); backfilled by hand, not scheduled.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.demographics.uk_census2021 import UKCensus2021Provider

uk_census2021_asset = make_provider_asset(
    UKCensus2021Provider,
    freq="YS",
    memory_gb=8,
    partitions_def=dg.TimeWindowPartitionsDefinition(
        start="2021-01-01", cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d", end="2022-01-01"
    ),
    tags={SCHEDULE_TAG: "manual"},
    description="England and Wales Census 2021 bulk tables from ONS via Nomis (OGL v3)",
    kinds={"icechunk", "s3"},
)

__all__ = ["uk_census2021_asset"]
