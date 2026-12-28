"""Dagster asset for the DOE OE-417 annual summaries (``bkr/obs/grid/oe417.icechunk``).

Yearly partitions; the in-progress year is excluded because its workbook keeps changing and
a year is written once. No schedule: run after DOE publishes the prior year's summary.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.oe417 import FIRST_YEAR, OE417Provider

oe417_asset = make_provider_asset(
    OE417Provider,
    freq="YS",
    memory_gb=2,
    partitions_def=dg.TimeWindowPartitionsDefinition(
        cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d", start=f"{FIRST_YEAR}-01-01", end_offset=0
    ),
    tags={SCHEDULE_TAG: "manual"},
    description="DOE OE-417 electric disturbance events, annual summaries (public domain)",
    kinds={"icechunk", "s3"},
)

__all__ = ["oe417_asset"]
