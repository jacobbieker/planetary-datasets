"""Dagster asset for EPA CAMPD hourly emissions (``bkr/obs/emissions/campd_hourly.icechunk``).

Monthly partitions. Needs ``CAMPD_API_KEY`` in the run environment; no schedule.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.energy.campd import FIRST_MONTH, CAMPDHourlyProvider

campd_hourly_asset = make_provider_asset(
    CAMPDHourlyProvider,
    freq="MS",
    memory_gb=8,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
    tags={SCHEDULE_TAG: "manual"},
    description="EPA CAMPD hourly unit emissions and load (CEMS); needs CAMPD_API_KEY",
    kinds={"icechunk", "s3"},
)

__all__ = ["campd_hourly_asset"]
