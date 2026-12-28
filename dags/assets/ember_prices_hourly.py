"""Dagster asset for Ember hourly European day-ahead prices (``bkr/obs/energy/ember_prices_hourly.icechunk``).

Monthly partitions of complete months; no schedule (run after Ember's monthly update).
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.energy.ember_prices_hourly import (
    FIRST_MONTH,
    EmberPricesHourlyProvider,
)

ember_prices_hourly_asset = make_provider_asset(
    EmberPricesHourlyProvider,
    freq="MS",
    memory_gb=4,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
    tags={SCHEDULE_TAG: "manual"},
    description="Ember hourly European day-ahead wholesale prices by country (CC BY 4.0)",
    kinds={"icechunk", "s3"},
)

__all__ = ["ember_prices_hourly_asset"]
