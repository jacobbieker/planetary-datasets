"""Dagster asset for the GB System Average Price of gas (ONS, OGL v3.0).

Daily partitions; the ONS workbook lags about ten days, so a day that is not published yet is
retried. See :mod:`planetary_datasets.providers.fuel_prices`. Manual tag: no default schedule.
"""

# No `from __future__ import annotations`: Dagster inspects the asset's `context` annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.fuel_prices import FIRST_DAY, FuelPricesProvider

fuel_prices_assets = [
    make_provider_asset(
        FuelPricesProvider,
        freq="1D",
        memory_gb=1,
        partitions_def=dg.DailyPartitionsDefinition(start_date=FIRST_DAY),
        description="GB System Average Price of gas (ONS, OGL v3.0), one gas day per partition",
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
]

__all__ = ["fuel_prices_assets"]
