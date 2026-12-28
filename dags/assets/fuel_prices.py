"""Dagster assets for the fuel price groups: GB SAP of gas (ONS, OGL v3.0) and Henry Hub (EIA, research-only).

Daily partitions; the ONS workbook lags about ten days, so a day that is not published yet is
retried. See :mod:`planetary_datasets.providers.fuel_prices`. Manual tag: no default schedule.
"""

# No `from __future__ import annotations`: Dagster inspects the asset's `context` annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.fuel_prices import (
    EIA_FIRST_DAY,
    FIRST_DAY,
    FuelPricesProvider,
    HenryHubProvider,
)

fuel_prices_assets = [
    make_provider_asset(
        FuelPricesProvider,
        freq="1D",
        memory_gb=1,
        partitions_def=dg.DailyPartitionsDefinition(start_date=FIRST_DAY),
        description="GB System Average Price of gas (ONS, OGL v3.0), one gas day per partition",
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    ),
    make_provider_asset(
        HenryHubProvider,
        freq="1D",
        memory_gb=1,
        partitions_def=dg.DailyPartitionsDefinition(start_date=EIA_FIRST_DAY),
        description="Henry Hub daily spot price (EIA), research-only opt-in",
        tags={SCHEDULE_TAG: "manual", "planetary/license_class": "research-only"},
        kinds={"icechunk", "s3"},
    ),
]

__all__ = ["fuel_prices_assets"]
