"""Dagster assets for the Eurostat snapshots (energy/economy and NUTS-3 demographics).

Monthly partitions; only the current month downloads. No schedule: run after Eurostat's
annual updates (degree days, GDP, population) or monthly for prices and production.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.energy.eurostat import (
    FIRST_MONTH,
    EurostatEnergyProvider,
    EurostatNutsProvider,
)

eurostat_energy_asset = make_provider_asset(
    EurostatEnergyProvider,
    freq="MS",
    memory_gb=8,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
    tags={SCHEDULE_TAG: "manual"},
    description="Eurostat degree days, electricity prices, industrial production snapshots",
    kinds={"icechunk", "s3"},
)
eurostat_nuts_asset = make_provider_asset(
    EurostatNutsProvider,
    freq="MS",
    memory_gb=8,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
    tags={SCHEDULE_TAG: "manual"},
    description="Eurostat NUTS-3 GDP and population by age snapshots",
    kinds={"icechunk", "s3"},
)

__all__ = ["eurostat_energy_asset", "eurostat_nuts_asset"]
