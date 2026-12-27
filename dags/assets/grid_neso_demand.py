"""Dagster asset for NESO Historic Demand Data (GB half-hourly demand, embedded wind/solar, flows).

One monthly partition from 2001-01. NESO publishes about 21 days in arrears, so a month is
retried on later ticks until its yearly file holds every half hour as an actual. Later
revisions are not re-ingested (the store is append-only). No credential is needed.
"""

# No `from __future__ import annotations`: Dagster inspects the asset's `context` annotation.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.grid.neso_demand import FIRST_MONTH, NesoDemandProvider

grid_neso_demand_assets = [
    make_provider_asset(
        NesoDemandProvider,
        name=NesoDemandProvider.name,
        freq="MS",
        memory_gb=2,
        partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
        description="NESO GB half-hourly demand, embedded wind/solar, interconnector flows",
        kinds={"icechunk", "s3"},
    )
]

__all__ = ["grid_neso_demand_assets"]
