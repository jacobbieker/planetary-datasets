"""Dagster assets for the NESO constraint boundary stores: day-ahead limits, thermal costs, congestion.

Monthly partitions; a month is retried until the source covers it. No credential is needed.
Manual tag: backfills are run by hand and the schedule left to the operator.
"""

# No `from __future__ import annotations`: Dagster inspects the asset's `context` annotation.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.grid.neso_constraints import (
    FIRST_CONGESTION_MONTH,
    FIRST_COSTS_MONTH,
    FIRST_LIMITS_MONTH,
    NesoConstraintCongestionProvider,
    NesoConstraintCostsProvider,
    NesoConstraintLimitsProvider,
)

grid_neso_constraints_assets = [
    make_provider_asset(
        provider,
        name=provider.name,
        freq="MS",
        memory_gb=2,
        partitions_def=dg.MonthlyPartitionsDefinition(start_date=first),
        description=description,
        kinds={"icechunk", "s3"},
    )
    for provider, first, description in (
        (
            NesoConstraintLimitsProvider,
            FIRST_LIMITS_MONTH,
            "NESO day-ahead constraint limits and flows by boundary",
        ),
        (
            NesoConstraintCostsProvider,
            FIRST_COSTS_MONTH,
            "NESO daily thermal constraint costs by boundary",
        ),
        (
            NesoConstraintCongestionProvider,
            FIRST_CONGESTION_MONTH,
            "NESO network congestion boundary limits",
        ),
    )
]

__all__ = ["grid_neso_constraints_assets"]
