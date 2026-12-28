"""Dagster assets for CAISO system load (monthly) and generation fuel mix (daily).

No credential is needed. The fuel-mix history starts 2019-01-01; load from 2015-01.
"""

# No `from __future__ import annotations`: Dagster inspects the asset's `context` annotation.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.grid.caiso import (
    FUEL_FIRST_DAY,
    LOAD_FIRST_MONTH,
    CaisoFuelMixProvider,
    CaisoLoadProvider,
)

grid_caiso_assets = [
    make_provider_asset(
        CaisoLoadProvider,
        freq="MS",
        memory_gb=2,
        partitions_def=dg.MonthlyPartitionsDefinition(start_date=LOAD_FIRST_MONTH),
        description="CAISO hourly actual load by TAC area (OASIS SLD_FCST ACTUAL)",
        kinds={"icechunk", "s3"},
    ),
    make_provider_asset(
        CaisoFuelMixProvider,
        freq="1D",
        memory_gb=2,
        partitions_def=dg.DailyPartitionsDefinition(start_date=FUEL_FIRST_DAY),
        description="CAISO 5-minute generation by fuel (Today's Outlook history)",
        kinds={"icechunk", "s3"},
    ),
]

__all__ = ["grid_caiso_assets"]
