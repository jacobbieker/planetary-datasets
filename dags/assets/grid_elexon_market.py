"""Dagster assets for the Elexon market stores: prices/MID/BOD, forecast vintages, REMIT.

One monthly partition each from 2016-01; a month is retried until the source stops being partial.
No credential is needed. Manual tag: the backfill is run by hand and the schedule left to the operator.
"""

# No `from __future__ import annotations`: Dagster inspects the asset's `context` annotation.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.grid.elexon import FIRST_MONTH
from planetary_datasets.providers.grid.elexon_market import (
    ElexonForecastsProvider,
    ElexonPricesProvider,
    ElexonRemitProvider,
)

grid_elexon_market_assets = [
    make_provider_asset(
        provider,
        name=provider.name,
        freq="MS",
        memory_gb=2,
        partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
        description=description,
        kinds={"icechunk", "s3"},
    )
    for provider, description in (
        (
            ElexonPricesProvider,
            "Elexon BMRS GB imbalance prices, NIV, NETBSAD, MID, BOD/BOALF summaries",
        ),
        (ElexonForecastsProvider, "Elexon BMRS forecast vintages keyed by publish time"),
        (ElexonRemitProvider, "Elexon BMRS REMIT messages keyed by publish time"),
    )
]

__all__ = ["grid_elexon_market_assets"]
