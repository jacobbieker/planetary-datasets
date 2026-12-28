"""Dagster asset for Elexon Insights (BMRS) GB demand outturn, generation by fuel, wind curtailment.

One monthly partition from 2016-01. A month is retried on later ticks until FUELHH covers 99% of
the month. Calls are spaced to stay polite to the public API; no credential is needed.
"""

# No `from __future__ import annotations`: Dagster inspects the asset's `context` annotation.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.grid.elexon import FIRST_MONTH, ElexonProvider

grid_elexon_assets = [
    make_provider_asset(
        ElexonProvider,
        name=ElexonProvider.name,
        freq="MS",
        memory_gb=2,
        partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
        description="Elexon BMRS GB demand outturn, generation by fuel and interconnector, wind curtailment",
        kinds={"icechunk", "s3"},
    )
]

__all__ = ["grid_elexon_assets"]
