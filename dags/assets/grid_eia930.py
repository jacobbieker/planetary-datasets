"""Dagster asset for the EIA-930 hourly grid monitor (balancing-authority balance data).

One monthly partition from 2015-07. A month is ingested once Dagster considers it
complete; if EIA's half-yearly file does not yet reach the end of the month the run fails
and is retried on the next tick. Values EIA revises later are not re-ingested (the store is
append-only). No credential is needed.
"""

# No `from __future__ import annotations`: Dagster inspects the asset's `context` annotation.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.grid.eia930 import FIRST_MONTH, EIA930Provider

grid_eia930_assets = [
    make_provider_asset(
        EIA930Provider,
        name=EIA930Provider.name,
        freq="MS",
        memory_gb=4,
        partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
        description="EIA-930 hourly demand, forecast, generation, interchange, fuel mix by BA",
        kinds={"icechunk", "s3"},
    )
]

__all__ = ["grid_eia930_assets"]
