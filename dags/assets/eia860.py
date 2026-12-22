"""Dagster asset for the EIA-860/860M generator snapshots (``bkr/obs/energy/eia860.icechunk``).

Monthly partitions; a month with no change since the previous one writes nothing. No
schedule: run after each EIA-860M release reaches PUDL.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.energy.eia860 import FIRST_MONTH, EIA860Provider

eia860_asset = make_provider_asset(
    EIA860Provider,
    freq="MS",
    memory_gb=4,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
    tags={SCHEDULE_TAG: "manual"},
    description="EIA-860/860M US generator register snapshots via PUDL (CC BY 4.0)",
    kinds={"icechunk", "s3"},
)

__all__ = ["eia860_asset"]
