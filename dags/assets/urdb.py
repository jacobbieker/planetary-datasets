"""Dagster asset for URDB tariff snapshots (``bkr/obs/energy/urdb.icechunk``).

Monthly partitions; only the current month can be fetched (the register has no history), so
materialise each month once, soon after it starts. No schedule.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.energy.urdb import FIRST_MONTH, URDBProvider

urdb_asset = make_provider_asset(
    URDBProvider,
    freq="MS",
    memory_gb=8,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
    tags={SCHEDULE_TAG: "manual"},
    description="OpenEI URDB US utility rate structures, monthly snapshots (CC BY 4.0)",
    kinds={"icechunk", "s3"},
)

__all__ = ["urdb_asset"]
