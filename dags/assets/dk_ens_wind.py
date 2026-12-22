"""Dagster asset for the Danish Energy Agency wind turbine register (``bkr/obs/energy/dk_ens_wind.icechunk``).

Tagged ``manual`` (no schedule): the page states no licence, so this is a research opt-in.
Monthly partitions from 2026-11 (the first stored release); a month that is not the current
release's ultimo is a no-op.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.assets.dk_ens_wind import DKENSWindProvider

dk_ens_wind_asset = make_provider_asset(
    DKENSWindProvider,
    freq="MS",
    memory_gb=2,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date="2026-11-01", end_offset=0),
    tags={SCHEDULE_TAG: "manual"},
    description="Danish Energy Agency wind turbine register snapshots (licence unstated, opt-in)",
    kinds={"icechunk", "s3"},
)

__all__ = ["dk_ens_wind_asset"]
