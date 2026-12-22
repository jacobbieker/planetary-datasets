"""Dagster asset for the Epoch AI data centre snapshots (``bkr/obs/energy/epoch_ai_data_centers.icechunk``).

Daily partitions; only the current day downloads (the zip holds the latest release). No
schedule: run when Epoch publishes an update.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.energy.epoch_ai_data_centers import (
    FIRST_DAY,
    EpochDataCentersProvider,
)

epoch_ai_data_centers_asset = make_provider_asset(
    EpochDataCentersProvider,
    freq="D",
    memory_gb=2,
    partitions_def=dg.DailyPartitionsDefinition(start_date=FIRST_DAY),
    tags={SCHEDULE_TAG: "manual"},
    description="Epoch AI frontier AI data centre register, dated snapshots (CC BY 4.0)",
    kinds={"icechunk", "s3"},
)

__all__ = ["epoch_ai_data_centers_asset"]
