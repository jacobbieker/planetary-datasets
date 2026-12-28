"""Dagster asset for the Ember electricity data snapshots (``bkr/obs/energy/ember.icechunk``).

Monthly partitions; only the current month downloads (the files hold the latest release).
No schedule: run once a month after Ember's monthly update.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.energy.ember import FIRST_MONTH, EmberProvider

ember_asset = make_provider_asset(
    EmberProvider,
    freq="MS",
    memory_gb=4,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
    tags={SCHEDULE_TAG: "manual"},
    description="Ember electricity generation/demand and European wholesale prices, monthly snapshots (CC BY 4.0)",
    kinds={"icechunk", "s3"},
)

__all__ = ["ember_asset"]
