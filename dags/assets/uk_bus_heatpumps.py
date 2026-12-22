"""Dagster asset for the Boiler Upgrade Scheme statistics.

Store: ``bkr/obs/energy/uk_bus_heatpumps.icechunk``. Monthly partitions from May 2022. DESNZ
publishes one month in arrears, near the end of the month; run the newest month after each
release. The asset has no schedule.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.energy.uk_bus_heatpumps import FIRST_MONTH, UKBusHeatPumpsProvider

uk_bus_heatpumps_asset = make_provider_asset(
    UKBusHeatPumpsProvider,
    freq="MS",
    memory_gb=2,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
    tags={SCHEDULE_TAG: "manual"},
    description="Boiler Upgrade Scheme heat-pump uptake, England and Wales (DESNZ, OGL v3)",
    kinds={"icechunk", "s3"},
)

__all__ = ["uk_bus_heatpumps_asset"]
