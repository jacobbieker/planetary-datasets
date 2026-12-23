"""Dagster assets for AWI CS2SMOS v3.0 sea-ice thickness (daily windows, backfilled by hand)."""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.awi_cs2smos_sea_ice_thickness import PROVIDERS

awi_cs2smos_assets = [
    make_provider_asset(
        PROVIDERS[hem],
        name=f"awi-cs2smos-sit-{hem}",
        freq="D",
        memory_gb=2,
        partitions_def=dg.DailyPartitionsDefinition(start_date="2010-10-04"),
        tags={SCHEDULE_TAG: "manual"},
        description=f"AWI CS2SMOS v3.0 12.5 km sea-ice thickness, {hem.upper()}",
        kinds={"icechunk", "s3"},
    )
    for hem in PROVIDERS
]

__all__ = ["awi_cs2smos_assets"]
