"""Dagster assets for the ESA Sea Ice CCI monthly thickness archive (closed, backfilled by hand)."""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.esa_cci_sea_ice_thickness import PROVIDERS, SPANS

esa_cci_sit_assets = [
    make_provider_asset(
        PROVIDERS[key],
        name=f"esa-cci-sit-{key[0]}-{key[1].lower()}",
        freq="MS",
        memory_gb=2,
        partitions_def=dg.MonthlyPartitionsDefinition(
            start_date=f"{first}-01", end_date=f"{last}-28"
        ),
        tags={SCHEDULE_TAG: "manual"},
        description=f"ESA CCI L3C v4.0 monthly sea-ice thickness, {key[0]}, {key[1]}",
        kinds={"icechunk", "s3"},
    )
    for key, (first, last) in SPANS.items()
]

__all__ = ["esa_cci_sit_assets"]
