"""Dagster asset for UKPVGeo (``bkr/obs/energy/uk_pv_geo.icechunk``), ODbL research opt-in.

Tagged ``manual``: no schedule. One frozen release (2020-09); materialise the 2020-09 partition
once. ODbL share-alike: keep out of default readers.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.assets.uk_pv_geo import UKPVGeoProvider

uk_pv_geo_asset = make_provider_asset(
    UKPVGeoProvider,
    freq="MS",
    memory_gb=4,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date="2020-09-01", end_offset=0),
    tags={SCHEDULE_TAG: "manual"},
    description="UKPVGeo UK solar PV geometries (ODbL, share-alike, opt-in)",
    kinds={"icechunk", "s3"},
)

__all__ = ["uk_pv_geo_asset"]
