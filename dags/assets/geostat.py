"""Dagster asset for the Eurostat GEOSTAT 2021 1 km census grid.

The store is ``bkr/obs/demographics/geostat_2021_1km.icechunk``.

One partition (2021-01-01). Manual.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.demographics.geostat import Geostat2021Provider

geostat_2021_1km_asset = make_provider_asset(
    Geostat2021Provider,
    freq="1D",
    memory_gb=16,
    partitions_def=dg.DailyPartitionsDefinition(start_date="2021-01-01", end_date="2021-01-02"),
    tags={SCHEDULE_TAG: "manual"},
    description="Eurostat GEOSTAT 2021 census 1 km population grid V3",
    kinds={"icechunk", "s3"},
)

__all__ = ["geostat_2021_1km_asset"]
