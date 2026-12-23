"""Dagster asset for the USGS observatory one-minute geomagnetic field.

One calendar month per partition; the work is in
:class:`~planetary_datasets.providers.observations.usgs_geomag.USGSGeomagProvider`.
"""

# No `from __future__ import annotations`: Dagster inspects the `context` annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.usgs_geomag import (
    FIRST_MONTH,
    USGSGeomagProvider,
)

# Kept off the schedules until the licence wording is confirmed; backfilled by hand.
usgs_geomag_1min = make_provider_asset(
    USGSGeomagProvider,
    freq="MS",
    memory_gb=2,
    max_runtime_hours=6,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
    tags={SCHEDULE_TAG: "manual"},
    kinds={"icechunk", "s3"},
)

__all__ = ["usgs_geomag_1min"]
