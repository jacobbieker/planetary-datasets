"""Dagster asset for NOAA ISD METAR cloud layers, ceiling and visibility.

One UTC month per partition, written to a new ``bkr/obs/isd_cloud.icechunk`` store. The
asset is kept off the schedules (backfilled by hand): a month of the CONUS/Europe roster
downloads each station-year file once and caches it. Work lives in
:class:`~planetary_datasets.providers.observations.isd_cloud.ISDCloudProvider`.
"""

# No `from __future__ import annotations` here: see dags/assets/goes_gvar.py.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.isd_cloud import ISDCloudProvider

isd_cloud = make_provider_asset(
    ISDCloudProvider,
    name="isd-cloud",
    freq="MS",
    memory_gb=8,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date="2010-01-01", end_offset=-1),
    tags={SCHEDULE_TAG: "manual"},
    description="NOAA ISD hourly METAR cloud layers, ceiling and visibility (CONUS + Europe)",
    kinds={"icechunk", "s3"},
)

__all__ = ["isd_cloud"]
