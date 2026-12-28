"""Dagster asset for the GNSS radio-occultation level 2A archive on AWS Open Data.

One daily partition over the span the archive holds (it has not been updated since mid 2025,
so the asset is kept off the schedules and backfilled by hand); all the work is in
:class:`~planetary_datasets.providers.observations.gnss_ro.GnssRoProvider`.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.gnss_ro import START, GnssRoProvider

gnss_ro_asset = make_provider_asset(
    GnssRoProvider,
    name="gnss-ro",
    freq="1D",
    memory_gb=8,
    partitions_def=dg.DailyPartitionsDefinition(
        start_date=f"{START:%Y-%m-%d}", end_date="2025-08-01"
    ),
    tags={SCHEDULE_TAG: "manual"},
    description="COSMIC-2 and Metop GNSS radio-occultation profiles (level 2A) as a level table",
    kinds={"icechunk", "s3"},
)

__all__ = ["gnss_ro_asset"]
