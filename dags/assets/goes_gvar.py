"""Dagster assets for the GVAR-era GOES imager full disks ordered from NOAA CLASS.

One asset per satellite, GOES-8 to GOES-15, partitioned by day over the years the
satellite's imager data may be in CLASS. All the work is in
:class:`~planetary_datasets.providers.geo.goes_gvar.GoesGvarImagerProvider`. The archive is
closed, so the assets are kept off the schedules: they are backfilled by hand. Each
partition places a CLASS order and waits for it, which needs ``CLASS_USERNAME`` /
``CLASS_PASSWORD``.
"""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
import datetime as dt

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.geo.goes_gvar import SATELLITE_DATES, GoesGvarImagerProvider

goes_gvar_assets = [
    make_provider_asset(
        GoesGvarImagerProvider,
        name=f"goes{satellite:02d}-gvar-imager",
        freq="1D",
        memory_gb=8,
        # CLASS orders can sit in its queue for hours before they are filled.
        max_runtime_hours=12,
        partitions_def=dg.DailyPartitionsDefinition(
            start_date=f"{start:%Y-%m-%d}", end_date=f"{end + dt.timedelta(days=1):%Y-%m-%d}"
        ),
        provider_kwargs={"satellite": satellite},
        tags={SCHEDULE_TAG: "manual"},
        description=f"GOES-{satellite} GVAR imager full disks from NOAA CLASS",
        kinds={"icechunk", "s3"},
    )
    for satellite, (start, end) in SATELLITE_DATES.items()
]

__all__ = ["goes_gvar_assets"]
