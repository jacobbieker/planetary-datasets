"""Dagster assets for SAGE III/ISS solar and lunar occultation species profiles (v6.0).

A monthly partition copies that month's events into ``bkr/obs/sage3_iss_solar.icechunk`` or
``bkr/obs/sage3_iss_lunar.icechunk`` (a 25 to 35 MB file a month). Needs an Earthdata login
(``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``). Kept off the schedules:
backfill by hand.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.polar.sage3_iss import (
    Sage3IssLunarProvider,
    Sage3IssSolarProvider,
)

sage3_iss_assets = [
    make_provider_asset(
        provider,
        freq="1MS",
        memory_gb=2,
        partitions_def=dg.MonthlyPartitionsDefinition(start_date=provider.start),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
    for provider in (Sage3IssSolarProvider, Sage3IssLunarProvider)
]

__all__ = ["sage3_iss_assets"]
