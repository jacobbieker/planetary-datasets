"""Dagster assets for OMPS Limb Profiler aerosol extinction (Suomi NPP v2.5, NOAA-21 v1.5).

A daily partition copies that UTC day's profiles into ``bkr/obs/omps_lp_npp.icechunk`` or
``bkr/obs/omps_lp_n21.icechunk`` (a 40 to 110 MB file a day). Needs an Earthdata login
(``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``). Kept off the schedules:
backfill by hand.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.polar.omps_lp import OmpsLpN21Provider, OmpsLpNppProvider

omps_lp_assets = [
    make_provider_asset(
        provider,
        freq="1D",
        memory_gb=4,
        partitions_def=dg.DailyPartitionsDefinition(start_date=provider.start),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
    for provider in (OmpsLpNppProvider, OmpsLpN21Provider)
]

__all__ = ["omps_lp_assets"]
