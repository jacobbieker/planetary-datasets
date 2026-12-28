"""Dagster assets for the MERRA-2 aerosol references (``bkr/geos/merra2_*.icechunk``).

A daily partition references that day's GES DISC file (the monthly means one file a month,
on the 1st, so the other days of a month are empty). Needs an Earthdata login
(``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``). Kept off the schedules until
a host has the login: backfill by hand, best from an AWS us-west-2 host where the files are
read at in-region speed.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.virtualized.merra2 import PROVIDERS

merra2_assets = [
    make_provider_asset(
        provider,
        freq="1D",
        memory_gb=4,
        partitions_def=dg.DailyPartitionsDefinition(start_date=provider.start),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
    for provider in PROVIDERS.values()
]

__all__ = ["merra2_assets"]
