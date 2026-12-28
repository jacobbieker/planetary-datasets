"""Dagster assets for the VIIRS Dark Target aerosol references (``bkr/polar/viirs_aerdt_*``).

A daily partition references that day's LAADS granules (about 240 a platform). Needs an
Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``). Kept off the
schedules until a host has the login: backfill by hand, oldest day first (references append in
ascending time only). An out-of-order or differently shaped granule fails the run and is
recorded in the store's ``refused_granules`` attribute; rerun the days oldest first.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.virtualized.viirs_aerdt import PROVIDERS

viirs_aerdt_assets = [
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

__all__ = ["viirs_aerdt_assets"]
