"""Dagster asset for Aqua AIRS Level 2 standard retrievals (AIRS2RET v7.0).

A daily partition copies that UTC day's footprints into ``bkr/polar/airs_l2_ret.icechunk``
(about 0.8 GB downloaded and 120 MB stored per day). Needs an Earthdata login
(``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``). Kept off the schedules:
backfill by hand.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.polar.airs import AirsL2Provider

airs_assets = [
    make_provider_asset(
        AirsL2Provider,
        freq="1D",
        memory_gb=4,
        partitions_def=dg.DailyPartitionsDefinition(start_date=AirsL2Provider.start),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
]

__all__ = ["airs_assets"]
