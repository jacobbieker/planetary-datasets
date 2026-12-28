"""Dagster asset for CYGNSS Level 2 ocean surface winds (v3.2).

A daily partition copies that UTC day's samples into ``bkr/obs/cygnss_l2.icechunk`` (135 MB
downloaded, about 1.2 million samples a day). Needs an Earthdata login (``EARTHDATA_USERNAME``/
``EARTHDATA_PASSWORD`` or ``~/.netrc``). Kept off the schedules: backfill by hand.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.cygnss import CygnssL2Provider

cygnss_assets = [
    make_provider_asset(
        CygnssL2Provider,
        freq="1D",
        memory_gb=4,
        partitions_def=dg.DailyPartitionsDefinition(start_date=CygnssL2Provider.start),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
]

__all__ = ["cygnss_assets"]
