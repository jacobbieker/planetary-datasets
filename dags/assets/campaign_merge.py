"""Dagster assets for the NASA campaign 1-second merges: ORACLES, ACTIVATE and CAMP2Ex.

Each campaign is closed, so one partition per campaign holds the whole merge (a few hundred MB
to 2.5 GB downloaded). Needs an Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD``
or ``~/.netrc``). Kept off the schedules: materialise once by hand.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.campaign_merge import (
    ActivateHu25Provider,
    Camp2exP3bProvider,
    OraclesP3Provider,
)

campaign_merge_assets = [
    make_provider_asset(
        provider,
        freq="1D",
        memory_gb=8,
        partitions_def=dg.StaticPartitionsDefinition([provider.first_day]),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
    for provider in (OraclesP3Provider, ActivateHu25Provider, Camp2exP3bProvider)
]

__all__ = ["campaign_merge_assets"]
