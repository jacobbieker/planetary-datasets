"""Dagster assets for SWOT KaRIn low-rate sea surface height (Basic and WindWave).

One daily partition per product copies that day's passes. Needs an Earthdata login
(``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``); kept off the schedules.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.polar.swot_lr import SwotLrProvider, SwotLrWindWaveProvider

swot_lr_assets = [
    make_provider_asset(
        cls,
        freq="1D",
        memory_gb=12,
        partitions_def=dg.DailyPartitionsDefinition(start_date=cls.start),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
    for cls in (SwotLrProvider, SwotLrWindWaveProvider)
]

__all__ = ["swot_lr_assets"]
