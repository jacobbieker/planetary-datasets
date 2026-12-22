"""Dagster asset for MODIS MCD43C3 daily albedo (v061).

One daily partition copies that day's LP DAAC file into ``bkr/polar/mcd43c3_albedo.icechunk``.
Needs ``pyhdf`` (extra ``calipso``) and an Earthdata login (``EARTHDATA_USERNAME``/
``EARTHDATA_PASSWORD`` or ``~/.netrc``). Kept off the schedules: backfill by hand.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.polar.mcd43 import Mcd43c3Provider

mcd43_assets = [
    make_provider_asset(
        Mcd43c3Provider,
        freq="1D",
        memory_gb=8,
        partitions_def=dg.DailyPartitionsDefinition(start_date=Mcd43c3Provider.start),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
]

__all__ = ["mcd43_assets"]
