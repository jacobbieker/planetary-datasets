"""Dagster asset for ASO 50 m lidar snow depth and snow water equivalent (NSIDC, 2013-2019).

A yearly partition copies that year's flights into ``bkr/obs/aso_snow_50m.icechunk`` (about
0.5 GB downloaded a year at most). The product is closed (last flight 2019): backfill once by
hand. Needs an Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``).
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.aso_snow import AsoSnowProvider

aso_snow_assets = [
    make_provider_asset(
        AsoSnowProvider,
        freq="1YS",
        memory_gb=6,
        partitions_def=dg.TimeWindowPartitionsDefinition(
            start=AsoSnowProvider.start,
            end="2020-01-01",
            cron_schedule="0 0 1 1 *",
            fmt="%Y-%m-%d",
        ),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
]

__all__ = ["aso_snow_assets"]
