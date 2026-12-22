"""Dagster asset for CloudSat 2B-GEOPROF profiles.

One daily partition copies that day's orbit files into ``bkr/polar/cloudsat_2b_geoprof.icechunk``.
Needs an Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``); the
archive is closed (ends 2023-12-20), so it is kept off the schedules.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.polar.cloudsat import CloudSatGeoprofProvider

cloudsat_assets = [
    make_provider_asset(
        CloudSatGeoprofProvider,
        freq="1D",
        memory_gb=8,
        partitions_def=dg.DailyPartitionsDefinition(
            start_date=CloudSatGeoprofProvider.start, end_date="2023-12-21"
        ),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
]

__all__ = ["cloudsat_assets"]
