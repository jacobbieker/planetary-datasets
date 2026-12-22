"""Dagster asset for the SMAP enhanced L3 soil moisture references.

One daily partition references that day's NSIDC granule in ``bkr/polar/smap_l3_sm_p_e.icechunk``.
Needs an Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``).
Kept off the schedules until a host has the login: backfill by hand.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.polar.smap import SmapL3Provider

smap_l3_assets = [
    make_provider_asset(
        SmapL3Provider,
        freq="1D",
        memory_gb=4,
        partitions_def=dg.DailyPartitionsDefinition(start_date=SmapL3Provider.start),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
]

__all__ = ["smap_l3_assets"]
