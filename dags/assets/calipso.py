"""Dagster assets for the CALIPSO CALIOP L2 Vertical Feature Mask and 5 km cloud layers.

One daily partition copies that day's half-orbit files into ``bkr/polar/calipso_l2_vfm.icechunk``
or ``bkr/polar/calipso_l2_05kmclay.icechunk``. Needs ``pyhdf`` (extra ``calipso``) and an
Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``); the archive is
closed (ends 2023-06-30), so it is kept off the schedules.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.polar.calipso import CalipsoClayProvider, CalipsoL2Provider

calipso_assets = [
    make_provider_asset(
        provider,
        freq="1D",
        memory_gb=8,
        partitions_def=dg.DailyPartitionsDefinition(
            start_date=provider.start, end_date="2023-07-01"
        ),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
    for provider in (CalipsoL2Provider, CalipsoClayProvider)
]

__all__ = ["calipso_assets"]
