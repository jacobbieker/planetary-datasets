"""Dagster assets for Aura MLS humidity: ML2RHI and ML2H2O profiles, ML3DZRHI zonal means.

A daily partition copies that day's GES DISC file into ``bkr/polar/aura_mls_l2_rhi.icechunk``
or ``bkr/polar/aura_mls_l2_h2o.icechunk``; a yearly partition copies the year's file into
``bkr/polar/aura_mls_l3_zm_rhi.icechunk``. Needs an Earthdata login (``EARTHDATA_USERNAME``/
``EARTHDATA_PASSWORD`` or ``~/.netrc``). Kept off the schedules: backfill by hand.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.polar.mls import (
    MlsL2H2oProvider,
    MlsL2RhiProvider,
    MlsL3ZmRhiProvider,
)

YEARLY = dg.TimeWindowPartitionsDefinition(
    start=MlsL3ZmRhiProvider.start, cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d"
)

mls_assets = [
    make_provider_asset(
        provider,
        freq="1D",
        memory_gb=2,
        partitions_def=dg.DailyPartitionsDefinition(start_date=provider.start),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
    for provider in (MlsL2RhiProvider, MlsL2H2oProvider)
] + [
    make_provider_asset(
        MlsL3ZmRhiProvider,
        freq="1YS",
        memory_gb=4,
        partitions_def=YEARLY,
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
]

__all__ = ["mls_assets"]
