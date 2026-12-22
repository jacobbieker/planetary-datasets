"""Dagster assets for CERES SYN1deg-Day and Terra SSF (Edition 4).

One daily partition copies that day's HDF4 file(s) into ``bkr/polar/ceres_syn1deg_day.icechunk``
or ``bkr/polar/ceres_ssf_terra_fm1.icechunk``. Needs ``pyhdf`` (extra ``calipso``) and an
Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``). Kept off the
schedules: backfill by hand.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.polar.ceres import CeresSsfProvider, CeresSyn1degDayProvider

ceres_assets = [
    make_provider_asset(
        provider,
        freq="1D",
        memory_gb=memory_gb,
        partitions_def=dg.DailyPartitionsDefinition(start_date=provider.start),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
    for provider, memory_gb in ((CeresSyn1degDayProvider, 4), (CeresSsfProvider, 8))
]

__all__ = ["ceres_assets"]
