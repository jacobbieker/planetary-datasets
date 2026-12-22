"""Dagster assets for the OSTIA L4 SST analyses (NRT daily; REP is a closed archive).

Needs an Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``).
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.ostia import OstiaProvider, OstiaRepProvider

ostia_nrt_asset = make_provider_asset(
    OstiaProvider,
    freq="1D",
    memory_gb=6,
    partitions_def=dg.DailyPartitionsDefinition(start_date=OstiaProvider.start),
    kinds={"icechunk", "s3"},
)
ostia_rep_asset = make_provider_asset(
    OstiaRepProvider,
    freq="1D",
    memory_gb=6,
    partitions_def=dg.DailyPartitionsDefinition(
        start_date=OstiaRepProvider.start, end_date="2024-01-01"
    ),
    tags={SCHEDULE_TAG: "manual"},
    kinds={"icechunk", "s3"},
)

__all__ = ["ostia_nrt_asset", "ostia_rep_asset"]
