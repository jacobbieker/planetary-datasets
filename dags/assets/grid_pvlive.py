"""Dagster asset for Sheffield Solar PV_Live (GB PV outturn, national, DNO region, GSP).

OPT-IN RESEARCH DATASET: tagged ``manual`` so no schedule runs it. The provider describes
PV_Live as live research whose estimates may be inaccurate; run a year by hand (a year is
~350 regional requests) and keep the store out of default readers. One yearly partition from
2010 (the national series starts mid-2013; earlier years return nothing). No credential.
"""

# No `from __future__ import annotations`: Dagster inspects the asset's `context` annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.grid.pvlive import FIRST_YEAR, PVLiveProvider

grid_pvlive_assets = [
    make_provider_asset(
        PVLiveProvider,
        name=PVLiveProvider.name,
        freq="YS",
        memory_gb=4,
        partitions_def=dg.TimeWindowPartitionsDefinition(
            cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d", start=FIRST_YEAR
        ),
        description="Sheffield Solar PV_Live GB PV outturn by region (research opt-in)",
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
]

__all__ = ["grid_pvlive_assets"]
