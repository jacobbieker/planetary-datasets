"""Dagster asset for IBTrACS v04r01 tropical cyclone best tracks.

One partition per calendar year of track-point time (1842 on). Closed years only: the
newest IBTrACS years are provisional and a year already in the store is never rewritten.
Manual only; the archive is revised in place, so re-materialise a year only into a new
store. See :mod:`planetary_datasets.providers.observations.ibtracs`.
"""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.ibtracs import FIRST_YEAR, IBTrACSProvider

IBTRACS_PARTITIONS = dg.TimeWindowPartitionsDefinition(
    start=f"{FIRST_YEAR}-01-01",
    cron_schedule="0 0 1 1 *",
    fmt="%Y-%m-%d",
    end_offset=0,
)

ibtracs_all = make_provider_asset(
    IBTrACSProvider,
    name="ibtracs_all",
    freq="YS",
    memory_gb=4,
    partitions_def=IBTRACS_PARTITIONS,
    description="IBTrACS v04r01 all tropical cyclone track points, one calendar year per partition",
    tags={"dagster/concurrency_key": "ncei", SCHEDULE_TAG: "manual"},
    kinds={"icechunk", "s3"},
)

__all__ = ["ibtracs_all"]
