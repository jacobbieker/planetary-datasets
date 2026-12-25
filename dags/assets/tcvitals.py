"""Dagster asset for NHC tropical cyclone vitals (TCVitals), one calendar year per partition.

Manual only; closed years from 2011. See
:mod:`planetary_datasets.providers.observations.tcvitals`.
"""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.tcvitals import FIRST_YEAR, TCVitalsProvider

TCVITALS_PARTITIONS = dg.TimeWindowPartitionsDefinition(
    start=f"{FIRST_YEAR}-01-01",
    cron_schedule="0 0 1 1 *",
    fmt="%Y-%m-%d",
    end_offset=0,
)

tcvitals = make_provider_asset(
    TCVitalsProvider,
    name="tcvitals",
    freq="YS",
    memory_gb=2,
    partitions_def=TCVITALS_PARTITIONS,
    description="NHC tropical cyclone vitals from the ATCF archive, one year per partition",
    tags={"dagster/concurrency_key": "nhc", SCHEDULE_TAG: "manual"},
    kinds={"icechunk", "s3"},
)

__all__ = ["tcvitals"]
