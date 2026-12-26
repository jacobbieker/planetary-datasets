"""Dagster asset for NHC ATCF fixes (f-decks), one calendar year per partition.

Manual only; closed years from 1989. See
:mod:`planetary_datasets.providers.observations.atcf_fixes`.
"""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.atcf_fixes import FIRST_YEAR, ATCFFixProvider

ATCF_FIX_PARTITIONS = dg.TimeWindowPartitionsDefinition(
    start=f"{FIRST_YEAR}-01-01",
    cron_schedule="0 0 1 1 *",
    fmt="%Y-%m-%d",
    end_offset=0,
)

atcf_fixes = make_provider_asset(
    ATCFFixProvider,
    name="atcf_fixes",
    freq="YS",
    memory_gb=2,
    partitions_def=ATCF_FIX_PARTITIONS,
    description="NHC ATCF satellite, aircraft and radar fixes (f-decks), one year per partition",
    tags={"dagster/concurrency_key": "nhc", SCHEDULE_TAG: "manual"},
    kinds={"icechunk", "s3"},
)

__all__ = ["atcf_fixes"]
