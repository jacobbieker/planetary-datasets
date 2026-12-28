"""Dagster assets for NHC ATCF a-decks (forecast aids) and b-decks (best tracks).

Manual only; one month per partition, offered once the month is over. See
:mod:`planetary_datasets.providers.observations.atcf_decks`.
"""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.atcf_decks import (
    FIRST_YEAR,
    ATCFADeckProvider,
    ATCFBDeckProvider,
)


def _partitions(deck: str) -> dg.TimeWindowPartitionsDefinition:
    return dg.TimeWindowPartitionsDefinition(
        start=f"{FIRST_YEAR[deck]}-01-01",
        cron_schedule="0 0 1 * *",
        fmt="%Y-%m-%d",
        end_offset=0,
    )


atcf_adecks = make_provider_asset(
    ATCFADeckProvider,
    name="atcf_adecks",
    freq="MS",
    memory_gb=4,
    partitions_def=_partitions("a"),
    description="NHC ATCF a-decks (forecast aids), one month of initial times per partition",
    tags={"dagster/concurrency_key": "nhc", SCHEDULE_TAG: "manual"},
    kinds={"icechunk", "s3"},
)

atcf_bdecks = make_provider_asset(
    ATCFBDeckProvider,
    name="atcf_bdecks",
    freq="MS",
    memory_gb=2,
    partitions_def=_partitions("b"),
    description="NHC ATCF b-decks (best tracks), one month per partition",
    tags={"dagster/concurrency_key": "nhc", SCHEDULE_TAG: "manual"},
    kinds={"icechunk", "s3"},
)

__all__ = ["atcf_adecks", "atcf_bdecks"]
