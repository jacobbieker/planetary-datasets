"""Dagster assets for AEMO NEM dispatch, pre-dispatch and per-unit data (NEMWEB MMSDM archive).

Monthly partitions from 2015-01. A month is published by AEMO weeks after it ends; until then the
fetch finds nothing and the partition is retried on later ticks. No credential is needed.
"""

# No `from __future__ import annotations`: Dagster inspects the asset's `context` annotation.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.grid.aemo import FIRST_MONTH, PROVIDERS

_MEMORY_GB = {"grid-aemo-dispatch": 4, "grid-aemo-predispatch": 4, "grid-aemo-units": 16}

grid_aemo_assets = [
    make_provider_asset(
        cls,
        name=cls.name,
        freq="MS",
        memory_gb=_MEMORY_GB[cls.name],
        partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
        description=(cls.__doc__ or "").strip().split("\n")[0],
        kinds={"icechunk", "s3"},
    )
    for cls in PROVIDERS
]

__all__ = ["grid_aemo_assets"]
