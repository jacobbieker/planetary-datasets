"""Dagster assets for the Santander measured overhead-line sets (Zenodo, CC BY 4.0).

Each record is a static, closed deposit: one group of ``bkr/obs/grid/dlr_santander.icechunk``,
written once in a single partition and kept off the schedules (run by hand). A group that
already holds data is skipped.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.grid_dlr_santander import PROVIDERS

_PARTITIONS = dg.TimeWindowPartitionsDefinition(
    cron_schedule="0 0 1 1 *", start="2000-01-01", end="2001-01-01", fmt="%Y-%m-%d"
)

grid_dlr_santander_assets = [
    make_provider_asset(
        cls,
        freq="400D",
        memory_gb=4,
        partitions_def=_PARTITIONS,
        tags={SCHEDULE_TAG: "manual"},
        description=(cls.__doc__ or "").strip().split("\n")[0],
        kinds={"icechunk", "s3"},
    )
    for cls in PROVIDERS
]

__all__ = ["grid_dlr_santander_assets"]
