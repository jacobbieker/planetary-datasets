"""Dagster assets for LEHD LODES8 tract totals (WAC, RAC, OD) under ``bkr/obs/demographics/``.

Yearly partitions; a year with no files yet writes nothing. No schedule: LEHD publishes
annually. Backfills are large (OD is ~1 GB of gzip a year): run them on a big host.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.demographics.lodes8 import (
    FIRST_YEAR,
    LodesODProvider,
    LodesRACProvider,
    LodesWACProvider,
)

_years = dg.TimeWindowPartitionsDefinition(
    start=FIRST_YEAR, cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d"
)

lodes8_wac_asset, lodes8_rac_asset, lodes8_od_asset = (
    make_provider_asset(
        cls,
        freq="YS",
        memory_gb=memory_gb,
        partitions_def=_years,
        tags={SCHEDULE_TAG: "manual"},
        description=f"LEHD LODES8 {cls.kind} tract totals, JT00 (public domain)",
        kinds={"icechunk", "s3"},
    )
    for cls, memory_gb in ((LodesWACProvider, 8), (LodesRACProvider, 8), (LodesODProvider, 24))
)

__all__ = ["lodes8_wac_asset", "lodes8_rac_asset", "lodes8_od_asset"]
