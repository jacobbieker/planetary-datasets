"""Dagster assets for NCEP Stage IV precipitation (CONUS): 1 h, 6 h and 24 h stores.

NOMADS keeps only about the last ten days, so the daily partitions run from the day the
assets were added and are held back two days: RFCs re-issue recent hours as late gauge
reports and manual QC arrive, and a partition should read the settled files. No credential.
See :mod:`planetary_datasets.providers.stage4`.
"""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.stage4 import (
    Stage4DailyProvider,
    Stage4HourlyProvider,
    Stage4SixHourlyProvider,
)

# end_offset=-2: partition D becomes available two days after D ends.
stage4_partitions = dg.DailyPartitionsDefinition(start_date="2026-12-23", end_offset=-2)

stage4_assets = [
    make_provider_asset(
        provider,
        name=name,
        freq=freq,
        memory_gb=2,
        partitions_def=stage4_partitions,
        description=f"NCEP Stage IV CONUS {label} precipitation accumulation (NOMADS)",
        kinds={"icechunk", "https"},
    )
    for provider, name, freq, label in (
        (Stage4HourlyProvider, "stage4-conus-1h", "1h", "1 h"),
        (Stage4SixHourlyProvider, "stage4-conus-6h", "6h", "6 h"),
        # 24 h files are issued at 12 UTC only; the 00 UTC step is "nothing to do".
        (Stage4DailyProvider, "stage4-conus-24h", "12h", "24 h"),
    )
]

__all__ = ["stage4_assets"]
