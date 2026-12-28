"""Dagster assets for Northern Powergrid aggregated smart-meter data (feeder and substation).

One monthly partition per export; each month and level is its own group of
``bkr/obs/grid/npg_smart_meter.icechunk``. Months not published yet are skipped by the provider.
Manual only.
"""

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.grid.npg_smart_meter import FIRST_MONTH, NpgSmartMeterProvider

LAST_MONTH = pd.Timestamp.now(tz="UTC").tz_localize(None).to_period("M").to_timestamp()
MONTHS = [f"{d:%Y-%m-%d}" for d in pd.date_range(FIRST_MONTH, LAST_MONTH, freq="MS")]

npg_smart_meter_assets = [
    make_provider_asset(
        NpgSmartMeterProvider,
        name=f"npg_smart_meter_{level}",
        freq="1D",
        memory_gb=8,
        partitions_def=dg.StaticPartitionsDefinition(MONTHS),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
        provider_kwargs={"level": level},
    )
    for level in ("feeder", "substation")
]

__all__ = ["npg_smart_meter_assets"]
