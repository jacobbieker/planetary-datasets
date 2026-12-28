"""Dagster assets for SSEN and NGED smart-meter usage from the SDR UK SENSE platform.

One monthly partition per DNO; each month is its own group of ``bkr/obs/grid/sdr_<dno>.icechunk``.
Months the platform has not published are skipped by the provider. Manual only; the API key is
read from the file named by ``SDR_SENSE_API_KEY_FILE``.
"""

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.grid.sdr_smart_meter import DATASETS, SdrSmartMeterProvider

FIRST_MONTH = pd.Timestamp("2025-01-01")
LAST_MONTH = pd.Timestamp.now(tz="UTC").tz_localize(None).to_period("M").to_timestamp()
MONTHS = [f"{d:%Y-%m-%d}" for d in pd.date_range(FIRST_MONTH, LAST_MONTH, freq="MS")]

sdr_smart_meter_assets = [
    make_provider_asset(
        SdrSmartMeterProvider,
        name=f"sdr_smart_meter_{dno}",
        freq="1D",
        memory_gb=16,
        partitions_def=dg.StaticPartitionsDefinition(MONTHS),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
        provider_kwargs={"dno": dno},
    )
    for dno in DATASETS
]

__all__ = ["sdr_smart_meter_assets"]
