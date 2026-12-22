"""Dagster asset for the CSU SSMIS gridded brightness-temperature CDR (NOAA NCEI)."""

from dags.factory import make_provider_asset
from planetary_datasets.providers.ssmis_csu import SSMISCSUProvider

assets = [
    make_provider_asset(
        SSMISCSUProvider,
        name="ssmis_csu",
        memory_gb=8,
        max_runtime_hours=2,
    )
]
