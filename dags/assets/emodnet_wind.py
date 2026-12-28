"""Dagster asset for EMODnet offshore wind farms (``bkr/obs/energy/emodnet_wind.icechunk``).

Annual partitions from 2026; the WFS is unversioned so only the current year can run. Scheduled
like the other asset registers; CC BY 4.0.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.assets.emodnet_wind import EMODnetWindProvider

emodnet_wind_asset = make_provider_asset(
    EMODnetWindProvider,
    freq="YS",
    memory_gb=2,
    partitions_def=dg.TimeWindowPartitionsDefinition(
        cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d", start="2026-01-01", end_offset=1
    ),
    description="EMODnet Human Activities offshore wind farms, yearly snapshots (CC BY 4.0)",
    kinds={"icechunk", "s3"},
)

__all__ = ["emodnet_wind_asset"]
