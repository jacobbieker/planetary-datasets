"""Dagster asset for GHCN-Daily station observations (NOAA NODD, worldwide).

One partition is one calendar month; the month is held back one month so the
quality-assurance flags NCEI adds after the fact have settled. No credential. See
:mod:`planetary_datasets.providers.observations.ghcn_daily`.
"""

# No `from __future__ import annotations` here: Dagster inspects the raw annotation on
# the asset function's `context` parameter, and a stringified one is rejected.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.observations.ghcn_daily import GHCNDailyProvider

ghcn_daily_partitions = dg.MonthlyPartitionsDefinition(start_date="1763-01-01", end_offset=-1)

ghcn_daily = make_provider_asset(
    GHCNDailyProvider,
    name="ghcn-daily",
    freq="MS",
    memory_gb=8,
    partitions_def=ghcn_daily_partitions,
    description="GHCN-Daily station observations (all stations, 10 elements), CC0 NODD",
    kinds={"icechunk", "s3"},
)

__all__ = ["ghcn_daily"]
