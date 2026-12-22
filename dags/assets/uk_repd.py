"""Dagster asset for the UK Renewable Energy Planning Database (``bkr/obs/energy/uk_repd.icechunk``).

Monthly partitions from 2026-10; DESNZ publishes quarterly and only the current release is
online, so a month other than the current release's is a no-op. Scheduled run picks up each
new release. OGL v3.0.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.assets.uk_repd import UKREPDProvider

uk_repd_asset = make_provider_asset(
    UKREPDProvider,
    freq="MS",
    memory_gb=2,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date="2026-10-01", end_offset=0),
    description="UK Renewable Energy Planning Database snapshots (OGL v3.0)",
    kinds={"icechunk", "s3"},
)

__all__ = ["uk_repd_asset"]
