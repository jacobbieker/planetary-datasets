"""Dagster asset for CPUC PSPS events (``bkr/obs/grid/cpuc_psps.icechunk``).

One partition per season. Opt-in research data (no dataset-specific licence is stated), so
no schedule: backfill by hand. The workbook list is hard-coded in the provider, so a new
season needs its URLs added there first.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.cpuc_psps import WORKBOOKS, CPUCPSPSProvider

cpuc_psps_asset = make_provider_asset(
    CPUCPSPSProvider,
    freq="YS",
    memory_gb=2,
    partitions_def=dg.TimeWindowPartitionsDefinition(
        cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d", start=f"{min(WORKBOOKS)}-01-01", end_offset=0
    ),
    tags={SCHEDULE_TAG: "manual"},
    description="CPUC PSPS de-energization events from utility post-season data reports (opt-in)",
    kinds={"icechunk", "s3"},
)

__all__ = ["cpuc_psps_asset"]
