"""Dagster asset for E-PRTR / IED facility releases (``bkr/obs/emissions/eprtr_ied_releases.icechunk``).

Tagged manual: the EEA publishes a new version once or twice a year. Add the version to
``RELEASES`` in the provider and run its month. Needs ``duckdb`` in the code location.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.assets.eprtr_ied import EPRTRIEDProvider

eprtr_ied_asset = make_provider_asset(
    EPRTRIEDProvider,
    freq="MS",
    memory_gb=4,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date="2026-02-01", end_offset=1),
    tags={SCHEDULE_TAG: "manual"},
    description="EEA E-PRTR / IED facility pollutant releases 2007-2024 (CC BY)",
    kinds={"icechunk", "s3"},
)

__all__ = ["eprtr_ied_asset"]
