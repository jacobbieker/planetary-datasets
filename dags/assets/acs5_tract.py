"""Dagster asset for ACS 5-year tract tables (``bkr/obs/demographics/acs5_tract.icechunk``).

Yearly partitions (the vintage); a vintage not yet published writes nothing. No schedule.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.demographics.acs5_tract import FIRST_VINTAGE, ACS5TractProvider

acs5_tract_asset = make_provider_asset(
    ACS5TractProvider,
    freq="YS",
    memory_gb=8,
    partitions_def=dg.TimeWindowPartitionsDefinition(
        start=FIRST_VINTAGE, cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d"
    ),
    tags={SCHEDULE_TAG: "manual"},
    description="US ACS 5-year tract tables via the keyless summary file (public domain)",
    kinds={"icechunk", "s3"},
)

__all__ = ["acs5_tract_asset"]
