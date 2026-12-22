"""Dagster asset for the USPVDB solar PV snapshots (``bkr/obs/energy/uspvdb.icechunk``).

Daily partitions keyed by release date; run the partition of a new USGS release (about
yearly). No schedule.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.energy.uspvdb import FIRST_RELEASE, USPVDBProvider

uspvdb_asset = make_provider_asset(
    USPVDBProvider,
    freq="D",
    memory_gb=2,
    partitions_def=dg.DailyPartitionsDefinition(start_date=FIRST_RELEASE),
    tags={SCHEDULE_TAG: "manual"},
    description="USGS US Large-Scale Solar PV Database, dated release snapshots (public domain)",
    kinds={"icechunk", "s3"},
)

__all__ = ["uspvdb_asset"]
