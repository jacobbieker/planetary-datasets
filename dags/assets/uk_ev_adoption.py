"""Dagster asset for UK EV charging and vehicle licensing statistics.

Store: ``bkr/obs/energy/uk_ev_adoption.icechunk``.

Quarterly partitions from 2009 Q4. The DfT releases arrive in February, May, August and
November (charging devices) and January, April, July and October (vehicles); the asset has
no schedule, run the newest quarter after a release.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.energy.uk_ev_adoption import FIRST_QUARTER, UKEVAdoptionProvider

uk_ev_adoption_asset = make_provider_asset(
    UKEVAdoptionProvider,
    freq="QS",
    memory_gb=6,
    partitions_def=dg.TimeWindowPartitionsDefinition(
        start=FIRST_QUARTER, cron_schedule="0 0 1 */3 *", fmt="%Y-%m-%d"
    ),
    tags={SCHEDULE_TAG: "manual"},
    description="UK EV charging devices and licensed ULEV/plug-in vehicles (DfT, OGL v3)",
    kinds={"icechunk", "s3"},
)

__all__ = ["uk_ev_adoption_asset"]
