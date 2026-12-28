"""Dagster assets for aviation advisories: AWC G-AIRMETs/SIGMETs and the IEM text archive.

The three AWC stores are filled hourly from the Aviation Weather Center Data API (30 days
of history, so a missed day must be re-run within a month). The IEM raw-text archive is a
closed monthly backfill. See
:mod:`planetary_datasets.providers.observations.aviation_advisories`.
"""

# No `from __future__ import annotations`: Dagster inspects the asset context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.aviation_advisories import (
    IEM_FIRST_MONTH,
    AWCGAirmetProvider,
    AWCInternationalSigmetProvider,
    AWCUSSigmetAirmetProvider,
    IEMAviationTextProvider,
)

awc_advisory_assets = [
    make_provider_asset(
        provider,
        name=provider.name.replace("_", "-"),
        freq="1h",
        memory_gb=2,
        kinds={"icechunk", "s3"},
    )
    for provider in (AWCGAirmetProvider, AWCInternationalSigmetProvider, AWCUSSigmetAirmetProvider)
]

iem_aviation_text_asset = make_provider_asset(
    IEMAviationTextProvider,
    name="iem-aviation-text",
    freq="MS",
    memory_gb=4,
    max_runtime_hours=6,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date=f"{IEM_FIRST_MONTH:%Y-%m-%d}"),
    tags={SCHEDULE_TAG: "manual"},
    kinds={"icechunk", "s3"},
)

__all__ = ["awc_advisory_assets", "iem_aviation_text_asset"]
