"""Dagster assets for the SkyLines glider archive (closed archive, run manually).

Pilot and airframe ids are hashed under ``SKYLINES_ID_SALT``, which must be set. See
:mod:`planetary_datasets.providers.observations.skylines`.
"""

# No `from __future__ import annotations`: Dagster inspects the `context` annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.skylines import (
    START,
    SkylinesFlightProvider,
    SkylinesTrackProvider,
)

PARTITIONS = dg.MonthlyPartitionsDefinition(start_date=f"{START:%Y-%m-%d}")

skylines_flights = make_provider_asset(
    SkylinesFlightProvider,
    name="skylines_flights",
    freq="MS",
    memory_gb=2,
    partitions_def=PARTITIONS,
    description="SkyLines glider flights (hashed ids, no names), one month per partition",
    tags={SCHEDULE_TAG: "manual", "dagster/concurrency_key": "skylines"},
    kinds={"icechunk", "s3"},
)

skylines_tracks = make_provider_asset(
    SkylinesTrackProvider,
    name="skylines_tracks",
    freq="MS",
    memory_gb=4,
    partitions_def=PARTITIONS,
    description="SkyLines glider track fixes, one month per partition",
    tags={SCHEDULE_TAG: "manual", "dagster/concurrency_key": "skylines"},
    kinds={"icechunk", "s3"},
)

__all__ = ["skylines_flights", "skylines_tracks"]
