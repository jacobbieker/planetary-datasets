"""Dagster asset for the station-time window index over the ASOS archive and WIS2.

The index is built by hand, not on a schedule: one run catches the index up with whatever
the sources hold (see
:class:`~planetary_datasets.providers.observations.station_time_index.StationTimeIndexProvider`).
"""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.station_time_index import (
    StationTimeIndexProvider,
)

station_time_index = make_provider_asset(
    StationTimeIndexProvider,
    name="station-time-index",
    freq="1D",
    memory_gb=8,
    max_runtime_hours=12,
    tags={SCHEDULE_TAG: "manual"},
    description="Row-range window index over the dynamical.org ASOS archive and WIS2",
    kinds={"icechunk", "s3"},
)

__all__ = ["station_time_index"]
