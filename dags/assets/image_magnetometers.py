"""Dagster asset for the IMAGE magnetometer network (CC BY stations), one month per partition."""

# No `from __future__ import annotations`: Dagster inspects the `context` annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.image_magnetometers import (
    FIRST_MONTH,
    ImageMagnetometerProvider,
)

image_magnetometers = make_provider_asset(
    ImageMagnetometerProvider,
    freq="MS",
    memory_gb=2,
    max_runtime_hours=2,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
    tags={SCHEDULE_TAG: "manual"},
    kinds={"icechunk", "s3"},
)

__all__ = ["image_magnetometers"]
