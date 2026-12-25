"""Dagster asset for NCEI's high-resolution radiosonde archive (ECMWF BUFR).

One day per partition from 2014-10-02. The archive is published a month at a time, so
the asset is manual: backfill closed months with the provider's ``run_partition``.
See :mod:`planetary_datasets.providers.observations.ncei_hires_radiosonde`.
"""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.ncei_hires_radiosonde import (
    NCEIHiresRadiosondeProvider,
)

ncei_hires_radiosonde = make_provider_asset(
    NCEIHiresRadiosondeProvider,
    name="ncei_hires_radiosonde",
    freq="1D",
    memory_gb=4,
    max_runtime_hours=6,
    partitions_def=dg.DailyPartitionsDefinition(start_date="2014-10-02"),
    tags={SCHEDULE_TAG: "manual", "dagster/concurrency_key": "ncei"},
    description="High-resolution radiosonde levels from NCEI's ECMWF BUFR archive, one day per partition",
    kinds={"icechunk", "s3"},
)

__all__ = ["ncei_hires_radiosonde"]
