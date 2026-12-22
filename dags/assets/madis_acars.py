"""Dagster asset for the MADIS public ACARS EDR archive.

``madis_acars_edr`` — aircraft eddy dissipation rate reports from the NOAA MADIS public
archive, one UTC day per partition from 2001-07-01. The archive is closed, so the asset
is tagged manual and backfilled by hand. Tail numbers are hashed at ingest under
``AIRCRAFT_ID_SALT``, which must be set (to the same value) on every host writing the
store. See :mod:`planetary_datasets.providers.observations.madis_acars`.
"""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.madis_acars import (
    MADIS_ACARS_START,
    MadisAcarsEdrProvider,
)

MADIS_PARTITIONS = dg.DailyPartitionsDefinition(start_date=f"{MADIS_ACARS_START:%Y-%m-%d}")

madis_acars_edr = make_provider_asset(
    MadisAcarsEdrProvider,
    name="madis_acars_edr",
    freq="1D",
    memory_gb=2,
    partitions_def=MADIS_PARTITIONS,
    description="ACARS aircraft EDR reports from the MADIS public archive, hashed tail numbers",
    tags={SCHEDULE_TAG: "manual", "dagster/concurrency_key": "madis"},
    kinds={"icechunk", "s3"},
)

__all__ = ["madis_acars_edr"]
