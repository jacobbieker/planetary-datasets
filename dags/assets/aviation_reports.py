"""Dagster assets for pilot reports (PIREPs) and air reports (AIREPs).

* ``pireps_iem`` — the Iowa Environmental Mesonet's US PIREP archive, one month per
  partition from November 2000. Closed months only.
* ``awc_aircraft_reports`` — worldwide PIREPs and AIREPs from the Aviation Weather Center
  Data API, one hour per partition. The API keeps 30 days, so the partitions start 30
  days before the asset was added and an hour not ingested within 30 days is lost.

Flight ids and registrations are hashed at ingest under ``AIRCRAFT_ID_SALT``, which has to
be set (to the same value) on every host that runs ``awc_aircraft_reports``. See
:mod:`planetary_datasets.providers.observations.pireps`.
"""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.observations.pireps import (
    IEM_START,
    AWCAircraftReportProvider,
    IEMPirepProvider,
)

# Monthly partitions exclude the month in progress, which IEM is still filling.
IEM_PARTITIONS = dg.MonthlyPartitionsDefinition(start_date=f"{IEM_START:%Y-%m-%d}")
# The first hour the AWC archive still held when the store was created.
AWC_PARTITIONS = dg.HourlyPartitionsDefinition(start_date="2026-11-23-00:00")

pireps_iem = make_provider_asset(
    IEMPirepProvider,
    name="pireps_iem",
    freq="MS",
    memory_gb=2,
    partitions_def=IEM_PARTITIONS,
    description="US PIREPs from the Iowa Environmental Mesonet archive, one month per partition",
    tags={"dagster/concurrency_key": "iem"},
    kinds={"icechunk", "s3"},
)

awc_aircraft_reports = make_provider_asset(
    AWCAircraftReportProvider,
    name="awc_aircraft_reports",
    freq="1h",
    memory_gb=1,
    partitions_def=AWC_PARTITIONS,
    description="Worldwide PIREPs and AIREPs from the AWC Data API, hashed aircraft ids",
    tags={"dagster/concurrency_key": "awc-data-api"},
    kinds={"icechunk", "s3"},
)

__all__ = ["awc_aircraft_reports", "pireps_iem"]
