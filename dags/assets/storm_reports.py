"""Dagster assets for US severe-weather reports.

* ``spc_reports`` -- SPC tornado, hail and wind reports, one calendar year per partition from
  1950, closed years only and run by hand (the files are revised after the season).
* ``nws_lsr_iem`` -- NWS Local Storm Reports from the Iowa Environmental Mesonet, one month per
  partition from January 2004, closed months only.

No credentials. See :mod:`planetary_datasets.providers.observations.storm_reports`.
"""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.storm_reports import (
    LSR_START,
    SPC_START,
    IEMLocalStormReportProvider,
    SPCReportsProvider,
)

spc_reports = make_provider_asset(
    SPCReportsProvider,
    name="spc_reports",
    freq="YS",
    memory_gb=2,
    partitions_def=dg.TimeWindowPartitionsDefinition(
        start=f"{SPC_START:%Y-%m-%d}", cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d"
    ),
    description="SPC tornado, hail and wind reports, one calendar year per partition",
    tags={"dagster/concurrency_key": "spc", SCHEDULE_TAG: "manual"},
    kinds={"icechunk", "s3"},
)

nws_lsr_iem = make_provider_asset(
    IEMLocalStormReportProvider,
    name="nws_lsr_iem",
    freq="MS",
    memory_gb=2,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date=f"{LSR_START:%Y-%m-%d}"),
    description="NWS Local Storm Reports from the IEM archive, one month per partition",
    tags={"dagster/concurrency_key": "iem"},
    kinds={"icechunk", "s3"},
)

__all__ = ["nws_lsr_iem", "spc_reports"]
