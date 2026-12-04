"""Dagster assets for the Copernicus Marine In Situ TAC global observations.

Both write ``bkr/obs/cmems_insitu.icechunk``: whole months from the mirror's ``monthly/``
directory up to :data:`DAILY_START`, and days from its 30-day ``latest/`` window after it.
The work lives in :mod:`planetary_datasets.providers.observations.cmems_insitu`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.observations.cmems_insitu import (
    DAILY_START,
    FIRST_MONTH,
    SETTLE_DAYS,
    CMEMSInsituDailyProvider,
    CMEMSInsituMonthlyProvider,
)

# A day's latest/ files are final about SETTLE_DAYS later; the window keeps 30 days.
DAILY = dg.DailyPartitionsDefinition(start_date=DAILY_START, end_offset=-(SETTLE_DAYS + 1))
# The months before the daily stream starts; a month also fills days the daily lane missed.
MONTHLY = dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH, end_date=DAILY_START)
# One writer: both providers append to the same groups of one store.
TAGS = {"dagster/concurrency_key": "cmems-insitu"}


def _run(provider, context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Run one partition and report what happened."""
    it = pd.Timestamp(context.partition_time_window.start).tz_localize(None)
    started = dt.datetime.now(tz=dt.timezone.utc)
    written = provider.run_partition(it)
    elapsed = dt.datetime.now(tz=dt.timezone.utc) - started
    return dg.Output(
        value=written,
        metadata={
            "timestamp": dg.MetadataValue.text(str(it)),
            "written": dg.MetadataValue.bool(written),
            "store": dg.MetadataValue.text(provider.store_path),
            "elapsed_minutes": dg.MetadataValue.float(elapsed / dt.timedelta(minutes=1)),
        },
    )


def _metadata() -> dict:
    return {
        "source": dg.MetadataValue.text("data-marineinsitu.ifremer.fr/glo_multiparameter_nrt"),
        "network": dg.MetadataValue.text("cmems-insitu"),
        "format": dg.MetadataValue.text("icechunk"),
        "license": dg.MetadataValue.text("Copernicus Marine Service licence (attribution)"),
    }


@dg.asset(
    name="cmems_insitu_daily",
    description=(
        "Copernicus Marine In Situ TAC global observations (moorings, drifters, ships, "
        "Argo, gliders, tide gauges, ferryboxes, ...), one UTC day of latest/ files per "
        "partition, into one ragged store with a group per data type. Load with "
        "planetary_datasets.providers.observations.cmems_insitu.open_cmems_insitu."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY,
    op_tags=TAGS,
    metadata=_metadata(),
    automation_condition=dg.AutomationCondition.on_cron(DAILY.get_cron_schedule()),
)
def cmems_insitu_daily(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """One day of latest/ files."""
    return _run(CMEMSInsituDailyProvider(), context)


@dg.asset(
    name="cmems_insitu_monthly",
    description=(
        "Copernicus Marine In Situ TAC global observations, one month of monthly/ files "
        "per partition, for the months before the daily stream; days already written from "
        "latest/ are skipped. Backfilled by hand."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=MONTHLY,
    tags={SCHEDULE_TAG: "manual"},
    op_tags=TAGS,
    metadata=_metadata(),
)
def cmems_insitu_monthly(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """One month of monthly/ files."""
    return _run(CMEMSInsituMonthlyProvider(), context)
