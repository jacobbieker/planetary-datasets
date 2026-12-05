"""Dagster assets for the Argo GDAC float profiles.

Two stores, each written by two assets: one profile day per partition (written once the
day has settled), and one partition per day of GDAC revisions, which appends the
delayed-mode files (and late real-time files) that replaced profiles already stored. The
work lives in :mod:`planetary_datasets.providers.observations.argo`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.argo import (
    BGC_FIRST_DAY,
    CORE_FIRST_DAY,
    SETTLE_DAYS,
    UPDATE_SETTLE_DAYS,
    ArgoBGCProvider,
    ArgoBGCUpdatesProvider,
    ArgoCoreProvider,
    ArgoCoreUpdatesProvider,
)

DAILY_CORE = dg.DailyPartitionsDefinition(start_date=CORE_FIRST_DAY, end_offset=-SETTLE_DAYS)
DAILY_BGC = dg.DailyPartitionsDefinition(start_date=BGC_FIRST_DAY, end_offset=-SETTLE_DAYS)
# Revisions are tracked from when the stores were started: a day backfilled later is read
# from the index as it is then, revisions included.
DAILY_UPDATES = dg.DailyPartitionsDefinition(
    start_date="2026-12-01", end_offset=-UPDATE_SETTLE_DAYS
)

# One pool per store: the daily and the revision asset append to the same arrays.
CORE_TAGS = {"dagster/concurrency_key": "argo"}
BGC_TAGS = {"dagster/concurrency_key": "argo-bgc"}


def _run(provider, context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Run one partition of an Argo provider and report what happened."""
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


def _metadata(route: str) -> dict:
    return {
        "source": dg.MetadataValue.text("argo-gdac"),
        "network": dg.MetadataValue.text(route),
        "format": dg.MetadataValue.text("icechunk"),
        "license": dg.MetadataValue.text("CC-BY 4.0, doi:10.17882/42182"),
    }


@dg.asset(
    name="argo",
    description=(
        "Argo core float profiles (pressure, temperature, salinity; real-time and "
        "delayed-mode, raw and adjusted with QC) from the Argo GDAC, one profile day per "
        "partition, as a ragged profile/level store. Load with "
        "planetary_datasets.providers.observations.argo.open_argo."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY_CORE,
    op_tags=CORE_TAGS,
    metadata=_metadata("argo-core"),
    automation_condition=dg.AutomationCondition.on_cron(DAILY_CORE.get_cron_schedule()),
)
def argo(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """One partition of :class:`ArgoCoreProvider`."""
    return _run(ArgoCoreProvider(), context)


@dg.asset(
    name="argo_updates",
    description=(
        "Argo core profile files revised (real-time to delayed mode) or arriving late on "
        "one day, appended to the core store as new versions; open_argo keeps the latest."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY_UPDATES,
    op_tags=CORE_TAGS,
    metadata=_metadata("argo-core"),
    automation_condition=dg.AutomationCondition.on_cron(DAILY_UPDATES.get_cron_schedule()),
)
def argo_updates(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """One partition of :class:`ArgoCoreUpdatesProvider`."""
    return _run(ArgoCoreUpdatesProvider(), context)


@dg.asset(
    name="argo_bgc",
    description=(
        "Argo synthetic (BGC) float profiles: oxygen, nitrate, pH, chlorophyll, "
        "backscatter, irradiance and more, merged with T/S on one pressure axis, raw and "
        "adjusted with QC and per-parameter data mode, one profile day per partition. Load "
        "with planetary_datasets.providers.observations.argo.open_argo(..., bgc=True)."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY_BGC,
    op_tags=BGC_TAGS,
    metadata=_metadata("argo-synthetic"),
    automation_condition=dg.AutomationCondition.on_cron(DAILY_BGC.get_cron_schedule()),
)
def argo_bgc(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """One partition of :class:`ArgoBGCProvider`."""
    return _run(ArgoBGCProvider(), context)


@dg.asset(
    name="argo_bgc_updates",
    description=(
        "Argo synthetic (BGC) profile files revised or arriving late on one day, appended "
        "to the BGC store as new versions; open_argo keeps the latest."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY_UPDATES,
    op_tags=BGC_TAGS,
    metadata=_metadata("argo-synthetic"),
    automation_condition=dg.AutomationCondition.on_cron(DAILY_UPDATES.get_cron_schedule()),
)
def argo_bgc_updates(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """One partition of :class:`ArgoBGCUpdatesProvider`."""
    return _run(ArgoBGCUpdatesProvider(), context)
