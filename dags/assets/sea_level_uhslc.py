"""Dagster assets for UHSLC tide-gauge sea level.

Two assets write the four groups of ``bkr/obs/uhslc.icechunk``: the research-quality
archive a calendar year at a time (a one-shot copy, backfilled by hand) and the
fast-delivery tail a calendar month at a time, once the month has settled. See
:mod:`planetary_datasets.providers.observations.uhslc`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.observations import uhslc

YEARLY_RQDS = dg.TimeWindowPartitionsDefinition(
    start=f"{uhslc.FIRST_YEAR}",
    cron_schedule="0 0 1 1 *",
    fmt="%Y",
    end_offset=-1,
)
# FD data for a month is taken SETTLE_MONTHS whole months after it ends.
MONTHLY_FAST = dg.MonthlyPartitionsDefinition(
    start_date=uhslc.FIRST_FAST_MONTH, end_offset=-uhslc.SETTLE_MONTHS
)
# Both assets write one store, so they share one writer.
TAGS = {"dagster/concurrency_key": "uhslc"}


def _run(provider, context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Run one partition of a UHSLC provider and report what happened."""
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


def _metadata(source: str) -> dict:
    return {
        "source": dg.MetadataValue.text(source),
        "network": dg.MetadataValue.text("uhslc"),
        "format": dg.MetadataValue.text("icechunk"),
    }


@dg.asset(
    name="uhslc_research_quality",
    description=(
        "UHSLC/JASL research-quality hourly and daily tide-gauge sea level (~700 "
        "station-version records, 1846 onwards), a calendar year per partition, into the "
        "hourly_rqds and daily_rqds groups of bkr/obs/uhslc.icechunk. The RQDS files "
        "(~260 MB) are downloaded once into the data directory. Load with "
        "planetary_datasets.providers.observations.uhslc.open_uhslc."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=YEARLY_RQDS,
    op_tags=TAGS,
    metadata=_metadata(uhslc.RQDS_URL),
    # An annual release, copied once: backfilled by hand, never on a timer.
    tags={SCHEDULE_TAG: "manual"},
)
def uhslc_research_quality(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one year of the RQDS."""
    return _run(uhslc.UHSLCResearchQualityProvider(), context)


@dg.asset(
    name="uhslc_fast_delivery",
    description=(
        "UHSLC fast-delivery hourly and daily tide-gauge sea level after each record's "
        "research-quality end, a calendar month per partition from the UHSLC ERDDAP, "
        "taken two whole months after the month ends, into the hourly_fast and daily_fast groups "
        "of bkr/obs/uhslc.icechunk."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=MONTHLY_FAST,
    op_tags=TAGS,
    metadata=_metadata(uhslc.ERDDAP_URL),
    automation_condition=dg.AutomationCondition.on_cron(MONTHLY_FAST.get_cron_schedule()),
)
def uhslc_fast_delivery(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one settled month of fast-delivery data."""
    return _run(uhslc.UHSLCFastDeliveryProvider(), context)
