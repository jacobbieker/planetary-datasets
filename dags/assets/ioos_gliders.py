"""Dagster asset for the IOOS glider DAC profiles.

One partition per calendar month of :class:`IOOSGlidersProvider`, written to
``bkr/obs/ioos_gliders.icechunk``. The month is taken once it has settled (a day after it
ends), so the schedule ticks on the 2nd of each month.
"""

# NOTE: no ``from __future__ import annotations``: Dagster compares the string of the
# ``context`` annotation against the class and rejects it once annotations are lazy.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.ioos_gliders import (
    FIRST_MONTH,
    IOOSGlidersProvider,
)

MONTHLY_GLIDERS = dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH)
#: One writer per store, and the server's two-request limit holds per process.
TAGS = {"dagster/concurrency_key": "erddap-ioos-gliders"}


def run_month(provider, context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Run one month of an ERDDAP provider and report what happened.

    Raises:
        RuntimeError: The month has not settled yet, so it would be skipped silently.
    """
    it = pd.Timestamp(context.partition_time_window.start).tz_localize(None)
    if not provider.settled(it):
        raise RuntimeError(f"{provider.name}: {it:%Y-%m} has not settled; try again later")
    started = dt.datetime.now(tz=dt.timezone.utc)
    written = provider.run_partition(it)
    elapsed = dt.datetime.now(tz=dt.timezone.utc) - started
    return dg.Output(
        value=written,
        metadata={
            "month": dg.MetadataValue.text(f"{it:%Y-%m}"),
            "written": dg.MetadataValue.bool(written),
            "store": dg.MetadataValue.text(provider.store_path),
            "elapsed_minutes": dg.MetadataValue.float(elapsed / dt.timedelta(minutes=1)),
        },
    )


@dg.asset(
    name="ioos_gliders",
    description=(
        "IOOS National Glider DAC profiles (gliders.ioos.us ERDDAP), one month per "
        "partition, delayed-mode in place of real-time where both exist."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=MONTHLY_GLIDERS,
    op_tags=TAGS,
    metadata={
        "source": dg.MetadataValue.text("gliders.ioos.us/erddap"),
        "network": dg.MetadataValue.text("ioos-glider-dac"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron("0 6 2 * *"),
)
def ioos_gliders(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    return run_month(IOOSGlidersProvider(), context)
