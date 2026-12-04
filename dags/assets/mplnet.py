"""Dagster assets for NASA MPLNET lidar profiles.

``mplnet`` copies one UTC day of every site, level and product per partition into
``bkr/obs/mplnet.icechunk``; ``mplnet_revisit`` re-reads, weekly, the days whose portal
directories changed after they were written, which is how late Level 1.5 and Level 2
files get in. Both share one concurrency key, so they never write at once. The work lives
in :mod:`planetary_datasets.providers.observations.mplnet`.
"""

# NOTE: no ``from __future__ import annotations`` here; see dags/assets/surface_obs.py.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.mplnet import (
    FIRST_DAY,
    REVISIT_DAYS,
    SETTLE_DAYS,
    MplnetProvider,
)

DAILY_MPLNET = dg.DailyPartitionsDefinition(start_date=FIRST_DAY, end_offset=-SETTLE_DAYS)
#: One writer for the store, and at most a few requests to the portal at a time.
MPLNET_TAGS = {"dagster/concurrency_key": "mplnet"}


def _metadata() -> dict:
    return {
        "source": dg.MetadataValue.text("mplnet.gsfc.nasa.gov"),
        "network": dg.MetadataValue.text("mplnet"),
        "format": dg.MetadataValue.text("icechunk"),
    }


@dg.asset(
    name="mplnet",
    description=(
        "NASA MPLNET V3 micro-pulse lidar profiles (NRB, CLD, AER, PBL at Levels 1, 1.5 and "
        "2), every public site, one UTC day per partition, copied into "
        "bkr/obs/mplnet.icechunk with one group per product and level. Read with "
        "planetary_datasets.providers.observations.mplnet.open_mplnet."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY_MPLNET,
    op_tags=MPLNET_TAGS,
    metadata=_metadata(),
    automation_condition=dg.AutomationCondition.on_cron(DAILY_MPLNET.get_cron_schedule()),
)
def mplnet(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Copy one day of every MPLNET site, level and product."""
    provider = MplnetProvider()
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


@dg.asset(
    name="mplnet_revisit",
    description=(
        f"Re-read the MPLNET days of the past {REVISIT_DAYS} days whose portal directories changed "
        "after they settled, appending files the store lacks (late Level 1.5 and 2)."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    op_tags=MPLNET_TAGS,
    metadata=_metadata(),
    automation_condition=dg.AutomationCondition.on_cron("0 6 * * 0"),
)
def mplnet_revisit(context: dg.AssetExecutionContext) -> dg.Output[int]:
    """Append the files that arrived after their day was written."""
    provider = MplnetProvider()
    days = provider.revisit()
    context.log.info(f"mplnet: new files written for {days} day(s)")
    return dg.Output(
        value=days,
        metadata={
            "days_written": dg.MetadataValue.int(days),
            "store": dg.MetadataValue.text(provider.store_path),
        },
    )
