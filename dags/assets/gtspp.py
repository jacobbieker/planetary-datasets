"""Dagster asset for GTSPP real-time ocean temperature and salinity profiles.

One partition per week (Sunday to Saturday, by observation date). NCEI publishes a
week's tarball the following Wednesday and keeps about 26 weeks, so the asset runs on
Fridays and a week older than that window is gone for good (it materialises empty).
See :mod:`planetary_datasets.providers.observations.gtspp`.
"""

# NOTE: no ``from __future__ import annotations``; Dagster reads the raw annotations.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.gtspp import FIRST_WEEK, GTSPPRealtimeProvider

WEEKLY_GTSPP = dg.WeeklyPartitionsDefinition(start_date=FIRST_WEEK, day_offset=0)
#: Friday morning: two days after the Wednesday upload of the week before.
GTSPP_CRON = "0 6 * * 5"


@dg.asset(
    name="gtspp_realtime",
    description=(
        "GTSPP real-time ocean temperature/salinity profiles (Argo, XBT, CTD, gliders "
        "over the GTS) from NCEI, one week per partition, as a ragged profile/level store."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=WEEKLY_GTSPP,
    op_tags={"dagster/concurrency_key": "gtspp"},
    metadata={
        "source": dg.MetadataValue.url("https://www.ncei.noaa.gov/data/oceans/gtspp/realtime/"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron(GTSPP_CRON),
)
def gtspp_realtime(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    it = pd.Timestamp(context.partition_time_window.start).tz_localize(None)
    provider = GTSPPRealtimeProvider()
    started = dt.datetime.now(tz=dt.timezone.utc)
    written = provider.run_partition(it)
    return dg.Output(
        value=written,
        metadata={
            "week": dg.MetadataValue.text(f"{it:%Y-%m-%d}"),
            "written": dg.MetadataValue.bool(written),
            "store": dg.MetadataValue.text(provider.store_path),
            "elapsed_minutes": dg.MetadataValue.float(
                (dt.datetime.now(tz=dt.timezone.utc) - started) / dt.timedelta(minutes=1)
            ),
        },
    )
