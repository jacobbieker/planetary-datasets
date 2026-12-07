"""Dagster asset for AirNow's hourly and daily air-quality observations.

One UTC day per partition, from 2014; the work lives in
:mod:`planetary_datasets.providers.observations.airnow`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.airnow import FIRST_DAY, AirNowProvider

# The hourly files are final 48 hours after the hour; the provider waits for SETTLE after
# the day ends, so the check at 06:00 UTC writes the day before yesterday.
DAILY_AIRNOW = dg.DailyPartitionsDefinition(start_date=FIRST_DAY)
CHECK_CRON = "0 6 * * *"
# Same pool as the other HTTP observation networks.
HTTP_TAGS = {"dagster/concurrency_key": "observation-http"}


@dg.asset(
    name="airnow",
    description=(
        "AirNow (US EPA) near-real-time air-quality observations from about 2,500 US, "
        "Canadian, Mexican and US-embassy monitors, 2014 onwards, from the "
        "files.airnowtech.org archive: every hourly value (ozone, PM2.5, PM10, NO, NO2, "
        "NOx, NOy, CO, SO2, black carbon and site meteorology) in the hourly group, and "
        "the daily ozone peaks, PM averages and AQI in the daily group, each series with "
        "its site's coordinates. Preliminary, unvalidated values; public domain. Load "
        "with planetary_datasets.providers.observations.airnow.open_airnow."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY_AIRNOW,
    op_tags=HTTP_TAGS,
    metadata={
        "source": dg.MetadataValue.text("files.airnowtech.org/airnow"),
        "network": dg.MetadataValue.text("airnow"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron(CHECK_CRON),
)
def airnow(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """One UTC day of AirNow hourly and daily values."""
    provider = AirNowProvider()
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
