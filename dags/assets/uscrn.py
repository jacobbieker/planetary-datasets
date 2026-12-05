"""Dagster asset for the NOAA USCRN subhourly (five-minute) observations.

One UTC day per partition; the work lives in
:mod:`planetary_datasets.providers.observations.uscrn`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.uscrn import FIRST_DAY, USCRNProvider

# The files are appended hourly; a day is written once it has been over for a day
# (uscrn.SETTLE_HOURS). end_offset=-1 offers the day before yesterday as the newest
# partition, which at the 02:00 tick ended 26 hours earlier.
DAILY_USCRN = dg.DailyPartitionsDefinition(start_date=FIRST_DAY, end_offset=-1)
USCRN_TAGS = {"dagster/concurrency_key": "ncei-uscrn-http"}


@dg.asset(
    name="uscrn",
    description=(
        "NOAA U.S. Climate Reference Network five-minute observations (air temperature, "
        "precipitation, global solar radiation, surface temperature, humidity, 5 cm soil "
        "moisture and temperature, wetness, 1.5 m wind, with QC flags) from every "
        "USCRN/USRCRN station since 2006, one UTC day per partition, read with one range "
        "request per station into one ragged store with observation, station and day "
        "dimensions. Load with planetary_datasets.providers.observations.uscrn.open_uscrn."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY_USCRN,
    op_tags=USCRN_TAGS,
    metadata={
        "source": dg.MetadataValue.text("ncei.noaa.gov/pub/data/uscrn/products/subhourly01"),
        "network": dg.MetadataValue.text("uscrn"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron("0 2 * * *"),
)
def uscrn(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one UTC day of USCRN observations."""
    provider = USCRNProvider()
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
