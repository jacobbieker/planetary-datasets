"""Dagster asset for the GTMBA tropical moorings (TAO/TRITON, PIRATA, RAMA).

One partition is one calendar month of every mooring; the work lives in
:mod:`planetary_datasets.providers.observations.gtmba`. Delayed-mode data reach the
mirror a year or more after a mooring is recovered, real-time data within a day; a month
is written once, from the files published a few days after it ends (``end_offset=0``
with the cron running on the fifth), so its last weeks are mostly real-time values. A
month written before its delayed-mode files appeared keeps the real-time values.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.gtmba import FIRST_MONTH, GTMBAProvider

#: Shares www.ndbc.noaa.gov with the NDBC archive assets, so they take turns.
GTMBA_TAGS = {"dagster/concurrency_key": "ndbc-http"}

GTMBA_PARTITIONS = dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH, end_offset=0)
#: The fifth of each month: the month before has settled for real-time data.
GTMBA_CRON = "0 6 5 * *"


@dg.asset(
    name="gtmba",
    description=(
        "NOAA PMEL GTMBA tropical moorings (TAO/TRITON, PIRATA, RAMA): surface met and "
        "subsurface temperature, salinity and currents at full resolution (2-minute to "
        "hourly) with QC flags and data modes, from the OceanSITES files mirrored by NDBC, "
        "one month per partition, into one ragged store with observation, site, variable, "
        "source and day dimensions. Load with "
        "planetary_datasets.providers.observations.gtmba.open_gtmba."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=GTMBA_PARTITIONS,
    op_tags=GTMBA_TAGS,
    metadata={
        "source": dg.MetadataValue.text("www.ndbc.noaa.gov/data/oceansites"),
        "network": dg.MetadataValue.text("gtmba"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron(GTMBA_CRON),
)
def gtmba(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one month of every GTMBA mooring."""
    provider = GTMBAProvider()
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
