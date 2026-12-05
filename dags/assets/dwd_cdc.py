"""Dagster assets for the DWD Climate Data Center station observations.

The 10-minute solar and sunshine product, one UTC day per partition; the work lives in
:mod:`planetary_datasets.providers.observations.dwd_solar`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.dwd_solar import FIRST_DAY, DWDSolarProvider

# recent/ gains yesterday about 01:15 UTC; with end_offset=0 the newest partition is
# yesterday, which the 07:00 tick finds settled (dwd_solar.SETTLE_HOURS).
DAILY_DWD_SOLAR = dg.DailyPartitionsDefinition(start_date=FIRST_DAY, end_offset=0)
DWD_TAGS = {"dagster/concurrency_key": "dwd-opendata-http"}


@dg.asset(
    name="dwd_solar_10min",
    description=(
        "DWD CDC 10-minute station observations of global, diffuse and longwave "
        "radiation (J/cm² sums) and sunshine duration with the quality level, from about "
        "340 German stations since 1990 (historical, then recent, then now), one UTC day "
        "per partition, in one ragged store with observation, station and day dimensions. "
        "CC BY 4.0, attribution Deutscher Wetterdienst. Load with "
        "planetary_datasets.providers.observations.dwd_solar.open_dwd_solar."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY_DWD_SOLAR,
    op_tags=DWD_TAGS,
    metadata={
        "source": dg.MetadataValue.text("opendata.dwd.de/climate_environment/CDC"),
        "network": dg.MetadataValue.text("dwd_solar_10min"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron("0 7 * * *"),
)
def dwd_solar_10min(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one UTC day of DWD 10-minute solar observations."""
    provider = DWDSolarProvider()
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
