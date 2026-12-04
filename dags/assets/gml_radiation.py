"""Dagster asset for the NOAA GML baseline observatory radiation archive.

One UTC day per partition; the work lives in
:mod:`planetary_datasets.providers.observations.gml_radiation`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.gml_radiation import (
    FIRST_DAY,
    SETTLE_DAYS,
    GMLRadiationProvider,
)

# Daily files land in batches days to weeks after the day (South Pole lags most); a day
# written early keeps the late sites empty, so days are offered only once settled.
DAILY_GML = dg.DailyPartitionsDefinition(start_date=FIRST_DAY, end_offset=-SETTLE_DAYS)
GML_TAGS = {"dagster/concurrency_key": "gml-radiation-http"}


@dg.asset(
    name="gml_radiation",
    description=(
        "NOAA GML baseline observatory surface radiation (global, direct, diffuse, up- and "
        "downwelling shortwave and longwave, with meteorology where measured and the BSRN "
        "QC flags) at Alert, BAO, Bermuda, Barrow, Kwajalein, Mauna Loa, Samoa, South "
        "Pole, Summit and Trinidad Head, on a one-minute (time, station) grid, one UTC day "
        "per partition. Variable names match the SURFRAD store."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY_GML,
    op_tags=GML_TAGS,
    metadata={
        "source": dg.MetadataValue.text("gml.noaa.gov/aftp/data/radiation/baseline"),
        "network": dg.MetadataValue.text("gml_radiation"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron(DAILY_GML.get_cron_schedule()),
)
def gml_radiation(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    provider = GMLRadiationProvider()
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
