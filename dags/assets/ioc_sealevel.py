"""Dagster asset for the IOC Sea Level Station Monitoring Facility.

Raw (not quality-controlled) real-time tide-gauge data from ~1,350 stations, one UTC day
per partition. The facility's data policy forbids commercial use and its services page asks
users of the web service to register, so the asset is manual: it is never scheduled and is
not run as a backfill lane (see
:mod:`planetary_datasets.providers.observations.ioc_sealevel`).
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.observations.ioc_sealevel import (
    FIRST_DAY,
    SETTLE_DAYS,
    IOCSeaLevelProvider,
)

DAILY_IOC = dg.DailyPartitionsDefinition(start_date=FIRST_DAY, end_offset=-SETTLE_DAYS)

#: One writer on the store, and one caller on the facility's server, at a time.
IOC_TAGS = {"dagster/concurrency_key": "ioc-slsmf"}


@dg.asset(
    name="ioc_sealevel",
    description=(
        "IOC Sea Level Station Monitoring Facility raw real-time sea level (radar, "
        "pressure, float, bubbler, encoder ... sensors, plus battery and air pressure) "
        "from every station, one UTC day per partition, into a ragged store with "
        "observation, station, sensor and day dimensions. Not quality controlled. "
        "Manual: non-commercial terms, and the facility asks web-service users to "
        "register. Load with "
        "planetary_datasets.providers.observations.ioc_sealevel.open_ioc_sealevel."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY_IOC,
    op_tags=IOC_TAGS,
    tags={SCHEDULE_TAG: "manual"},
    metadata={
        "source": dg.MetadataValue.text("ioc-sealevelmonitoring.org"),
        "network": dg.MetadataValue.text("ioc_slsmf"),
        "format": dg.MetadataValue.text("icechunk"),
        "terms": dg.MetadataValue.text("non-commercial, registration-requested"),
    },
)
def ioc_sealevel(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Fetch and write one UTC day of every IOC SLSMF station."""
    provider = IOCSeaLevelProvider()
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
