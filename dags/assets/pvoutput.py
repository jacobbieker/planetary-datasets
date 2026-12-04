"""Dagster asset for PVOutput rooftop PV system output.

PVOutput's terms allow personal, non-commercial use only and forbid redistributing data
from its API (see :mod:`planetary_datasets.providers.observations.pvoutput`), so the asset
is manual: it is never scheduled and not run as a backfill lane. It needs
``PVOUTPUT_API_KEY`` and ``PVOUTPUT_SYSTEM_ID``, reads the account's own system, and
refuses to write to the public default bucket.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.observations.pvoutput import (
    FIRST_DAY,
    SETTLE_DAYS,
    PVOutputProvider,
)

DAILY_PVOUTPUT = dg.DailyPartitionsDefinition(start_date=FIRST_DAY, end_offset=-SETTLE_DAYS)

#: One writer, and one key's hourly allowance, at a time.
PVOUTPUT_TAGS = {"dagster/concurrency_key": "pvoutput"}


@dg.asset(
    name="pvoutput",
    description=(
        "PVOutput 5-minute live output (power, energy, and temperature/voltage where "
        "reported) of the account's PV system(s), one local day per partition, into a "
        "ragged store with observation, system and day dimensions. Manual: PVOutput's "
        "terms are non-commercial and forbid redistribution, so the store must stay "
        "private. Load with planetary_datasets.providers.observations.pvoutput.open_pvoutput."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY_PVOUTPUT,
    op_tags=PVOUTPUT_TAGS,
    tags={SCHEDULE_TAG: "manual"},
    metadata={
        "source": dg.MetadataValue.text("pvoutput.org"),
        "network": dg.MetadataValue.text("pvoutput"),
        "format": dg.MetadataValue.text("icechunk"),
        "terms": dg.MetadataValue.text("non-commercial, registration-required, no-redistribution"),
    },
)
def pvoutput(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Fetch and write one local day of the account's PVOutput system(s)."""
    provider = PVOutputProvider()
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
