"""Dagster asset for Météo-France's hourly climatological station data.

One calendar month per partition; the work lives in
:mod:`planetary_datasets.providers.observations.meteofrance`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.meteofrance import (
    FIRST_MONTH,
    MeteoFranceHourlyProvider,
)

MONTHLY_METEOFRANCE = dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH, end_offset=0)
# A month is copied SETTLE_DAYS after it ends; earlier its fetch is empty and nothing is
# written, so the automation waits until the 7th.
SETTLED_CRON = "0 6 7 * *"
HTTP_TAGS = {"dagster/concurrency_key": "observation-http"}


def _run(provider, context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Run one partition of an observation provider and report what happened."""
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
    name="meteofrance_hourly",
    description=(
        "Météo-France hourly climatological station data (every department, metropolitan "
        "and overseas): all ~110 hourly variables with their quality codes, including "
        "global, direct and diffuse radiation (GLO, DIR, DIF, J/cm²), one month per "
        "partition, in one ragged store with observation, station and day dimensions. "
        "Etalab 2.0 licence. Load with "
        "planetary_datasets.providers.observations.meteofrance.open_meteofrance_hourly."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=MONTHLY_METEOFRANCE,
    op_tags=HTTP_TAGS,
    metadata={
        "source": dg.MetadataValue.text("meteofrance.s3.sbg.io.cloud.ovh.net"),
        "network": dg.MetadataValue.text("meteofrance"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron(SETTLED_CRON),
)
def meteofrance_hourly(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """One month of every Météo-France hourly station."""
    return _run(MeteoFranceHourlyProvider(), context)
