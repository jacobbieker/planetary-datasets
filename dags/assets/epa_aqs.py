"""Dagster asset for the US EPA AQS pre-generated AirData files.

One calendar year per partition, from 1980. The EPA regenerates the files about twice a
year; a year is written once its files were generated after the certification deadline
(see :data:`planetary_datasets.providers.observations.epa_aqs.SETTLE_MONTH`), so the
asset is evaluated on 1 July, when the previous year has normally just become final.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.epa_aqs import FIRST_YEAR, EPAAQSProvider

YEARLY_AQS = dg.TimeWindowPartitionsDefinition(
    start=f"{FIRST_YEAR}",
    cron_schedule="0 0 1 1 *",
    fmt="%Y",
    end_offset=0,
)
# Same pool as the other HTTP observation networks: the EPA site is one host.
HTTP_TAGS = {"dagster/concurrency_key": "observation-http"}


@dg.asset(
    name="epa_aqs",
    description=(
        "US EPA AQS monitor data from the pre-generated AirData files, one calendar year "
        "per partition from 1980: hourly ozone, SO2, CO, NO2, NO/NOx/NOy, PM2.5 (FRM/FEM "
        "and non-FRM), PM10, PM10-2.5, continuous PM2.5 speciation, wind, temperature, "
        "pressure and humidity in the hourly group, and the daily PM2.5 speciation "
        "filters (CSN and IMPROVE) in the daily group, with each value's AQS qualifier, "
        "method, MDL and uncertainty. A year is written once its files are certified. "
        "Load with planetary_datasets.providers.observations.epa_aqs.open_epa_aqs."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=YEARLY_AQS,
    op_tags=HTTP_TAGS,
    metadata={
        "source": dg.MetadataValue.text("aqs.epa.gov/aqsweb/airdata"),
        "network": dg.MetadataValue.text("epa_aqs"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron("0 6 1 7 *"),
)
def epa_aqs(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one year of AirData files and report what happened."""
    it = pd.Timestamp(context.partition_time_window.start).tz_localize(None)
    provider = EPAAQSProvider()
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
