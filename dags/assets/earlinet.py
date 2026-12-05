"""Dagster asset for the EARLINET / ACTRIS ARES aerosol lidar profiles.

One partition is one calendar month of Level 2 optical products (backscatter and
extinction profiles); the work lives in
:mod:`planetary_datasets.providers.observations.earlinet`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.earlinet import FIRST_MONTH, EarlinetProvider

# Level 2 products are quality-controlled and uploaded months after the measurement; the
# provider waits SETTLE_DAYS (about six months) after a month ends before writing it.
MONTHLY_EARLINET = dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH, end_offset=-6)
HTTP_TAGS = {"dagster/concurrency_key": "observation-http"}


@dg.asset(
    name="earlinet_profiles",
    description=(
        "EARLINET / ACTRIS ARES Level 2 aerosol lidar profiles (backscatter, extinction, "
        "lidar ratio, depolarisation, their uncertainties and the cloud mask) from every "
        "station, one month per partition, copied from the open ARES REST API into one "
        "ragged store with profile, level and day dimensions. CC BY 4.0 (ACTRIS data "
        "policy). Load with "
        "planetary_datasets.providers.observations.earlinet.open_earlinet."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=MONTHLY_EARLINET,
    op_tags=HTTP_TAGS,
    metadata={
        "source": dg.MetadataValue.text("api.actris-ares.eu"),
        "network": dg.MetadataValue.text("earlinet"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron(MONTHLY_EARLINET.get_cron_schedule()),
)
def earlinet_profiles(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one month of EARLINET Level 2 profiles."""
    provider = EarlinetProvider()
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
