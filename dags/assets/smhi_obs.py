"""Dagster asset for SMHI's hourly radiation and sunshine observations.

One calendar month per partition; the work lives in
:mod:`planetary_datasets.providers.observations.smhi`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.smhi import FIRST_MONTH, SMHIRadiationProvider

# SMHI's corrected archive holds a month once the three whole months after it have
# passed (it is rolled forward early in the month), so the newest partition is the month
# four back; on the 15th it is in the archive. A month not checked yet writes nothing.
MONTHLY_SMHI = dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH, end_offset=-3)
CHECK_CRON = "0 7 15 * *"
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
    name="smhi_radiation",
    description=(
        "SMHI hourly global and long-wave irradiance (W/m²) and sunshine duration (s) at "
        "the ~20 Swedish radiation stations, 1983 onwards, from the quality-controlled "
        "corrected archive, one month per partition, in one ragged store with observation, "
        "station and day dimensions. CC BY 4.0. Load with "
        "planetary_datasets.providers.observations.smhi.open_smhi_radiation."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=MONTHLY_SMHI,
    op_tags=HTTP_TAGS,
    metadata={
        "source": dg.MetadataValue.text("opendata-download-metobs.smhi.se"),
        "network": dg.MetadataValue.text("smhi"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron(CHECK_CRON),
)
def smhi_radiation(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """One month of SMHI's checked hourly radiation."""
    return _run(SMHIRadiationProvider(), context)
