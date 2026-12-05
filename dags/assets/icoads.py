"""Dagster asset for ICOADS R3 marine surface reports.

One partition per month. NCEI publishes a month's file 8-12 days after it ends, so the
asset runs on the 21st. A month NCEI reissues (a newer file for the same month) is
appended as a new edition: each run also re-checks the two months before its own, which
costs a directory listing when nothing changed. See
:mod:`planetary_datasets.providers.observations.icoads`.
"""

# NOTE: no ``from __future__ import annotations``; Dagster reads the raw annotations.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.icoads import FIRST_MONTH, ICOADSProvider

MONTHLY_ICOADS = dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH, end_offset=0)
#: The 21st, after the settling period of the month before.
ICOADS_CRON = "0 6 21 * *"
#: Months before a partition's own that each run re-checks for reissued files.
RECHECK_MONTHS = 2


@dg.asset(
    name="icoads_r3",
    description=(
        "ICOADS R3 marine surface reports (ships, buoys, coastal stations) from NCEI, "
        "every IMMA field of the monthly NetCDF, one month per partition."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=MONTHLY_ICOADS,
    op_tags={"dagster/concurrency_key": "icoads"},
    metadata={
        "source": dg.MetadataValue.url(
            "https://www.ncei.noaa.gov/data/international-comprehensive-ocean-atmosphere/"
            "v3/archive/nrt/monthly/"
        ),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron(ICOADS_CRON),
)
def icoads_r3(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    it = pd.Timestamp(context.partition_time_window.start).tz_localize(None)
    provider = ICOADSProvider()
    started = dt.datetime.now(tz=dt.timezone.utc)
    written = provider.run_partition(it)
    earlier = [it - pd.DateOffset(months=n) for n in range(1, RECHECK_MONTHS + 1)]
    reissued = [
        f"{month:%Y-%m}"
        for month in earlier
        if month >= pd.Timestamp(FIRST_MONTH) and provider.run_partition(month)
    ]
    if reissued:
        context.log.info(f"icoads: appended reissued month(s) {reissued}")
    return dg.Output(
        value=written,
        metadata={
            "month": dg.MetadataValue.text(f"{it:%Y-%m}"),
            "written": dg.MetadataValue.bool(written),
            "reissued": dg.MetadataValue.text(", ".join(reissued) or "none"),
            "store": dg.MetadataValue.text(provider.store_path),
            "elapsed_minutes": dg.MetadataValue.float(
                (dt.datetime.now(tz=dt.timezone.utc) - started) / dt.timedelta(minutes=1)
            ),
        },
    )
