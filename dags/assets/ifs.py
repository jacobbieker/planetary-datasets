"""Dagster assets for the ECMWF IFS HRES operational analysis.

One daily partition per asset run; the provider does the fetching, merging and writing.
"""

# No `from __future__ import annotations` here: dagster matches the `context` parameter's
# annotation by identity, and stringified annotations fail that check.
import dagster as dg
import pandas as pd
from dagster import AssetExecutionContext

from planetary_datasets.common.store import latest_time
from planetary_datasets.providers.ifs import IFSAnalysisProvider

#: Most days a scheduled partition may run ahead of the store's last step. Appending further
#: ahead would leave a hole that an append-only store cannot fill.
MAX_DAYS_AHEAD = 3

# ds113.1 on GDEX starts in 2016. The archive is published a day or more behind real
# time, so end_offset=-1 holds back the most recent day as well as the current one.
ifs_partitions_def = dg.DailyPartitionsDefinition(start_date="2016-01-01", end_offset=-1)


def _materialize(context: AssetExecutionContext, provider) -> dg.MaterializeResult:
    it = pd.Timestamp(context.partition_time_window.start)
    if it.tzinfo is not None:
        # The store's time coordinate is naive UTC, so partition keys must be too.
        it = it.tz_convert("UTC").tz_localize(None)

    tip = latest_time(provider.get_icechunk_repo())
    if tip is not None and it - tip > pd.Timedelta(days=MAX_DAYS_AHEAD):
        raise RuntimeError(
            f"{provider.name}: {it} is {(it - tip).days} days past the last stored step "
            f"({tip}) of {provider.store_path}; backfill the gap in order first"
        )

    partition = pd.DatetimeIndex([it])
    already_stored = not provider.missing_timesteps(partition)
    written = provider.run_partition(it)

    if not written and not already_stored:
        # run_partition returns False both for "already there" and for "nothing was
        # written". Only the first is a success; failing here keeps the retry policy in
        # play instead of marking an empty partition materialised.
        raise RuntimeError(
            f"{provider.name}: nothing was written for {it} and it is still missing from "
            f"{provider.store_path}"
        )

    return dg.MaterializeResult(
        metadata={
            "partition": dg.MetadataValue.text(str(it)),
            "store": dg.MetadataValue.text(provider.store_path),
            "status": dg.MetadataValue.text("written" if written else "already-present"),
        }
    )


@dg.asset(
    name="ifs-hres-analysis",
    description="ECMWF IFS HRES analysis on its native grid, appended to Icechunk.",
    partitions_def=ifs_partitions_def,
    tags={
        "dagster/max_runtime": str(60 * 60 * 6),
        "dagster/concurrency_key": "ifs",
    },
    retry_policy=dg.RetryPolicy(max_retries=3, delay=60),
)
def ifs_hres_analysis_asset(context: AssetExecutionContext) -> dg.MaterializeResult:
    """Append one day of native-grid IFS HRES analysis."""
    return _materialize(context, IFSAnalysisProvider())
