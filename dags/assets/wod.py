"""Dagster assets for World Ocean Database profiles.

One yearly-partitioned asset per instrument type (``wod_osd``, ``wod_pfl``, ...), run by
hand or by backfill, and ``wod_updates``, which runs monthly. That asset reads the
bucket's ``MD5SUMS`` and re-ingests every year file NCEI has rewritten since (its
quarterly update) as a new edition. Every asset shares the ``wod`` concurrency key: the
store takes one writer at a time. See :mod:`planetary_datasets.providers.observations.wod`.
"""

# NOTE: no ``from __future__ import annotations``; Dagster reads the raw annotations.

import datetime as dt

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.observations.wod import FIRST_YEAR, INSTRUMENTS, WODProvider

YEARLY_WOD = dg.TimeWindowPartitionsDefinition(
    start=FIRST_YEAR, cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d", end_offset=0
)
WOD_SOURCE = dg.MetadataValue.url("https://registry.opendata.aws/noaa-wod/")
#: Monthly, after NCEI's quarterly updates have had time to land on the bucket.
UPDATES_CRON = "0 8 15 * *"


def _wod_asset(instrument: str) -> dg.AssetsDefinition:
    @dg.asset(
        name=f"wod_{instrument}",
        description=(
            f"World Ocean Database '{instrument}' casts and levels, one year per partition "
            "(1800 holds everything before 1900), into the group of bkr/obs/wod.icechunk."
        ),
        key_prefix=["observation"],
        compute_kind="python",
        partitions_def=YEARLY_WOD,
        op_tags={"dagster/concurrency_key": "wod"},
        tags={SCHEDULE_TAG: "manual"},
        metadata={"source": WOD_SOURCE, "format": dg.MetadataValue.text("icechunk")},
    )
    def _asset(context: dg.AssetExecutionContext) -> dg.Output[bool]:
        it = pd.Timestamp(context.partition_time_window.start).tz_localize(None)
        provider = WODProvider(instrument)
        started = dt.datetime.now(tz=dt.timezone.utc)
        written = provider.run_partition(it)
        return dg.Output(
            value=written,
            metadata={
                "year": dg.MetadataValue.text(f"{it:%Y}"),
                "written": dg.MetadataValue.bool(written),
                "edition": dg.MetadataValue.text(provider.partition_key(it.year) or "none"),
                "elapsed_minutes": dg.MetadataValue.float(
                    (dt.datetime.now(tz=dt.timezone.utc) - started) / dt.timedelta(minutes=1)
                ),
            },
        )

    return _asset


WOD_ASSETS = [_wod_asset(instrument) for instrument in INSTRUMENTS]


@dg.asset(
    name="wod_updates",
    description=(
        "Re-ingests World Ocean Database year files whose MD5SUMS checksum is not in the "
        "store's ledger (NCEI's quarterly updates), for every instrument type."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    op_tags={"dagster/concurrency_key": "wod"},
    metadata={"source": WOD_SOURCE, "format": dg.MetadataValue.text("icechunk")},
    automation_condition=dg.AutomationCondition.on_cron(UPDATES_CRON),
)
def wod_updates(context: dg.AssetExecutionContext) -> dg.Output[int]:
    years = pd.date_range(FIRST_YEAR, pd.Timestamp.now(), freq="YS")
    written = {}
    for instrument in INSTRUMENTS:
        provider = WODProvider(instrument)
        missing = provider.missing_timesteps(years)
        if missing:
            context.log.info(f"wod_{instrument}: {len(missing)} new or revised year(s)")
            written[instrument] = provider.run_range(missing)
    total = sum(written.values())
    return dg.Output(
        value=total,
        metadata={
            "written": dg.MetadataValue.int(total),
            "by_instrument": dg.MetadataValue.json(written),
        },
    )
