"""Dagster assets for USGS NWIS streamflow and stage (instantaneous and daily).

``usgs_nwis_iv`` writes a UTC month and ``usgs_nwis_dv`` a calendar year into
``bkr/obs/usgs_nwis_iv.icechunk`` and ``bkr/obs/usgs_nwis_dv.icechunk``; see
:mod:`planetary_datasets.providers.observations.usgs_nwis`. Each store has its own
concurrency key, so one writer per store; ``concurrency.pools.default_limit`` in
``dags/dagster.yaml`` is 1, which is the limit that applies to both keys.
"""

# NOTE: no ``from __future__ import annotations`` here: Dagster compares the *string* of
# the ``context`` annotation against the class.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations import usgs_nwis

MONTHLY_IV = dg.MonthlyPartitionsDefinition(start_date=usgs_nwis.FIRST_IV_MONTH, end_offset=-1)
YEARLY_DV = dg.TimeWindowPartitionsDefinition(
    start=usgs_nwis.FIRST_DV_YEAR, cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d"
)


def _run(context, provider) -> dg.Output[bool]:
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
    name="usgs_nwis_iv",
    description=(
        "USGS NWIS instantaneous discharge and gage height at ~11,000 US gauges, a UTC month "
        "per partition from the Water Services, into bkr/obs/usgs_nwis_iv.icechunk. Load with "
        "planetary_datasets.providers.observations.usgs_nwis.open_usgs_nwis."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=MONTHLY_IV,
    op_tags={"dagster/concurrency_key": "usgs_nwis_iv"},
    metadata={
        "source": dg.MetadataValue.text(usgs_nwis.SERVICE),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron(MONTHLY_IV.get_cron_schedule()),
)
def usgs_nwis_iv(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one ended month of instantaneous values."""
    return _run(context, usgs_nwis.USGSInstantaneousProvider())


@dg.asset(
    name="usgs_nwis_dv",
    description=(
        "USGS NWIS daily mean discharge and gage height at US gauges, a calendar year per "
        "partition from the Water Services, into bkr/obs/usgs_nwis_dv.icechunk."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=YEARLY_DV,
    op_tags={"dagster/concurrency_key": "usgs_nwis_dv"},
    metadata={
        "source": dg.MetadataValue.text(usgs_nwis.SERVICE),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron(YEARLY_DV.get_cron_schedule()),
)
def usgs_nwis_dv(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one ended year of daily means."""
    return _run(context, usgs_nwis.USGSDailyProvider())
