"""Dagster asset for the NOAA HMS fire points and smoke polygons.

``hms_fire_smoke`` copies one UTC day of the analyst-reviewed fire points into
``bkr/obs/fire/detections/hms_fire.icechunk`` and of the smoke polygons into
``bkr/obs/fire/smoke/hms_smoke.icechunk``; see
:mod:`planetary_datasets.providers.fire.hms`. Both stores share one concurrency key, so
one writer at a time.
"""

# NOTE: no ``from __future__ import annotations`` here: Dagster compares the *string* of
# the ``context`` annotation against the class.

import datetime as dt

import dagster as dg

from planetary_datasets.providers.fire import hms

DAILY = dg.DailyPartitionsDefinition(start_date=hms.FIRE_START.isoformat(), end_offset=-1)


@dg.asset(
    name="hms_fire_smoke",
    description=(
        "NOAA HMS analyst-reviewed fire points and smoke polygons, a UTC day per partition, "
        "into bkr/obs/fire/detections/hms_fire.icechunk and bkr/obs/fire/smoke/hms_smoke.icechunk."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY,
    op_tags={"dagster/concurrency_key": "hms"},
    metadata={
        "source": dg.MetadataValue.text("https://satepsanone.nesdis.noaa.gov/pub/FIRE/web/HMS/")
    },
    automation_condition=dg.AutomationCondition.on_cron(DAILY.get_cron_schedule()),
)
def hms_fire_smoke(context: dg.AssetExecutionContext) -> dg.Output[int]:
    """Write one day of fire points and smoke polygons; days already stored are skipped."""
    day = dt.date.fromisoformat(context.partition_key)
    totals = hms.run(day, day)
    rows = sum(totals.values())
    return dg.Output(
        value=rows,
        metadata={
            "day": dg.MetadataValue.text(day.isoformat()),
            **{f"rows_{k}": dg.MetadataValue.int(int(v)) for k, v in totals.items()},
        },
    )
