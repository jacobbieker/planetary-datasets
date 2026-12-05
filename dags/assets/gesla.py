"""Dagster asset for the GESLA-4.1 tide-gauge store.

GESLA is a fixed release sent on request, read from a local copy of its zip (see
:mod:`planetary_datasets.providers.observations.gesla`), so the asset is backfilled once
by hand, a calendar year per partition, in time order.
"""

# NOTE: no ``from __future__ import annotations`` here; see dags/assets/surface_obs.py.

import dagster as dg

from dags.assets.surface_obs import _metadata, _run
from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.observations import gesla

YEARLY_GESLA = dg.TimeWindowPartitionsDefinition(
    start=f"{gesla.FIRST_YEAR}",
    end=f"{gesla.LAST_YEAR + 1}",
    cron_schedule="0 0 1 1 *",
    fmt="%Y",
    # The release runs into the current year; end= still stops the set at LAST_YEAR.
    end_offset=1,
)


@dg.asset(
    name="gesla_sea_level",
    description=(
        "GESLA-4.1 higher-frequency tide-gauge sea levels (m above each record's datum, "
        "with the GESLA QC and use flags) from 6,682 records of 45 contributors, "
        "1800-2026, copied from the release zip into one ragged store with observation, "
        "series and day dimensions, a calendar year per partition. Free for research; "
        "commercial terms differ by contributor and are kept in the usage variable. Load "
        "with planetary_datasets.providers.observations.gesla.open_gesla."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=YEARLY_GESLA,
    # One writer: every partition appends to the one store, in time order.
    op_tags={"dagster/concurrency_key": "gesla"},
    metadata=_metadata("gesla.org (GESLA4.1_ALL.zip, local copy)", "gesla"),
    # A fixed release: backfilled once by hand, never on a timer.
    tags={SCHEDULE_TAG: "manual"},
)
def gesla_sea_level(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one calendar year of every GESLA record."""
    return _run(gesla.GeslaProvider(), context)
