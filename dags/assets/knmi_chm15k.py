"""Dagster asset for KNMI's CHM15k ceilometer backscatter profiles.

One UTC day per partition; the work lives in
:mod:`planetary_datasets.providers.observations.knmi_chm15k`. Needs ``KNMI_API_KEY``.
Manual: a v2.0 day of five sites costs ~1,450 of the key's 1000 requests an hour, so the
asset is materialised by hand, not on a schedule, and shares the ``knmi-api`` slot.
"""

# NOTE: no ``from __future__ import annotations`` here (see dags/assets/knmi.py).

import dagster as dg

from dags.assets.surface_obs import _metadata, _run
from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.observations.knmi_chm15k import FIRST_DAY, KNMIChm15kProvider

DAILY_CHM15K = dg.DailyPartitionsDefinition(start_date=FIRST_DAY)


@dg.asset(
    name="knmi_chm15k",
    description=(
        "KNMI CHM15k ceilometer calibrated attenuated backscatter profiles (1064 nm, 512 "
        "gates of 30 m, every 5 minutes) of Cabauw, De Kooy, Eelde, Maastricht and Vlissingen "
        "from 2020-06-22, with quality flag, cloud base heights and calibration constant; "
        "one UTC day per partition in one ragged store. CC BY 4.0 (KNMI; E-PROFILE). Needs "
        "KNMI_API_KEY. Load with planetary_datasets.providers.observations.knmi_chm15k."
        "open_knmi_chm15k."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=DAILY_CHM15K,
    tags={SCHEDULE_TAG: "manual"},
    op_tags={"dagster/concurrency_key": "knmi-api"},
    metadata=_metadata("api.dataplatform.knmi.nl", "knmi_chm15k"),
)
def knmi_chm15k(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """One UTC day of CHM15k profiles."""
    return _run(KNMIChm15kProvider(), context)
