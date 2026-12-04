"""Dagster asset for the AERONET Maritime Aerosol Network (MAN) store.

NASA regenerates the MAN tarball whole every day, so a partition is a weekly refresh: the
tarball read that week, with only the rows each group lacks appended. See
:mod:`planetary_datasets.providers.observations.aeronet_man`.
"""

# NOTE: no ``from __future__ import annotations`` here; see dags/assets/surface_obs.py.

import dagster as dg

from dags.assets.surface_obs import HTTP_TAGS, _metadata, _run
from planetary_datasets.providers.observations.aeronet_man import (
    FIRST_REFRESH,
    AeronetMANProvider,
)

# The tarball changes a few times a month at most; a refresh reads all of it (~200 MB,
# about two minutes of parsing), so a weekly one is plenty. The week in progress is a
# partition too (end_offset=1): its refresh reads the tarball as it is that day.
WEEKLY_AERONET_MAN = dg.WeeklyPartitionsDefinition(start_date=FIRST_REFRESH, end_offset=1)


@dg.asset(
    name="aeronet_man",
    description=(
        "NASA AERONET Maritime Aerosol Network: ship-borne Microtops AOD and SDA, all "
        "points, series and daily averages at Levels 1.0/1.5/2.0, one group per product "
        "and level in bkr/obs/aeronet_man.icechunk, with the ship's position on every row. "
        "Each weekly partition re-reads the whole tarball and appends the rows not yet "
        "stored. Data use requires offering co-authorship to the cruise PIs. Load with "
        "planetary_datasets.providers.observations.aeronet_man.open_aeronet_man."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=WEEKLY_AERONET_MAN,
    op_tags=HTTP_TAGS,
    metadata=_metadata("aeronet.gsfc.nasa.gov", "aeronet_man"),
    automation_condition=dg.AutomationCondition.on_cron(WEEKLY_AERONET_MAN.get_cron_schedule()),
)
def aeronet_man(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    return _run(AeronetMANProvider(), context)
