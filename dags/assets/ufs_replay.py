"""Dagster asset for the virtual references over the USGS UFS GEFSv13 Replay hourly Zarr.

The replay archive is closed (1994 to 2023), so the asset is manual and unpartitioned.
"""

# NOTE: no ``from __future__ import annotations``; Dagster reads the raw annotations.

import dagster as dg

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.virtualized.ufs_replay import START, UfsReplayProvider


@dg.asset(
    name="ufs_replay_gefsv13_virtual",
    description="UFS GEFSv13 Replay 0.25 degree 3-hourly 2-D fields as virtual references",
    key_prefix=["nwp"],
    compute_kind="virtualizarr",
    tags={SCHEDULE_TAG: "manual"},
)
def ufs_replay_gefsv13_virtual() -> dg.Output[bool]:
    """Write the references (one commit)."""
    return dg.Output(value=UfsReplayProvider().run_partition(START))


__all__ = ["ufs_replay_gefsv13_virtual"]
