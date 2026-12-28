"""Dagster asset for the virtual references over the USGS CONUS404 hourly Zarr.

The archive is closed (1979-10 to 2024-09), so the asset is manual and unpartitioned.
"""

# NOTE: no ``from __future__ import annotations``; Dagster reads the raw annotations.

import dagster as dg

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.virtualized.conus404 import START, Conus404Provider


@dg.asset(
    name="conus404_virtual",
    description="CONUS404 hourly 4 km WRF over the contiguous US as virtual references",
    key_prefix=["nwp"],
    compute_kind="virtualizarr",
    tags={SCHEDULE_TAG: "manual"},
)
def conus404_virtual() -> dg.Output[bool]:
    """Write the references (one commit)."""
    return dg.Output(value=Conus404Provider().run_partition(START))


__all__ = ["conus404_virtual"]
