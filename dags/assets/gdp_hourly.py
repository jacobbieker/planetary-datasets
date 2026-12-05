"""Dagster asset for the NOAA Global Drifter Program hourly drifter archive.

A one-shot, unpartitioned asset: it references the newest GDP hourly release on the
NOAA Open Data bucket into ``bkr/obs/gdp_hourly.icechunk`` and does nothing on later
runs until a newer release appears. See
:mod:`planetary_datasets.providers.observations.gdp_hourly`.
"""

# NOTE: no ``from __future__ import annotations``; Dagster reads the raw annotations.

import dagster as dg

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.observations.gdp_hourly import PARTITION, GDPHourlyProvider


@dg.asset(
    name="gdp_hourly",
    description=(
        "NOAA Global Drifter Program hourly drifter positions, velocities and SST "
        "(delayed mode), as virtual references to the release's Zarr copy on "
        "s3://noaa-oar-hourly-gdp-pds. Rerun to pick up a newer release."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    op_tags={"dagster/concurrency_key": "gdp-hourly"},
    tags={SCHEDULE_TAG: "manual"},
    metadata={
        "source": dg.MetadataValue.url("https://registry.opendata.aws/noaa-oar-hourly-gdp/"),
        "format": dg.MetadataValue.text("icechunk (virtual)"),
    },
)
def gdp_hourly(context) -> dg.MaterializeResult:
    provider = GDPHourlyProvider()
    written = provider.run_partition(PARTITION)
    return dg.MaterializeResult(
        metadata={
            "release": dg.MetadataValue.text(provider.version),
            "written": dg.MetadataValue.bool(written),
            "store": dg.MetadataValue.text(provider.store_path),
        }
    )
