"""Dagster asset for CAMS-GLOB-ANT anthropogenic emissions (CC-BY-4.0, ADS credentials)."""

# NOTE: no ``from __future__ import annotations`` (Dagster inspects the context annotation).

import dagster as dg

from dags.factory import SCHEDULE_TAG
from dags.assets.cams import _COMMON_TAGS, _run
from planetary_datasets.providers.emissions.cams_glob_ant import CAMSGlobANTProvider

# v6.2 covers 2000..2024; closed per-version archive, so run by hand.
YEARLY = dg.TimeWindowPartitionsDefinition(
    start="2000-01-01", end="2025-01-01", cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d"
)


@dg.asset(
    name="cams_glob_ant",
    description="CAMS-GLOB-ANT v6.2 monthly anthropogenic emissions by sector, one year per partition.",
    key_prefix=["emissions"],
    compute_kind="python",
    partitions_def=YEARLY,
    metadata={
        "source": dg.MetadataValue.text("copernicus-ads"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    tags={**_COMMON_TAGS, "dagster/max_runtime": str(60 * 60 * 12), SCHEDULE_TAG: "manual"},
)
def cams_glob_ant_asset(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Ingest one year of CAMS-GLOB-ANT."""
    return _run(CAMSGlobANTProvider(), context)
