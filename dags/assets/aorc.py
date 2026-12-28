"""Dagster asset for the virtual references over NOAA's AORC v1.1 1 km hourly analysis.

One yearly partition per source Zarr; the references are written as one group per year of
``bkr/obs/hydrology/aorc_1km.icechunk``. Years NOAA has not regenerated yet are skipped by the
provider. Manual only: the archive is closed and a year is written once.
"""

# NOTE: no ``from __future__ import annotations``; Dagster reads the raw annotations.

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.virtualized.aorc import REGENERATED_YEARS, AorcProvider

YEARLY = dg.StaticPartitionsDefinition([f"{year}-01-01" for year in REGENERATED_YEARS])
#: Commits of different years may race; the provider rebases and retries them, and the
#: pool keeps the writers of this one store to a single run at a time.
POOL = {"dagster/concurrency_key": "aorc_1km"}


@dg.asset(
    name="aorc_1km",
    description="NOAA AORC v1.1 1 km hourly analysis as virtual references, one year per group",
    key_prefix=["noaa"],
    compute_kind="virtualizarr",
    partitions_def=YEARLY,
    tags={SCHEDULE_TAG: "manual"},
    op_tags=POOL,
)
def aorc_1km(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one year of AORC references."""
    year_start = pd.Timestamp(context.partition_key)
    written = AorcProvider().run_partition(year_start)
    return dg.Output(value=written, metadata={"year": dg.MetadataValue.text(f"{year_start:%Y}")})


__all__ = ["aorc_1km"]
