"""Dagster asset for the OceanSITES reference station time series.

One partition is the year a file starts in; the work lives in
:mod:`planetary_datasets.providers.observations.oceansites`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.observations.oceansites import (
    FIRST_YEAR,
    OceanSITESProvider,
)

# A year is written once it has ended; the archive is mostly delayed-mode data.
YEARLY = dg.TimeWindowPartitionsDefinition(
    start=f"{FIRST_YEAR}-01-01", cron_schedule="0 0 1 1 *", fmt="%Y-%m-%d", end_offset=-1
)


@dg.asset(
    name="oceansites",
    description=(
        "OceanSITES deep-ocean reference station time series (met and subsurface, all "
        "depths) from the NDBC GDAC, one partition per year of file start dates, into one "
        "ragged store with a group per site. Load with "
        "planetary_datasets.providers.observations.oceansites.open_oceansites. "
        "Backfilled by hand."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=YEARLY,
    tags={SCHEDULE_TAG: "manual"},
    op_tags={"dagster/concurrency_key": "oceansites"},
    metadata={
        "source": dg.MetadataValue.text("dods.ndbc.noaa.gov/thredds/fileServer/oceansites"),
        "network": dg.MetadataValue.text("oceansites"),
        "format": dg.MetadataValue.text("icechunk"),
        "license": dg.MetadataValue.text("free, unrestricted; per-file license kept"),
    },
)
def oceansites(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """One year of OceanSITES files."""
    provider = OceanSITESProvider()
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
