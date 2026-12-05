"""Dagster asset for IMOS moored time series (ANMN and the Deep Water Moorings).

One month of deployment starts per partition: every quality-controlled instrument file
whose deployment began that month, read from the public AODN bucket ``s3://imos-data``.
Files arrive months to years after a deployment starts, so a month is only closed once it
has settled; until then running it again adds the files that have appeared since. The
work lives in :mod:`planetary_datasets.providers.observations.imos_moorings`.
"""

# No `from __future__ import annotations` here: Dagster validates the `context` parameter
# against the *unevaluated* annotation, so stringified annotations make it reject the asset.

import datetime as dt

import dagster as dg
import pandas as pd

from dags.factory import MEMORY_CLASS_TAG, MEMORY_GB_TAG, SCHEDULE_TAG, memory_class_for
from planetary_datasets.providers.observations import imos_moorings

#: A batch of about 2 million rows of a wide month, with the reader's working set.
MEMORY_GB = 8

MONTHLY_IMOS_MOORINGS = dg.MonthlyPartitionsDefinition(start_date=f"{imos_moorings.FIRST_MONTH}-01")

MEMORY_TAGS = {MEMORY_CLASS_TAG: memory_class_for(MEMORY_GB), MEMORY_GB_TAG: str(MEMORY_GB)}


@dg.asset(
    name="imos_moorings",
    description=(
        "IMOS moored time series from AODN (s3://imos-data): the quality-controlled FV01 "
        "files of the Australian National Mooring Network (temperature, CTD, "
        "biogeochemical, single-point current and wave records) and of the Deep Water "
        "Moorings (SOTS and the Deep Water Arrays), every sample with its IMOS QC flags, "
        "into one ragged store with observation, series (one per instrument file) and "
        "day dimensions; a month of deployment starts per partition. CC BY 4.0 with the "
        "IMOS acknowledgement. Load with "
        "planetary_datasets.providers.observations.imos_moorings.open_imos_moorings."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=MONTHLY_IMOS_MOORINGS,
    # One writer: series and day rows carry absolute row numbers taken from the store.
    op_tags={"dagster/concurrency_key": "imos_moorings", **MEMORY_TAGS},
    metadata={
        "source": dg.MetadataValue.text(imos_moorings.BUCKET_ROOT),
        "network": dg.MetadataValue.text("imos"),
        "format": dg.MetadataValue.text("icechunk"),
        "terms": dg.MetadataValue.text("CC BY 4.0; acknowledge IMOS"),
    },
    # A deployment's files appear a year or more after it starts, so the newest month is
    # nearly always empty: backfilled by hand or by a lane rather than on a timer.
    tags={SCHEDULE_TAG: "manual", **MEMORY_TAGS},
)
def imos_moorings_asset(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one month of mooring deployments."""
    provider = imos_moorings.ImosMooringsProvider()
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
