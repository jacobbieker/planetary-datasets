"""Dagster asset for IMOS ocean glider deployments (ANFOG, delayed mode).

One month of deployment starts per partition: every quality-controlled glider mission
file whose deployment began that month, read from the public AODN bucket
``s3://imos-data`` and split into profiles. A month is closed once it has settled; until
then running it again adds missions published since. The work lives in
:mod:`planetary_datasets.providers.observations.imos_gliders`.
"""

# No `from __future__ import annotations` here: Dagster validates the `context` parameter
# against the *unevaluated* annotation, so stringified annotations make it reject the asset.

import datetime as dt

import dagster as dg
import pandas as pd

from dags.factory import MEMORY_CLASS_TAG, MEMORY_GB_TAG, SCHEDULE_TAG, memory_class_for
from planetary_datasets.providers.observations import imos_gliders

#: A batch of about 3 million samples (~40 columns), with the reader's working set.
MEMORY_GB = 8

MONTHLY_IMOS_GLIDERS = dg.MonthlyPartitionsDefinition(start_date=f"{imos_gliders.FIRST_MONTH}-01")

MEMORY_TAGS = {MEMORY_CLASS_TAG: memory_class_for(MEMORY_GB), MEMORY_GB_TAG: str(MEMORY_GB)}


@dg.asset(
    name="imos_gliders",
    description=(
        "IMOS ANFOG ocean glider missions (Slocum and Seaglider, delayed-mode FV01) from "
        "AODN (s3://imos-data), split into profiles: temperature, salinity, pressure, "
        "oxygen, chlorophyll, CDOM, backscatter, irradiance, ... with their IMOS QC flags, "
        "in a ragged store with profile, level, deployment and day dimensions; a month of "
        "deployment starts per partition. CC BY 4.0 with the IMOS acknowledgement. Load "
        "with planetary_datasets.providers.observations.imos_gliders.open_imos_gliders."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=MONTHLY_IMOS_GLIDERS,
    # One writer: profile, level and day rows carry absolute row numbers.
    op_tags={"dagster/concurrency_key": "imos_gliders", **MEMORY_TAGS},
    metadata={
        "source": dg.MetadataValue.text(imos_gliders.BUCKET_ROOT),
        "network": dg.MetadataValue.text("imos"),
        "format": dg.MetadataValue.text("icechunk"),
        "terms": dg.MetadataValue.text("CC BY 4.0; acknowledge IMOS"),
    },
    # Missions are published months after they start: backfilled by hand or by a lane.
    tags={SCHEDULE_TAG: "manual", **MEMORY_TAGS},
)
def imos_gliders_asset(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one month of glider deployments."""
    provider = imos_gliders.ImosGlidersProvider()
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
