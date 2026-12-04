"""Dagster asset for GLODAP, the Global Ocean Data Analysis Project bottle data.

GLODAPv2.2023 is a fixed release (one 110 MB zipped CSV), so the asset is tagged manual
and is backfilled once by hand: one partition per calendar year of samples. The first
partition run downloads the merged master file and parses it into a cache under the data
directory; every later partition reads its year from that cache. The work lives in
:mod:`planetary_datasets.providers.observations.glodap`.
"""

# No `from __future__ import annotations` here: Dagster validates the `context` parameter
# against the *unevaluated* annotation, so stringified annotations make it reject the asset.

import datetime as dt

import dagster as dg
import pandas as pd

from dags.factory import MEMORY_CLASS_TAG, MEMORY_GB_TAG, SCHEDULE_TAG, memory_class_for
from planetary_datasets.providers.observations import glodap

#: Peak memory of the cache build, which holds the cruise keys of every sample.
MEMORY_GB = 8

YEARLY_GLODAP = dg.TimeWindowPartitionsDefinition(
    start=f"{glodap.FIRST_YEAR}",
    end=f"{glodap.LAST_YEAR + 1}",
    cron_schedule="0 0 1 1 *",
    fmt="%Y",
)

MEMORY_TAGS = {MEMORY_CLASS_TAG: memory_class_for(MEMORY_GB), MEMORY_GB_TAG: str(MEMORY_GB)}


@dg.asset(
    name="glodap",
    description=(
        f"GLODAP{glodap.VERSION} interior-ocean bottle data (T, S, O2, nutrients, DIC, "
        "alkalinity, pH, CFCs, SF6, isotopes, with WOCE and secondary-QC flags) from 1,108 "
        "cruises, 1972-2021, copied from the merged master file into one ragged store with "
        "observation, cruise and day dimensions, a calendar year per partition. CC BY 4.0. "
        "Load with planetary_datasets.providers.observations.glodap.open_glodap."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=YEARLY_GLODAP,
    op_tags={"dagster/concurrency_key": "glodap", **MEMORY_TAGS},
    metadata={
        "source": dg.MetadataValue.text(glodap.ARCHIVE_URL),
        "network": dg.MetadataValue.text("glodap"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    # A fixed release: backfilled once by hand, never on a timer.
    tags={SCHEDULE_TAG: "manual", **MEMORY_TAGS},
)
def glodap_bottles(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one year of the release."""
    provider = glodap.GlodapProvider()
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
