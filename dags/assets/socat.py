"""Dagster asset for SOCAT, the Surface Ocean CO2 Atlas.

SOCAT is a fixed annual release (one 1.4 GB zip), so the asset is tagged manual and is
backfilled once by hand: one partition per calendar year of measurements. The first
partition run downloads the release and parses it into a cache under the data directory;
every later partition reads its year from that cache. The work lives in
:mod:`planetary_datasets.providers.observations.socat`.
"""

# No `from __future__ import annotations` here: Dagster validates the `context` parameter
# against the *unevaluated* annotation, so stringified annotations make it reject the asset.

import datetime as dt

import dagster as dg
import pandas as pd

from dags.factory import MEMORY_CLASS_TAG, MEMORY_GB_TAG, SCHEDULE_TAG, memory_class_for
from planetary_datasets.providers.observations import socat

#: Peak memory of the largest year, with room for the cache build of the first run.
MEMORY_GB = 8

YEARLY_SOCAT = dg.TimeWindowPartitionsDefinition(
    start=f"{socat.FIRST_YEAR}",
    end=f"{socat.LAST_YEAR + 1}",
    cron_schedule="0 0 1 1 *",
    fmt="%Y",
    # The release reaches into early 2026, a year still in progress; without the offset
    # its partition would only appear once the year is over.
    end_offset=1,
)

MEMORY_TAGS = {MEMORY_CLASS_TAG: memory_class_for(MEMORY_GB), MEMORY_GB_TAG: str(MEMORY_GB)}


@dg.asset(
    name="socat",
    description=(
        f"SOCAT {socat.VERSION} surface-ocean fCO2 measurements (with SST, salinity, "
        "pressures, xCO2/pCO2/fCO2 and the recomputed fCO2 with its WOCE flag) from ships, "
        "moorings and drifters, 1957 onwards, copied from the annual release into one "
        "ragged store with observation, cruise and day dimensions, a calendar year per "
        "partition. CC BY 4.0. Load with "
        "planetary_datasets.providers.observations.socat.open_socat."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=YEARLY_SOCAT,
    op_tags={"dagster/concurrency_key": "socat", **MEMORY_TAGS},
    metadata={
        "source": dg.MetadataValue.text(socat.ARCHIVE_URL),
        "network": dg.MetadataValue.text("socat"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    # A fixed release: backfilled once by hand, never on a timer.
    tags={SCHEDULE_TAG: "manual", **MEMORY_TAGS},
)
def socat_fco2(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one year of the release."""
    provider = socat.SocatProvider()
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
