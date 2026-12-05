"""Dagster asset for the IMPROVE aerosol network (PM2.5 speciation).

One calendar year per partition, from FED's pre-generated yearly files; the work lives in
:mod:`planetary_datasets.providers.observations.improve`.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.observations import improve

YEARLY_IMPROVE = dg.TimeWindowPartitionsDefinition(
    start=f"{improve.FIRST_YEAR}",
    cron_schedule="0 0 1 1 *",
    fmt="%Y",
)


@dg.asset(
    name="improve_aerosol",
    description=(
        "IMPROVE 24 h aerosol samples (PM2.5/PM10 mass, ions, OC/EC, XRF elements, derived "
        "species, optical and flow parameters) at ~160 US sites, every third day since "
        "1988, from FED's yearly IMPAER files, one calendar year per partition, in one "
        "ragged store with observation, series and day dimensions. Values, uncertainties, "
        "MDLs and the FED/UC Davis flags are kept as published. Load with "
        "planetary_datasets.providers.observations.improve.open_improve."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=YEARLY_IMPROVE,
    op_tags={"dagster/concurrency_key": "observation-http"},
    metadata={
        "source": dg.MetadataValue.text(improve.LISTING_URL),
        "network": dg.MetadataValue.text("improve"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    # A year's file is published seven to eight months after it ends, so a cron at the
    # year's end would find nothing; the archive is backfilled by hand or by a lane.
    tags={SCHEDULE_TAG: "manual"},
)
def improve_aerosol(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write one year of IMPROVE samples."""
    it = pd.Timestamp(context.partition_time_window.start).tz_localize(None)
    provider = improve.ImproveProvider()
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
