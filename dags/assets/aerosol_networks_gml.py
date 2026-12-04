"""Dagster asset for the NOAA GML in-situ aerosol network.

One partition per calendar year, every station. A year's quality-assured files appear
station by station some months after it ends, so the newest year is run again monthly:
a run writes only the files the store lacks and is a no-op otherwise. See
:mod:`planetary_datasets.providers.observations.gml_aerosol` for the store layout.
"""

# NOTE: no ``from __future__ import annotations`` here. Dagster compares the *string* of
# the ``context`` annotation against the class and rejects the dotted
# ``dg.AssetExecutionContext`` form once annotations are lazily evaluated.

import datetime as dt

import dagster as dg
import pandas as pd

from planetary_datasets.providers.observations.gml_aerosol import (
    BASE_URL,
    FIRST_YEAR,
    GMLAerosolProvider,
)

YEARLY_GML_AEROSOL = dg.TimeWindowPartitionsDefinition(
    start=f"{FIRST_YEAR}-01-01",
    cron_schedule="0 0 1 1 *",
    fmt="%Y-%m-%d",
    end_offset=0,
)
#: One writer of the store at a time, and polite to gml.noaa.gov.
GML_TAGS = {"dagster/concurrency_key": "gml-aerosol"}


@dg.asset(
    name="gml_aerosol",
    description=(
        "NOAA GML in-situ aerosol network (BRW, MLO, SMO, SPO, SUM, THD, BND, BOS): "
        "hourly level-2 light scattering, backscattering and absorption coefficients and "
        "particle number concentration, one year per partition, as one ragged store with "
        "observation, file and day dimensions. Public domain. Load with "
        "planetary_datasets.providers.observations.gml_aerosol.open_gml_aerosol."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=YEARLY_GML_AEROSOL,
    op_tags=GML_TAGS,
    metadata={
        "source": dg.MetadataValue.url(f"{BASE_URL}/"),
        "network": dg.MetadataValue.text("noaa-gml-aerosol"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    automation_condition=dg.AutomationCondition.on_cron("0 6 1 * *"),
)
def gml_aerosol(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Write the partition's year: the files the store does not have yet."""
    it = pd.Timestamp(context.partition_time_window.start).tz_localize(None)
    provider = GMLAerosolProvider()
    started = dt.datetime.now(tz=dt.timezone.utc)
    written = provider.run_partition(it)
    elapsed = dt.datetime.now(tz=dt.timezone.utc) - started
    return dg.Output(
        value=written,
        metadata={
            "year": dg.MetadataValue.int(it.year),
            "written": dg.MetadataValue.bool(written),
            "store": dg.MetadataValue.text(provider.store_path),
            "elapsed_minutes": dg.MetadataValue.float(elapsed / dt.timedelta(minutes=1)),
        },
    )
