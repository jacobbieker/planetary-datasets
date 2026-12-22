"""Dagster asset for Climate TRACE asset-level monthly emissions.

One static partition per sector package; the work lives in
:mod:`planetary_datasets.providers.emissions.climate_trace`. A closed archive per release,
so materialised by hand (``manual``); a new release writes a new ``climate_trace_v<ver>``
store.
"""

# NOTE: no ``from __future__ import annotations`` (Dagster compares the context annotation).

import tempfile

import dagster as dg

from dags.factory import SCHEDULE_TAG

from planetary_datasets.providers.emissions import climate_trace as ct

CLIMATE_TRACE_PARTITIONS = dg.StaticPartitionsDefinition(list(ct.SECTORS))


@dg.asset(
    name="climate_trace",
    description=(
        "Climate TRACE asset-level monthly emissions (CO2e, 100-year GWP) per sector package, "
        "into bkr/obs/emissions/climate_trace_v<release>.icechunk, one group per "
        "sector/subsector. CC BY 4.0 with exceptions: rows from EPA FLIGHT / Israel PRTR / "
        "E-PRTR are dropped; country-level and ownership files are not read."
    ),
    key_prefix=["emissions"],
    compute_kind="python",
    partitions_def=CLIMATE_TRACE_PARTITIONS,
    tags={SCHEDULE_TAG: "manual"},
    metadata={
        "source": dg.MetadataValue.text("downloads.climatetrace.org"),
        "format": dg.MetadataValue.text("icechunk"),
    },
)
def climate_trace(context: dg.AssetExecutionContext) -> dg.Output[list]:
    """Write one sector package."""
    sector = context.partition_key
    with tempfile.TemporaryDirectory() as tmp:
        groups = ct.archive_sector(sector, ct.download(sector, tmp))
    return dg.Output(groups, metadata={"groups": dg.MetadataValue.json(groups)})
