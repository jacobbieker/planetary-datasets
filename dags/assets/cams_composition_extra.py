"""Dagster asset for the CAMS composition fields no other store holds.

The store, ``bkr/cams/cams_global_composition_extra.icechunk``, is written by the
``cams_composition_extra`` box lane (``_backfill_lanes.py``); one writer per store, so
these assets are manual, for re-running a single day by hand while the lane is stopped
(``cams_composition_extra_ml`` writes the model-level store).
"""

# NOTE: no ``from __future__ import annotations`` (Dagster inspects the context annotation).

import dagster as dg

from dags.assets.cams import _COMMON_TAGS, _run
from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.cams_composition_extra import CAMSCompositionExtraProvider
from planetary_datasets.providers.cams_composition_extra_ml import (
    CAMSCompositionExtraMLProvider,
)

DAILY = dg.DailyPartitionsDefinition(start_date="2015-01-01", end_offset=-1)


@dg.asset(
    name="cams_global_composition_extra",
    description=(
        "CAMS global aerosol and reactive-gas fields not in cams_analysis_and_forecast "
        "(PM, burdens, aerosol budget, 70 total columns, species mixing ratios on pressure "
        "levels and the lowest model level), 3-hourly, one UTC day per partition."
    ),
    key_prefix=["air"],
    compute_kind="python",
    partitions_def=DAILY,
    metadata={
        "source": dg.MetadataValue.text("copernicus-ads"),
        "model": dg.MetadataValue.text("cams"),
        "area": dg.MetadataValue.text("global"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    tags={**_COMMON_TAGS, "dagster/max_runtime": str(60 * 60 * 12), SCHEDULE_TAG: "manual"},
)
def cams_global_composition_extra_asset(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Ingest one UTC day of the CAMS composition fields no other store holds."""
    return _run(CAMSCompositionExtraProvider(), context)


@dg.asset(
    name="cams_global_composition_extra_ml",
    description=(
        "The cams_global_composition_extra species on all 137 model levels, with the hybrid "
        "coefficients, 3-hourly, one UTC day per partition."
    ),
    key_prefix=["air"],
    compute_kind="python",
    partitions_def=dg.DailyPartitionsDefinition(start_date="2019-07-09", end_offset=-1),
    metadata={
        "source": dg.MetadataValue.text("copernicus-ads"),
        "model": dg.MetadataValue.text("cams"),
        "area": dg.MetadataValue.text("global"),
        "format": dg.MetadataValue.text("icechunk"),
    },
    tags={**_COMMON_TAGS, "dagster/max_runtime": str(60 * 60 * 12), SCHEDULE_TAG: "manual"},
)
def cams_global_composition_extra_ml_asset(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """Ingest one UTC day of the composition-extra species on model levels."""
    return _run(CAMSCompositionExtraMLProvider(), context)
