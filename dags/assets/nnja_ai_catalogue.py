"""Dagster assets for the NNJA-AI Parquet row-group catalogues (``bkr/obs/nnja_ai_*_catalogue``).

One asset per NNJA-AI version, v1 and v2 (never one axis). A run lists ``gs://nnja-ai`` over the
last ``lookback_days`` days (or all of it with ``full_relist``, which is also what finds rewritten
or removed objects of older days), reads the footers of the objects the catalogue lacks, and
appends their row groups. Nothing in the bucket is copied. Manual: no schedule. See
:mod:`planetary_datasets.providers.virtualized.nnja_ai_catalogue`.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import datetime as dt

import dagster as dg

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.virtualized import nnja_ai_catalogue as catalogue


class NnjaRefreshConfig(dg.Config):
    """Run configuration of a catalogue refresh."""

    lookback_days: int = 14
    full_relist: bool = False
    workers: int = 8


def _refresh_asset(version: str):
    @dg.asset(
        name=f"nnja_ai_{version}_catalogue",
        key_prefix=["observation"],
        description=(
            f"Catalogue of the Brightband NNJA-AI {version} Parquet row groups in gs://nnja-ai "
            "(file, row group, byte extent, time/lat/lon/platform statistics, GCS generation), "
            f"stored at {catalogue.store_prefix(version)}; the data stays in place. CC BY 4.0, "
            "NOAA PSL NNJA, converted by Brightband."
        ),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
    def asset(context: dg.AssetExecutionContext, config: NnjaRefreshConfig) -> dg.MaterializeResult:
        end = dt.date.today()
        start = None if config.full_relist else end - dt.timedelta(days=config.lookback_days)
        reports = catalogue.refresh(
            version, start=start, end=None if config.full_relist else end, workers=config.workers
        )
        return dg.MaterializeResult(
            metadata={
                "objects_new": sum(r.new for r in reports),
                "objects_rewritten": sum(r.rewritten for r in reports),
                "objects_removed": sum(r.removed for r in reports),
                "row_groups_added": sum(r.row_groups for r in reports),
            }
        )

    return asset


nnja_ai_catalogue_assets = [_refresh_asset(version) for version in catalogue.VERSIONS]

__all__ = ["nnja_ai_catalogue_assets"]
