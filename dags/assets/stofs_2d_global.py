"""Dagster assets for the NOAA STOFS-2D-Global and ESTOFS-Global virtual reference stores.

One unpartitioned asset per product version (see
:data:`planetary_datasets.providers.virtualized.stofs_2d_global.VERSIONS`). A materialisation
resumes from the oldest last cycle of the version's groups and references every cycle up to
two days ago (closed versions: up to their last day), one commit per month of cycles, so an
interrupted run resumes and a rerun with nothing new is a cheap no-op. The data stays in
NOAA's bucket; the stores hold only chunk references.

Tagged manual (opt-in). Each version has its own concurrency key: two writers on one store
race.
"""

# No `from __future__ import annotations` here: Dagster validates the
# `context` parameter against the *unevaluated* annotation.

import datetime

import dagster as dg
from dagster import AssetExecutionContext

from dags.factory import SCHEDULE_TAG
from planetary_datasets.config import get_config
from planetary_datasets.providers.virtualized import stofs_2d_global


def _build_asset(version: stofs_2d_global.Version) -> dg.AssetsDefinition:
    @dg.asset(
        name=f"{version.name}_virtual",
        description=f"Virtual Icechunk store of NOAA {version.note}, referencing "
        f"{stofs_2d_global.CONTAINER}.",
        key_prefix=["marine"],
        compute_kind="virtualizarr",
        tags={SCHEDULE_TAG: "manual"},
        op_tags={"dagster/concurrency_key": f"stofs-{version.name}"},
    )
    def _asset(context: AssetExecutionContext) -> dg.MaterializeResult:
        today = datetime.datetime.now(datetime.timezone.utc).date()
        end = version.last or today - datetime.timedelta(days=2)
        store = get_config().store_path(version.store_prefix)
        context.log.info(f"{version.name}: referencing cycles up to {end} into {store}")
        totals = stofs_2d_global.run(version, None, end)
        return dg.MaterializeResult(
            metadata={
                "store": dg.MetadataValue.path(store),
                "cycles_appended": dg.MetadataValue.json(totals),
            }
        )

    return _asset


STOFS_2D_ASSETS = [_build_asset(v) for v in stofs_2d_global.VERSIONS]

__all__ = ["STOFS_2D_ASSETS"]
