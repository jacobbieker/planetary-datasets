"""Dagster assets for the NOAA STOFS-3D-Atlantic virtual reference stores.

One unpartitioned asset for the open-ended product version only (forward-only: closed versions
have no scheduled asset and are not backfilled; their code stays for manual runs). A
materialisation resumes from the oldest last cycle of each kind and references every cycle up to
two days ago, one commit per month of cycles. The first run on an empty store starts two days
back, so an interrupted run resumes and a rerun with nothing new is a cheap no-op. The data stays in NOAA's
bucket; the stores hold only chunk references.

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
from planetary_datasets.providers.virtualized import stofs_3d_atlantic


def _build_asset(version: stofs_3d_atlantic.Version) -> dg.AssetsDefinition:
    @dg.asset(
        name=f"{version.name}_virtual",
        description=f"Virtual Icechunk store of NOAA {version.model}, referencing "
        f"{stofs_3d_atlantic.CONTAINER}.",
        key_prefix=["marine"],
        compute_kind="virtualizarr",
        tags={SCHEDULE_TAG: "manual"},
        op_tags={"dagster/concurrency_key": f"stofs3d-{version.name}"},
    )
    def _asset(context: AssetExecutionContext) -> dg.MaterializeResult:
        today = datetime.datetime.now(datetime.timezone.utc).date()
        end = version.last or today - datetime.timedelta(days=2)
        store = get_config().store_path(version.store_prefix)
        context.log.info(f"{version.name}: referencing cycles up to {end} into {store}")
        totals = stofs_3d_atlantic.run(version, None, end, first_start=end)
        return dg.MaterializeResult(
            metadata={
                "store": dg.MetadataValue.path(store),
                "cycles_appended": dg.MetadataValue.json(totals),
            }
        )

    return _asset


STOFS_3D_ATLANTIC_ASSETS = [_build_asset(v) for v in stofs_3d_atlantic.VERSIONS if v.last is None]

__all__ = ["STOFS_3D_ATLANTIC_ASSETS"]
