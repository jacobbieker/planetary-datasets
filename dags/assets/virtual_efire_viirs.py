"""Dagster assets for the NOAA EFIRE-VIIRSI fire-mask reference stores.

One unpartitioned asset per satellite (NOAA-20, Suomi NPP, NOAA-21). A materialisation
references every settled UTC day the store does not hold yet, newest first, one commit per
day, so an interrupted run resumes and a rerun with nothing new is a cheap no-op. The data
stays in NOAA's NODD buckets; the stores hold only chunk references.

Tagged manual (opt-in): not part of any schedule. Each satellite has its own concurrency key,
because two writers on one store race. The run tag ``efire/max_days`` limits one run to that
many days.
"""

# No `from __future__ import annotations` here: Dagster validates the
# `context` parameter against the *unevaluated* annotation, so stringified
# annotations make it reject the asset.

from typing import Optional

import dagster as dg
from dagster import AssetExecutionContext

from dags.factory import SCHEDULE_TAG
from planetary_datasets.config import get_config
from planetary_datasets.providers.virtualized import efire_viirs


def _max_days(tags: dict) -> Optional[int]:
    value = (tags or {}).get("efire/max_days")
    return int(value) if value else None


def _build_asset(satellite: str) -> dg.AssetsDefinition:
    @dg.asset(
        name=f"efire_viirs_{satellite}",
        description=(
            f"Virtual Icechunk store of the NOAA Enterprise VIIRS I-band active-fire mask "
            f"({efire_viirs.SATELLITES[satellite]}) with per-pixel geolocation, referencing "
            f"s3://{efire_viirs.bucket(satellite)}."
        ),
        compute_kind="virtualizarr",
        tags={SCHEDULE_TAG: "manual"},
        op_tags={"dagster/concurrency_key": f"efire-viirs-{satellite}"},
    )
    def _asset(context: AssetExecutionContext) -> dg.MaterializeResult:
        config = get_config()
        max_days = _max_days(getattr(context.run, "tags", {}))
        store = config.store_path(efire_viirs.store_prefix(satellite))
        context.log.info(f"EFIRE-VIIRSI {satellite}: referencing missing days into {store}")
        written = efire_viirs.run(satellite, config, max_days=max_days)
        return dg.MaterializeResult(
            metadata={"store": dg.MetadataValue.path(store), "granules_written": written}
        )

    return _asset


efire_viirs_n20 = _build_asset("n20")
efire_viirs_snpp = _build_asset("snpp")
efire_viirs_n21 = _build_asset("n21")

all_assets = [efire_viirs_n20, efire_viirs_snpp, efire_viirs_n21]
