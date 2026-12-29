"""Dagster assets for the JPSS CrIS full-spectral-resolution SDR reference stores.

One unpartitioned asset per satellite (NOAA-20, Suomi NPP, NOAA-21). A materialisation
references every settled UTC day the store does not hold yet, oldest first, one commit per
day, so an interrupted run resumes and a rerun with nothing new is a cheap no-op. The
radiances stay in NOAA's NODD buckets; the stores hold only chunk references.

Tagged manual (opt-in): not part of any schedule. Each satellite has its own concurrency key,
because two writers on one store race. The run tag ``cris_fsr/max_days`` limits one run to that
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
from planetary_datasets.providers.virtualized import cris_fsr


def _max_days(tags: dict) -> Optional[int]:
    value = (tags or {}).get("cris_fsr/max_days")
    return int(value) if value else None


def _build_asset(satellite: str) -> dg.AssetsDefinition:
    @dg.asset(
        name=f"jpss_cris_fsr_{satellite}",
        description=(
            f"Virtual Icechunk store of the JPSS CrIS full-spectral-resolution SDR radiances "
            f"and geolocation ({cris_fsr.SATELLITES[satellite][0]}), referencing "
            f"s3://{cris_fsr.bucket(satellite)}."
        ),
        compute_kind="virtualizarr",
        tags={SCHEDULE_TAG: "manual"},
        op_tags={"dagster/concurrency_key": f"cris-fsr-{satellite}"},
    )
    def _asset(context: AssetExecutionContext) -> dg.MaterializeResult:
        config = get_config()
        max_days = _max_days(getattr(context.run, "tags", {}))
        store = config.store_path(cris_fsr.store_prefix(satellite))
        context.log.info(f"CrIS FSR {satellite}: referencing missing days into {store}")
        written = cris_fsr.run(satellite, config, max_days=max_days)
        return dg.MaterializeResult(
            metadata={"store": dg.MetadataValue.path(store), "granules_written": written}
        )

    return _asset


jpss_cris_fsr_n20 = _build_asset("n20")
jpss_cris_fsr_snpp = _build_asset("snpp")
jpss_cris_fsr_n21 = _build_asset("n21")

all_assets = [jpss_cris_fsr_n20, jpss_cris_fsr_snpp, jpss_cris_fsr_n21]
