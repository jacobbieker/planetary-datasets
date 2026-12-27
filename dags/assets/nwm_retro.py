"""Dagster assets for the virtual references over the NWM v3.0 CONUS retrospective.

One unpartitioned asset per product (a group of ``bkr/obs/hydrology/nwm_retro_v3.icechunk``);
the archive is closed, so they are manual.
"""

# NOTE: no ``from __future__ import annotations``; Dagster reads the raw annotations.

import dagster as dg

from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.virtualized.nwm_retro import PRODUCTS, START, NwmRetroProvider


def _asset(product: str) -> dg.AssetsDefinition:
    @dg.asset(
        name=f"nwm_retro_v3_{product}",
        description=f"NWM v3.0 CONUS retrospective {product} as virtual references",
        key_prefix=["hydrology"],
        compute_kind="virtualizarr",
        tags={SCHEDULE_TAG: "manual"},
    )
    def _materialise() -> dg.Output[bool]:
        written = NwmRetroProvider(product).run_partition(START)
        return dg.Output(value=written)

    return _materialise


nwm_retro_assets = [_asset(product) for product in PRODUCTS]

__all__ = ["nwm_retro_assets"]
