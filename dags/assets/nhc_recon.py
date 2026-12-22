"""Dagster assets for NHC tropical-cyclone aircraft reconnaissance.

One month per partition from January 2005, closed months only: ``nhc_recon_hdob``
(High Density Observations), ``nhc_recon_vdm`` (Vortex Data Messages) and
``nhc_recon_dropsonde`` (dropsonde profiles). Aircraft and mission identifiers are hashed
at ingest under ``AIRCRAFT_ID_SALT``, which must be set (to the same value) on every host
that writes these stores. See :mod:`planetary_datasets.providers.observations.nhc_recon`.
"""

# No `from __future__ import annotations` here: Dagster inspects the asset function's
# `context` annotation, and a stringified one is rejected.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.observations.nhc_recon import (
    FIRST_YEAR,
    DropsondeProvider,
    HDOBProvider,
    VDMProvider,
)

PARTITIONS = dg.MonthlyPartitionsDefinition(start_date=f"{FIRST_YEAR}-01-01")

_assets = [
    make_provider_asset(
        provider,
        name=provider.name,
        freq="MS",
        memory_gb=2,
        partitions_def=PARTITIONS,
        description=description,
        tags={"dagster/concurrency_key": "nhc-archive"},
        kinds={"icechunk", "s3"},
    )
    for provider, description in (
        (
            HDOBProvider,
            "NHC reconnaissance HDOB flight-level and SFMR data, one month per partition",
        ),
        (VDMProvider, "NHC reconnaissance Vortex Data Messages, one month per partition"),
        (DropsondeProvider, "NHC reconnaissance dropsonde profiles, one month per partition"),
    )
]
nhc_recon_hdob, nhc_recon_vdm, nhc_recon_dropsonde = _assets

__all__ = ["nhc_recon_dropsonde", "nhc_recon_hdob", "nhc_recon_vdm"]
