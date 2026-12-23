"""Dagster assets for NESO ancillary auction results and balancing (BSUoS) costs.

Monthly partitions; a month is retried until its source holds the whole month. No credential
is needed. Manual tag: backfills are run by hand and the schedule left to the operator.
"""

# No `from __future__ import annotations`: Dagster inspects the asset's `context` annotation.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.grid.neso_ancillary import (
    FIRST_ANCILLARY_MONTH,
    FIRST_COSTS_MONTH,
    NesoAncillaryProvider,
    NesoBmCostsProvider,
)

grid_neso_ancillary_assets = [
    make_provider_asset(
        provider,
        name=provider.name,
        freq="MS",
        memory_gb=3,
        partitions_def=dg.MonthlyPartitionsDefinition(start_date=first),
        description=description,
        kinds={"icechunk", "s3"},
    )
    for provider, first, description in (
        (NesoAncillaryProvider, FIRST_ANCILLARY_MONTH, "NESO DC/DM/DR/BR/QR/SR auction results"),
        (NesoBmCostsProvider, FIRST_COSTS_MONTH, "NESO balancing costs, volumes and BSUoS"),
    )
]

__all__ = ["grid_neso_ancillary_assets"]
