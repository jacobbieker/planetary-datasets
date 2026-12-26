"""Dagster assets for the per-BM-unit Elexon stores: BOAV volumes and BOALF acceptance levels.

One monthly partition each from 2016-01; a month is written once it has ended and BOAV is published.
No credential is needed. Manual tag: the backfill is run by hand and the schedule left to the operator.
"""

# No `from __future__ import annotations`: Dagster inspects the asset's `context` annotation.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.grid.elexon import FIRST_MONTH
from planetary_datasets.providers.grid.elexon_units import ElexonBoalfProvider, ElexonBoavProvider

grid_elexon_units_assets = [
    make_provider_asset(
        provider,
        name=provider.name,
        freq="MS",
        memory_gb=3,
        partitions_def=dg.MonthlyPartitionsDefinition(start_date=FIRST_MONTH),
        description=description,
        kinds={"icechunk", "s3"},
    )
    for provider, description in (
        (ElexonBoavProvider, "Elexon BMRS accepted bid and offer volumes per BM unit (BOAV)"),
        (ElexonBoalfProvider, "Elexon BMRS bid-offer acceptance levels per BM unit (BOALF)"),
    )
]

__all__ = ["grid_elexon_units_assets"]
