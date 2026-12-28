"""Dagster asset for WorldPop R2024B yearly population.

Store: ``bkr/obs/demographics/worldpop_r2024b.icechunk``. Yearly partitions 2015-2030; each
downloads ~280 MB and writes one global 1 km year. Manual and opt-in: the constrained
mosaic may be an ODbL derivative, so the provider needs ``accept_odbl=True``, which this
asset sets only for an explicit materialisation.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.demographics.worldpop import WorldPopR2024BProvider

worldpop_r2024b_asset = make_provider_asset(
    WorldPopR2024BProvider,
    freq="YS",
    memory_gb=12,
    partitions_def=dg.YearlyPartitionsDefinition(start_date="2015-01-01", end_date="2031-01-01"),
    provider_kwargs={"accept_odbl": True},
    tags={SCHEDULE_TAG: "manual"},
    description="WorldPop R2024B constrained UN-adjusted population counts, 1 km, 2015-2030",
    kinds={"icechunk", "s3"},
)

__all__ = ["worldpop_r2024b_asset"]
