"""Dagster asset for the EU ETS installation-year table (``bkr/obs/emissions/eu_ets.icechunk``).

Monthly partitions from 2026-06 (first package version); a month without a package version is a
no-op. Tagged manual: package versions are irregular (the Zenodo record is versioned), run a
partition after a new version appears. CC BY 4.0 compilation, see the provider docstring.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.assets.eu_ets import EUETSProvider

eu_ets_asset = make_provider_asset(
    EUETSProvider,
    freq="MS",
    memory_gb=4,
    partitions_def=dg.MonthlyPartitionsDefinition(start_date="2026-06-01", end_offset=1),
    tags={SCHEDULE_TAG: "manual"},
    description="EU ETS installations and annual verified emissions (EUTL, CC BY 4.0 compilation)",
    kinds={"icechunk", "s3"},
)

__all__ = ["eu_ets_asset"]
