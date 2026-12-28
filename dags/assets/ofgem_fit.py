"""Dagster asset for the Ofgem Feed-in Tariff installation reports, aggregated.

One partition per quarter end; each report is its own group of ``bkr/obs/grid/ofgem_fit.icechunk``.
Quarters Ofgem has not published are skipped by the provider. Manual only.
"""

import dagster as dg
import pandas as pd

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.grid.ofgem_fit import OfgemFitProvider

QUARTER_ENDS = [f"{d:%Y-%m-%d}" for d in pd.date_range("2019-03-31", "2026-12-31", freq="QE")]

ofgem_fit_assets = [
    make_provider_asset(
        OfgemFitProvider,
        freq="1D",
        memory_gb=4,
        partitions_def=dg.StaticPartitionsDefinition(QUARTER_ENDS),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
]

__all__ = ["ofgem_fit_assets"]
