"""Dagster asset for the NASA Besselian elements of solar eclipses, 1901-2100.

One partition per 50-year block of ``bkr/obs/astronomy/solar_eclipse_besselian.icechunk``.
Blocks may be written in any order; afterwards sort the eclipse axis with the manual
``reorder_store`` asset (dags/assets/maintenance.py), ``store_prefix`` set to
``bkr/obs/astronomy/solar_eclipse_besselian.icechunk``. Manual only: the catalogue is fixed.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.astronomy.eclipse_besselian import (
    BLOCKS,
    SolarEclipseBesselianProvider,
)

solar_eclipse_besselian_assets = [
    make_provider_asset(
        SolarEclipseBesselianProvider,
        freq="1D",
        memory_gb=2,
        partitions_def=dg.StaticPartitionsDefinition([f"{year}-01-01" for year in BLOCKS]),
        tags={SCHEDULE_TAG: "manual"},
        kinds={"icechunk", "s3"},
    )
]

__all__ = ["solar_eclipse_besselian_assets"]
