"""Dagster assets for the Marktstammdatenregister unit registers (``bkr/obs/energy/mastr_*``).

Monthly partitions from 2023-04 (first quarterly export). Each partition streams one export
(the quarterly Stichtag export dated in that month, or the current daily export for the current
month) out of the remote zip; a month without an export is a no-op. dl-de/by-2.0. Solar is
large (about 1 GB transferred and 22 GB of XML parsed per snapshot): 16 GB memory.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.assets.mastr import (
    MaStRSolarProvider,
    MaStRStorageProvider,
    MaStRWindProvider,
)


def _partitions() -> dg.MonthlyPartitionsDefinition:
    return dg.MonthlyPartitionsDefinition(start_date="2023-04-01", end_offset=1)


mastr_wind_asset = make_provider_asset(
    MaStRWindProvider,
    freq="MS",
    memory_gb=4,
    partitions_def=_partitions(),
    description="Marktstammdatenregister wind turbines, dated snapshots (dl-de/by-2.0)",
    kinds={"icechunk", "s3"},
)
mastr_solar_asset = make_provider_asset(
    MaStRSolarProvider,
    freq="MS",
    memory_gb=16,
    partitions_def=_partitions(),
    description="Marktstammdatenregister PV units incl. rooftop, dated snapshots (dl-de/by-2.0)",
    kinds={"icechunk", "s3"},
)
mastr_storage_asset = make_provider_asset(
    MaStRStorageProvider,
    freq="MS",
    memory_gb=8,
    partitions_def=_partitions(),
    description="Marktstammdatenregister electricity storage units, dated snapshots (dl-de/by-2.0)",
    kinds={"icechunk", "s3"},
)

__all__ = ["mastr_wind_asset", "mastr_solar_asset", "mastr_storage_asset"]
