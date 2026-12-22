"""Dagster asset for the NESO TEC, embedded and interconnector registers.

Store: ``bkr/obs/grid/neso_tec_register.icechunk``. NESO replaces the register files about
twice a week and keeps no archive, so the daily partition writes a snapshot only when a file
dated that day is published; other days write nothing. The daily schedule runs the previous
day's partition. No credential is needed.
"""

# No `from __future__ import annotations`: Dagster inspects the context annotation.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.grid.neso_tec_register import FIRST_DAY, NesoTecRegisterProvider

neso_tec_register_asset = make_provider_asset(
    NesoTecRegisterProvider,
    freq="1D",
    memory_gb=2,
    partitions_def=dg.DailyPartitionsDefinition(start_date=FIRST_DAY),
    description="NESO TEC, embedded and interconnector register snapshots (NESO Open Data Licence)",
    kinds={"icechunk", "s3"},
)

__all__ = ["neso_tec_register_asset"]
