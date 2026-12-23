"""Dagster assets for gridded GNSS total electron content maps.

* ``swpc-glotec``: NOAA SWPC keeps only ~590 days of GloTEC online, so this asset must run
  daily (each run takes the previous complete UTC day).
* ``igs-gim-tec``: IGS combined final global ionosphere maps; ~11 days latency, and the
  rapid fallback is only taken for days at least ``rapid_after_days`` (20) old. The newest
  partition is therefore 20 days back (``end_offset=-20``), so the daily schedule asks for a
  day whose final or rapid file exists. A day it misses is not retried; backfill it.

Neither needs a credential.
"""

import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.observations.gnss_tec import GloTECProvider, IGSGimProvider

swpc_glotec = make_provider_asset(
    GloTECProvider,
    name="swpc-glotec",
    freq="1D",
    memory_gb=4,
    partitions_def=dg.DailyPartitionsDefinition(start_date="2025-05-12"),
    description="NOAA SWPC GloTEC global TEC, 10-minute maps",
    kinds={"icechunk", "s3"},
)

igs_gim_tec = make_provider_asset(
    IGSGimProvider,
    name="igs-gim-tec",
    freq="1D",
    memory_gb=4,
    partitions_def=dg.DailyPartitionsDefinition(start_date="1998-01-01", end_offset=-IGSGimProvider.rapid_after_days),
    description="IGS combined final global ionosphere maps (TEC)",
    kinds={"icechunk", "s3"},
)

__all__ = ["swpc_glotec", "igs_gim_tec"]
