"""Dagster assets for CAISO day-ahead, 15-minute and 5-minute LMPs (OASIS, no key).

OASIS keeps about three years; ``FIRST_DAY`` is the start of that window. Requests are serial
at 6 s apart, so a day is slow but cheap; the three stores share one pool so they never overlap.
"""

# No `from __future__ import annotations`: Dagster inspects the asset's `context` annotation.
import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.grid.caiso_lmp import (
    FIRST_DAY,
    CaisoLmpDamProvider,
    CaisoLmpRtmProvider,
    CaisoLmpRtpdProvider,
)

grid_caiso_lmp_assets = [
    make_provider_asset(
        provider,
        freq="1D",
        memory_gb=2,
        pool="caiso-oasis",
        partitions_def=dg.DailyPartitionsDefinition(start_date=FIRST_DAY),
        description=description,
        kinds={"icechunk", "s3"},
    )
    for provider, description in (
        (CaisoLmpDamProvider, "CAISO day-ahead LMP, hourly (OASIS PRC_LMP DAM)"),
        (CaisoLmpRtpdProvider, "CAISO 15-minute real-time pre-dispatch LMP (OASIS PRC_RTPD_LMP)"),
        (CaisoLmpRtmProvider, "CAISO 5-minute real-time LMP (OASIS PRC_INTVL_LMP RTM)"),
    )
]

__all__ = ["grid_caiso_lmp_assets"]
