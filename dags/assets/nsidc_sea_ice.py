"""Dagster assets for the NOAA/NSIDC passive-microwave sea-ice concentration CDR.

One daily partition per hemisphere; all the work is in
:class:`~planetary_datasets.providers.nsidc_sea_ice.NsidcSeaIceProvider`. The near-real-time
extension lags a few days, so the schedule's later runs fill days an earlier one found empty.
"""

import dagster as dg

from dags.factory import make_provider_asset
from planetary_datasets.providers.nsidc_sea_ice import (
    START,
    NsidcSeaIceProvider,
    NsidcSeaIceSouthProvider,
)

_PARTITIONS = dg.DailyPartitionsDefinition(start_date=f"{START:%Y-%m-%d}")

nsidc_sea_ice_assets = [
    make_provider_asset(
        provider,
        name=name,
        freq="1D",
        memory_gb=4,
        partitions_def=_PARTITIONS,
        description=f"NOAA/NSIDC daily sea-ice concentration CDR + NRT, {hemi} hemisphere",
        kinds={"icechunk", "s3"},
    )
    for provider, name, hemi in (
        (NsidcSeaIceProvider, "nsidc-sea-ice-conc-nh", "northern"),
        (NsidcSeaIceSouthProvider, "nsidc-sea-ice-conc-sh", "southern"),
    )
]

__all__ = ["nsidc_sea_ice_assets"]
