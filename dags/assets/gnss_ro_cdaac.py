"""Dagster asset appending UCAR CDAAC radio-occultation profiles to the ``gnss_ro_v2`` store.

One daily partition from 2025-07-30, the day after the AWS archive behind
:mod:`dags.assets.gnss_ro` stops. All the work is in
:class:`~planetary_datasets.providers.observations.gnss_ro_cdaac.GnssRoCdaacProvider`.
"""

import dagster as dg

from dags.factory import SCHEDULE_TAG, make_provider_asset
from planetary_datasets.providers.observations.gnss_ro_cdaac import START, GnssRoCdaacProvider

gnss_ro_cdaac_asset = make_provider_asset(
    GnssRoCdaacProvider,
    name="gnss-ro-cdaac",
    freq="1D",
    memory_gb=8,
    partitions_def=dg.DailyPartitionsDefinition(start_date=f"{START:%Y-%m-%d}"),
    tags={SCHEDULE_TAG: "manual"},
    description="COSMIC-2, PlanetiQ and Metop radio-occultation profiles from UCAR CDAAC",
    kinds={"icechunk", "https"},
)

__all__ = ["gnss_ro_cdaac_asset"]
