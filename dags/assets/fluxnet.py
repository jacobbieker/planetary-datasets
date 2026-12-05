"""Dagster asset for the FLUXNET (2025 release) eddy-covariance store.

The site zips are downloaded by hand with the FLUXNET Shuttle into ``<data_dir>/fluxnet``
and parsed once into a local cache; each partition then writes one UTC year of every
site, half-hourly and daily. See :mod:`planetary_datasets.providers.observations.fluxnet`.
"""

# NOTE: no ``from __future__ import annotations`` here; see dags/assets/surface_obs.py.

import dagster as dg

from dags.assets.surface_obs import _metadata, _run
from dags.factory import SCHEDULE_TAG
from planetary_datasets.providers.observations.fluxnet import (
    FIRST_YEAR,
    LAST_YEAR,
    FluxnetProvider,
)

# A fixed release: one partition per UTC year any site covers. The release runs into the
# current year (CH-Dav, FI-Hyy to 2026), so that year is a partition before it ends.
YEARLY_FLUXNET = dg.TimeWindowPartitionsDefinition(
    start=f"{FIRST_YEAR}",
    end=f"{LAST_YEAR + 1}",
    cron_schedule="0 0 1 1 *",
    fmt="%Y",
    end_offset=1,
)

# One writer: years are appended in time order, and every year reads the same cache.
FLUXNET_TAGS = {"dagster/concurrency_key": "fluxnet"}


@dg.asset(
    name="fluxnet",
    description=(
        "FLUXNET 2025 release (ONEFlux v1.3) eddy-covariance fluxes and meteorology from "
        "every site zip of the FLUXNET Shuttle: all FLUXMET columns with their QC flags, "
        "half-hourly/hourly (group hh) and daily (group dd), times in UTC, in one ragged "
        "store with observation, site and day dimensions, a UTC year per partition "
        "(written in time order). The ERA5 downscaled files are not included. CC-BY-4.0 "
        "with per-site citation. Load with "
        "planetary_datasets.providers.observations.fluxnet.open_fluxnet."
    ),
    key_prefix=["observation"],
    compute_kind="python",
    partitions_def=YEARLY_FLUXNET,
    op_tags=FLUXNET_TAGS,
    metadata=_metadata("data.fluxnet.org", "fluxnet"),
    # A fixed release, read from zips downloaded by hand: backfilled once, never on a timer.
    tags={SCHEDULE_TAG: "manual"},
)
def fluxnet(context: dg.AssetExecutionContext) -> dg.Output[bool]:
    """One UTC year of every FLUXNET site."""
    return _run(FluxnetProvider(), context)
