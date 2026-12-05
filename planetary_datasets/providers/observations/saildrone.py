"""Saildrone uncrewed surface vehicle missions on NOAA PMEL's ERDDAP.

https://data.pmel.noaa.gov/pmel/erddap serves each Saildrone drone-mission as one
``Trajectory`` dataset named ``sd<drone>[_<mission>]``: NOAA hurricane monitoring, the
Arctic / Bering fisheries surveys, TPOS, ECMWF Gulf Stream and others, 2017 onwards
(~126 datasets). Each row is one 1-minute to hourly sample of surface meteorology, SST,
salinity, waves, currents and fluxes along the track. Campaign-only: a mission is
published while or after it runs.

The store, ``bkr/obs/saildrone.icechunk``, uses the point layout of
:mod:`~planetary_datasets.providers.observations.erddap`, with the drone's position on
every row and its ``trajectory`` id as ``platform_code``. Monthly partitions from
2017-09. The multi-drone collection datasets (``all_*``, ``*_all``) repeat the per-drone
ones and are not taken.

Licence: NOAA-produced, CC0-1.0 public domain dedication (kept per dataset in
``license``).
"""

from __future__ import annotations

import icechunk
import xarray as xr

from planetary_datasets.providers.observations.erddap import ErddapTabledapProvider, open_points

SERVER = "https://data.pmel.noaa.gov/pmel/erddap"
STORE_PREFIX = "bkr/obs/saildrone.icechunk"
FIRST_MONTH = "2017-09-01"
LICENSE = (
    "Saildrone missions on NOAA PMEL ERDDAP: NOAA data, CC0-1.0 public domain dedication. "
    "Per-dataset terms are in the dataset table's license variable."
)


class SaildroneProvider(ErddapTabledapProvider):
    """One month of Saildrone mission tracks, in the point layout."""

    name = "saildrone"
    store_prefix = STORE_PREFIX
    server = SERVER
    license = LICENSE
    cdm_data_types = ("Trajectory", "TimeSeries")
    include = r"^sd\d"
    exclude = r"(^all_|_all$)"
    settle_days = 7


def open_saildrone(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    standard_name=None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Values between two times; see :func:`~.erddap.open_points`."""
    return open_points(STORE_PREFIX, start, end, bbox, standard_name, repo)


__all__ = ["FIRST_MONTH", "STORE_PREFIX", "SaildroneProvider", "open_saildrone"]
