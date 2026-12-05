"""EMODnet Physics in-situ collections served by its ERDDAP tabledap.

https://erddap.emodnet-physics.eu/erddap publishes a mixed set of European and partner
platform collections: the EMODnet sea-level collections (``ERD_EP_SLEV_NRT_*``, many tide
gauges in one dataset, each row keeping its ``platform`` id), UHSLC tide gauges,
Voice of the Ocean glider missions (``nrt_SEA*`` / ``delayed_SEA*``), ICES CTD / XBT /
mooring collections, MEOP animal-borne profiles, ArcticNet / Amundsen / CASES cruise
CTD casts, Saildrone and ocean-race collections and others; ~600 table datasets.

Many platforms also reach the Copernicus Marine In Situ TAC; platform ids are kept in
``platform_code`` so the two can be matched.

The store, ``bkr/obs/emodnet_physics.icechunk``, uses the point layout of
:mod:`~planetary_datasets.providers.observations.erddap` (EMODnet's ``*_QC`` flags in
``qc``, OceanSITES / SeaDataNet scale: 0 none, 1 good ... 9 missing). Monthly partitions
from 1846 (UHSLC's oldest gauge), taken :attr:`settle_days` after the month ends.

Left out: ``ArgoFloats`` (Argo is ingested at source), the derived UHSLC daily means,
and every ``Other`` dataset (platform metadata tables, model and bottle collections).
Both UHSLC hourly sets are kept: "fast delivery" (to the present) and "research quality"
(to 2024) are different QC levels of the same gauges.

Licence: most datasets are "Creative Commons Attribution Share-Alike" (CC BY-SA), which
obliges attribution and that derived datasets are shared alike; some carry other terms.
Each dataset's text is kept in ``license``.
"""

from __future__ import annotations

import icechunk
import xarray as xr

from planetary_datasets.providers.observations.erddap import ErddapTabledapProvider, open_points

SERVER = "https://erddap.emodnet-physics.eu/erddap"
STORE_PREFIX = "bkr/obs/emodnet_physics.icechunk"
FIRST_MONTH = "1846-01-01"
LICENSE = (
    "EMODnet Physics: mostly Creative Commons Attribution Share-Alike (CC BY-SA); "
    "attribution required and derived datasets shared alike. Per-dataset terms are in "
    "the dataset table's license variable."
)


class EMODnetPhysicsProvider(ErddapTabledapProvider):
    """One month of EMODnet Physics ERDDAP collections, in the point layout."""

    name = "emodnet_physics"
    store_prefix = STORE_PREFIX
    server = SERVER
    license = LICENSE
    cdm_data_types = (
        "Point",
        "Profile",
        "TimeSeries",
        "TimeSeriesProfile",
        "Trajectory",
        "TrajectoryProfile",
    )
    exclude = r"^(ArgoFloats|UHSLC_global_daily_)"
    #: A delayed-mode glider month alone can be ~100 million values (one per variable).
    batches = 16
    settle_days = 7


def open_emodnet_physics(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    standard_name=None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Values between two times; see :func:`~.erddap.open_points`."""
    return open_points(STORE_PREFIX, start, end, bbox, standard_name, repo)


__all__ = ["EMODnetPhysicsProvider", "FIRST_MONTH", "STORE_PREFIX", "open_emodnet_physics"]
