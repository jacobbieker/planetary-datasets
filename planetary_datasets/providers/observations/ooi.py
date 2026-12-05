"""Ocean Observatories Initiative arrays via the OOI Data Explorer ERDDAP.

https://erddap.dataexplorer.oceanobservatories.org/erddap serves the OOI arrays (Coastal
Endurance, Coastal Pioneer, Global Irminger / Station Papa, Regional Cabled Array) as one
dataset per instrument stream: CTDs, oxygen, fluorometers, nutrients, pCO2, pH, ADCPs,
seafloor pressure; ~770 ``TimeSeries`` / ``TimeSeriesProfile`` datasets from 2013, ~120
active. The datasets follow the IOOS template (``time, latitude, longitude, z``, a
variable per measurement and its QARTOD ``*_qc_agg`` flag), hourly-averaged or decimated
by the Data Explorer.

The store, ``bkr/obs/ooi.icechunk``, uses the point layout of
:mod:`~planetary_datasets.providers.observations.erddap`; monthly partitions from 2013-07,
:attr:`settle_days` after the month ends, in :attr:`batches` hash batches.

Licence: OOI data are NSF-funded and openly available (the OOI data policy asks for
citation of the OOI); the datasets themselves carry ERDDAP's "may be used and
redistributed for free" notice, kept verbatim in ``license``.
"""

from __future__ import annotations

import icechunk
import xarray as xr

from planetary_datasets.providers.observations.erddap import ErddapTabledapProvider, open_points

SERVER = "https://erddap.dataexplorer.oceanobservatories.org/erddap"
STORE_PREFIX = "bkr/obs/ooi.icechunk"
FIRST_MONTH = "2013-07-01"
LICENSE = (
    "Ocean Observatories Initiative (NSF): open data, free use and redistribution; cite "
    "the OOI. Per-dataset terms are in the dataset table's license variable."
)


class OOIProvider(ErddapTabledapProvider):
    """One month of OOI instrument streams, in the point layout."""

    name = "ooi"
    store_prefix = STORE_PREFIX
    server = SERVER
    license = LICENSE
    cdm_data_types = ("TimeSeries", "TimeSeriesProfile")
    #: ~120 active streams, some ~90,000 rows of a dozen variables a month.
    batches = 8
    settle_days = 7


def open_ooi(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    standard_name=None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Values between two times; see :func:`~.erddap.open_points`."""
    return open_points(STORE_PREFIX, start, end, bbox, standard_name, repo)


__all__ = ["FIRST_MONTH", "OOIProvider", "STORE_PREFIX", "open_ooi"]
