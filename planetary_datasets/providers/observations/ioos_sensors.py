"""IOOS sensor catalogue: regional-association buoys, stations and gauges via ERDDAP.

https://erddap.sensors.ioos.us/erddap gathers the fixed platforms the IOOS regional
associations (AOOS, CeNCOOS, GCOOS, GLOS, MARACOOS, NANOOS, NERACOOS, PacIOOS, SCCOOS,
SECOORA, CariCOOS) and their partners publish: moorings, shore and pier stations, water
level and river gauges, RAWS fire-weather stations, OceanSITES moorings. About 26,000
``TimeSeries`` / ``TimeSeriesProfile`` datasets, ~13,600 of them active in late 2026; every
dataset follows one template, ``time, latitude, longitude, z``, a variable per
measurement and its QARTOD ``*_qc_agg`` / ``*_qc_tests`` flags.

The store, ``bkr/obs/ioos_sensors.icechunk``, uses the point layout of
:mod:`~planetary_datasets.providers.observations.erddap`: one row per value with its
QARTOD aggregate flag (1 pass, 2 not evaluated, 3 suspect, 4 fail, 9 missing) in ``qc``,
``z`` as published (altitude, positive up), and a ``series`` row per dataset and
variable. Partitions are calendar months, taken :attr:`settle_days` after they end, in
:attr:`batches` hash batches of datasets.

Left out: the catalogue's ``TrajectoryProfile`` datasets (glider and animal-telemetry
mirrors; gliders come from the DAC store) and the NWS Aviation Weather Center METAR
mirrors (``gov_noaa_awc_*``), which the ASOS / ISD stores hold at source.

Licences differ per dataset and are kept verbatim in ``license``: most are US federal
public domain or "free to use and redistribute", but some ask for acknowledgement or for
contact before publication (UNCW CORMP, for one). Check before redistributing a subset.
Some platforms carry wrong metadata upstream (``cormp_sun2`` has latitude and longitude
swapped); it is kept as published.
"""

from __future__ import annotations

import icechunk
import xarray as xr

from planetary_datasets.providers.observations.erddap import ErddapTabledapProvider, open_points

SERVER = "https://erddap.sensors.ioos.us/erddap"
STORE_PREFIX = "bkr/obs/ioos_sensors.icechunk"
#: The earliest ``minTime`` among the datasets taken (historic river gauges).
FIRST_MONTH = "1902-01-01"
LICENSE = (
    "IOOS sensor catalogue (erddap.sensors.ioos.us): mixed per dataset, mostly US public "
    "domain or free redistribution; some ask for acknowledgement or contact before "
    "publication. See each dataset's license variable."
)


class IOOSSensorsProvider(ErddapTabledapProvider):
    """One month of every IOOS sensor-catalogue station, in the point layout."""

    name = "ioos_sensors"
    store_prefix = STORE_PREFIX
    server = SERVER
    license = LICENSE
    cdm_data_types = ("TimeSeries", "TimeSeriesProfile")
    exclude = r"^gov_noaa_awc_"
    #: A recent month is ~13,600 datasets and a few hundred million values.
    batches = 64
    settle_days = 7


def open_ioos_sensors(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    standard_name=None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Values between two times; see :func:`~.erddap.open_points`."""
    return open_points(STORE_PREFIX, start, end, bbox, standard_name, repo)


__all__ = ["FIRST_MONTH", "IOOSSensorsProvider", "STORE_PREFIX", "open_ioos_sensors"]
