"""Geostationary imager providers.

============================  =======================================================
:class:`GoesGvarImagerProvider`  GOES-8 to GOES-15 imager full disks (GVAR) from NOAA CLASS
============================  =======================================================
"""

from planetary_datasets.providers.geo.goes_gvar import GoesGvarImagerProvider

__all__ = ["GoesGvarImagerProvider"]
