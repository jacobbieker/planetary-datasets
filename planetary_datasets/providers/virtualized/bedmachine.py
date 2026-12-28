"""BedMachine Antarctica (MEaSUREs, NSIDC-0756) read in place from Source Cooperative.

``ausantarctic/bedmachine``: Cloud-Optimized copies of BedMachine Antarctica version 4
(file V04.1) with a virtual Icechunk store over them (no copy; see
:mod:`planetary_datasets.providers.virtualized.raad_virtual`). 13,333 x 13,333 cells at 500 m
in EPSG:3031, one array per field:

``bed`` (bed topography and ocean bathymetry, m), ``thickness`` (ice thickness, m ice
equivalent), ``surface`` (ice surface elevation, m), ``firn`` (firn air content, m), ``geoid``
(EIGEN-6C4 geoid height above WGS 84, m), ``errbed`` (error of bed and thickness, m),
``mask`` (:data:`MASK`), ``source`` (:data:`SOURCE`), ``dataid`` (:data:`DATAID`) and ``rgi``
(1 inside a Randolph Glacier Inventory v7.0 outline). Antarctica only: no BedMachine Greenland was
found on Source Cooperative. Heights are above the EIGEN-6C4 geoid, positive up, whereas
GEBCO's are above mean sea level: do not difference the two without reconciling them;
height above the ellipsoid is ``bed + geoid``, the top of the snow is ``surface + firn``.

Terms: NSIDC states the data are "freely, openly, and fully available to use without
restrictions, provided that you cite the data" (https://nsidc.org/about/data-use-and-copyright).
No SPDX identifier fits, so ``license`` is ``other``. Citation: Morlighem, M. (2025). MEaSUREs
BedMachine Antarctica (NSIDC-0756, Version 4). NASA NSIDC DAAC.
https://doi.org/10.5067/POJQI54A45HX, and Morlighem et al. (2020), Nature Geoscience 13,
132-137, https://doi.org/10.1038/s41561-019-0510-8.

Usage::

    from planetary_datasets.providers.virtualized import bedmachine

    ds = bedmachine.open_bedmachine()
    thickness = bedmachine.sample(ds, lon=[106.8], lat=[-75.1], variable="thickness")
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Sequence

import numpy as np

from planetary_datasets.providers.virtualized import raad_virtual as rv

if TYPE_CHECKING:
    import icechunk
    import xarray as xr

DOI = "10.5067/POJQI54A45HX"
LICENSE = "other"
LICENSE_NOTE = (
    "NSIDC: freely, openly and fully available without restrictions provided that the data "
    "are cited (https://nsidc.org/about/data-use-and-copyright); NASA EOSDIS data use policy."
)
CITATION = (
    "Morlighem, M. (2025). MEaSUREs BedMachine Antarctica (NSIDC-0756, Version 4). Boulder, "
    f"Colorado USA. NASA National Snow and Ice Data Center Distributed Active Archive Center. "
    f"https://doi.org/{DOI}; Morlighem, M., et al. (2020). Deep glacial troughs and "
    "stabilizing ridges unveiled beneath the margins of the Antarctic ice sheet. Nature "
    "Geoscience, 13, 132-137. https://doi.org/10.1038/s41561-019-0510-8"
)
#: ``mask`` values.
MASK = {0: "ocean", 1: "ice-free land", 2: "grounded ice", 3: "floating ice", 4: "Lake Vostok"}
#: ``dataid`` values (input data of the bed).
DATAID = {1: "REMA", 2: "radar", 7: "seismic", 10: "multibeam"}
#: ``source`` values (method of the bed).
SOURCE = {
    1: "REMA/IBCSO v2",
    2: "mass conservation",
    3: "interpolation",
    4: "hydrostatic",
    5: "ice flow perturbation analysis",
    6: "gravity",
    7: "seismic",
    8: "IceBoost",
    10: "multibeam",
}
VERSION = "v4.1"
VERTICAL_DATUM = "EIGEN-6C4 geoid (height above WGS 84 ellipsoid = height + geoid)"


def release() -> rv.Release:
    """The :class:`~planetary_datasets.providers.virtualized.raad_virtual.Release` of V04.1."""
    return rv.Release(
        dataset=f"bedmachine-{VERSION}",
        prefix=f"ausantarctic/bedmachine/virtual/bedmachine-{VERSION}/icechunk",
        title="MEaSUREs BedMachine Antarctica V04.1 (virtual Icechunk over COGs)",
        license=LICENSE,
        license_note=LICENSE_NOTE,
        attribution=CITATION,
        citation=CITATION,
        doi=DOI,
        crs="EPSG:3031",
        vertical={
            "bed": (VERTICAL_DATUM, "up"),
            "surface": (VERTICAL_DATUM, "up"),
        },
        nodata={n: -9999.0 for n in ("bed", "errbed", "firn", "surface", "thickness")},
    )


def open_bedmachine(*, factor: int = 1, repo: "icechunk.Repository | None" = None) -> "xr.Dataset":
    """BedMachine Antarctica V04.1 as a lazy Dataset on ``y``, ``x`` in EPSG:3031 metres.

    Args:
        factor: ``1``, or an overview factor if the store has one.
        repo: An open repository, to reuse a connection.
    """
    return rv.open_release(release(), factor=factor, repo=repo)


def sample(
    ds: "xr.Dataset", lon: Sequence[float], lat: Sequence[float], variable: str = "bed"
) -> np.ndarray:
    """Nearest-cell value of ``variable`` at longitude/latitude points (NaN off the grid)."""
    return rv.sample_points(ds[variable], lon, lat, crs=ds.attrs["crs"])
