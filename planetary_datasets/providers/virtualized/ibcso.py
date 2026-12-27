"""IBCSO, the International Bathymetric Chart of the Southern Ocean, read in place.

Release grids of the Australian Antarctic Division's ``ausantarctic/ibcso`` on Source
Cooperative, as virtual Icechunk stores over its COGs (no copy; see
:mod:`planetary_datasets.providers.virtualized.raad_virtual`):

* ``v2`` (2022) and the annual releases ``2024``, ``2025``, ``2026``: 19,200 x 19,200 cells
  at 500 m in EPSG:9354 (IBCSO polar stereographic), with ``bed`` (bed elevation, with sub-ice
  topography), ``ice_surface``, ``rid`` (regional identifier of the source dataset) and
  ``tid`` (type identifier of the source data), in metres and codes. The codes and the nodata
  of ``rid`` and ``tid`` differ between releases: the annual ones have about 122.7 million
  nodata ``tid`` cells, v2 none.
* ``v1`` (2013): 13,341 x 13,335 cells at 500 m in EPSG:3031, ``bed``, ``ice_surface`` and
  ``sid``.

Licence: IBCSO v2 and the annual releases are CC BY 4.0, v1 is CC BY 3.0. Citation is
required (:data:`CITATIONS`). Not for navigation or any purpose involving safety at sea.

Usage::

    from planetary_datasets.providers.virtualized import ibcso

    ds = ibcso.open_ibcso("2026")
    depth = ibcso.sample(ds, lon=[110.5], lat=[-66.3])
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Sequence

import numpy as np

from planetary_datasets.providers.virtualized import raad_virtual as rv

if TYPE_CHECKING:
    import icechunk
    import xarray as xr

CITATIONS = {
    "v2": (
        "Dorschel, B., Hehemann, L., Viquerat, S., et al. (2022). The International "
        "Bathymetric Chart of the Southern Ocean Version 2. Scientific Data, 9(1), 275. "
        "https://doi.org/10.1038/s41597-022-01366-7"
    ),
    "v1": (
        "Arndt, J. E., Schenke, H. W., Jakobsson, M., et al. (2013). The International "
        "Bathymetric Chart of the Southern Ocean (IBCSO) Version 1.0, a new bathymetric "
        "compilation covering circum-Antarctic waters. Geophysical Research Letters, 40, "
        "3111-3117. https://doi.org/10.1002/grl.50413"
    ),
}
#: Release -> (virtual dataset name, data DOI, licence, CRS, citation key). The annual
#: releases state no DOI of their own: they cite the paper of v2.
RELEASES = {
    "v2": ("ibcso-v2", "10.1594/PANGAEA.937574", "CC-BY-4.0", "EPSG:9354", "v2"),
    "2024": ("ibcso-annual-2024", "", "CC-BY-4.0", "EPSG:9354", "v2"),
    "2025": ("ibcso-annual-2025", "", "CC-BY-4.0", "EPSG:9354", "v2"),
    "2026": ("ibcso-annual-2026", "", "CC-BY-4.0", "EPSG:9354", "v2"),
    "v1": ("ibcso-v1", "10.1594/PANGAEA.805734", "CC-BY-3.0", "EPSG:3031", "v1"),
}
VERTICAL_DATUM = (
    "not stated in the publisher's file metadata (elevation in metres, positive up, negative "
    "below sea level); see the IBCSO v2 paper, doi:10.1038/s41597-022-01366-7. Not "
    "comparable to GEBCO (mean sea level) or BedMachine (EIGEN-6C4 geoid) without reconciling"
)
NOTE = (
    "Not for navigation or any purpose involving safety at sea. Provided as is; accuracy "
    "and completeness are not guaranteed (IBCSO release readme). Annual releases replace "
    "the previous one at the publisher; the Source Cooperative copy keeps each as published."
)


def release(name: str = "2026") -> rv.Release:
    """The :class:`~planetary_datasets.providers.virtualized.raad_virtual.Release` of ``name``."""
    if name not in RELEASES:
        raise ValueError(f"IBCSO release {name!r} unknown; have {sorted(RELEASES)}")
    dataset, doi, licence, crs, cite = RELEASES[name]
    return rv.Release(
        dataset=dataset,
        prefix=f"ausantarctic/ibcso/virtual/{dataset}/icechunk",
        title=f"IBCSO {name} (virtual Icechunk over the COGs of ausantarctic/ibcso)",
        license=licence,
        license_note=NOTE,
        attribution=CITATIONS[cite],
        citation=CITATIONS[cite],
        doi=doi,
        crs=crs,
        vertical={
            "bed": (VERTICAL_DATUM, "up"),
            "ice_surface": (VERTICAL_DATUM, "up"),
        },
        nodata={
            "bed": float("inf") if name == "v1" else -32768.0,
            "ice_surface": float("inf") if name == "v1" else -32768.0,
            **({"sid": -3.4028235e38} if name == "v1" else {"rid": -32768.0, "tid": -32768.0}),
        },
    )


def open_ibcso(
    name: str = "2026", *, factor: int = 1, repo: "icechunk.Repository | None" = None
) -> "xr.Dataset":
    """One IBCSO release as a lazy Dataset on ``y``, ``x`` in the grid's metres.

    ``bed`` and ``ice_surface`` are elevations in metres, positive up (so negative below sea
    level), with ``vertical_datum`` saying what the publisher states: it does not state one,
    and it differs from GEBCO's and BedMachine's, so do not difference them directly.

    ``rid`` and ``tid`` are integer codes, but the published stores hold them as float32 (the
    COGs' Int16 with nodata decoded to NaN), so they come back as float32 with NaN for nodata;
    cast with ``.astype("int16")`` after filling NaN if integers are needed. In v1 the stores
    already read ``bed`` and ``ice_surface`` nodata (+inf) as NaN; ``sid`` nodata is -3.4e38.

    Args:
        name: ``v2``, ``2024``, ``2025``, ``2026`` or ``v1``.
        factor: ``1``, or an overview factor if the release has one.
        repo: An open repository, to reuse a connection.
    """
    return rv.open_release(release(name), factor=factor, repo=repo)


def sample(
    ds: "xr.Dataset", lon: Sequence[float], lat: Sequence[float], variable: str = "bed"
) -> np.ndarray:
    """Nearest-cell value of ``variable`` at longitude/latitude points (NaN off the grid)."""
    return rv.sample_points(ds[variable], lon, lat, crs=ds.attrs["crs"])
