"""GEBCO global bathymetry and land elevation, read in place from Source Cooperative.

The GEBCO Grid is a continuous terrain model of the oceans and land at 15 arc-seconds
(43,200 x 86,400 cells, EPSG:4326, Int16 metres, nodata -32767), with sub-ice topography for
Greenland and Antarctica. Two published copies are read, and nothing is copied:

* elevation, editions 2024, 2025 and 2026: the virtual Icechunk stores of the Australian
  Antarctic Division (``ausantarctic/gebco/virtual/gebco-<year>/icechunk``), whose chunks are
  byte ranges of ``GEBCO_<year>.tif``; the full grid and overviews 2, 4, ... 128 (256 too for
  2024), see :mod:`planetary_datasets.providers.virtualized.raad_virtual`;
* the Type Identifier (TID) grid, editions 2025 and 2026: a Byte Cloud-Optimized GeoTIFF in
  ``portolan-mirrors/gebco/tid/gebco-<year>/gebco_<year>_tid.tif`` that says, for every cell,
  what kind of source its depth came from (:data:`TID_GROUPS`), so cells interpolated from
  satellite gravity can be told from measured ones.

Licence: the GEBCO Grid is placed in the public domain and may be used free of charge
(https://www.gebco.net/data-products/gridded-bathymetry/terms-of-use). Users must acknowledge
the source, must not suggest that GEBCO, the IHO or the IOC endorse an application, and must
not use it for navigation or any purpose involving safety at sea. Public domain has no SPDX
identifier, so ``license`` is ``other`` and the terms are in ``license_note``. Cite
"GEBCO Compilation Group (<year>) GEBCO <year> Grid" with the DOI of the edition,
:data:`EDITIONS`.

Usage::

    from planetary_datasets.providers.virtualized import gebco

    ds = gebco.open_gebco(2026)                       # full 15 arc-second grid, lazy
    coarse = gebco.open_gebco(2026, factor=16)        # 4 arc-minute overview
    depth = gebco.sample(ds, lon=[142.2, -30.0], lat=[11.3, 0.0])
    tid = gebco.read_tid(2026, west=140, south=10, east=145, north=15)
    measured = gebco.is_measured(tid)
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Sequence

import numpy as np

from planetary_datasets.common.download import _with_retries
from planetary_datasets.providers.virtualized import raad_virtual as rv

if TYPE_CHECKING:
    import icechunk
    import xarray as xr

LICENSE = "other"
LICENSE_NOTE = (
    "Public domain; free to use. Acknowledge the source; do not imply GEBCO, IHO or IOC "
    "endorsement; not for navigation or safety at sea. "
    "https://www.gebco.net/data-products/gridded-bathymetry/terms-of-use"
)
NODATA = -32767
#: Stated by the GeoTIFF: "height_above_mean_sea_level", vertical CRS EPSG:5831, positive up.
VERTICAL_DATUM = "mean sea level (as stated by GEBCO; vertical CRS EPSG:5831)"
#: The grid of the elevation and of the TID: 15 arc-seconds, pixel-is-area, from -180, 90.
GRID_SHAPE = (43200, 86400)
GRID_STEP = 1.0 / 240.0

#: DOI of each edition, from the GEBCO page of the edition.
EDITIONS = {
    2024: "10.5285/1c44ce99-0a0d-5f4f-e063-7086abc0ea0f",
    2025: "10.5285/37c52e96-24ea-67ce-e063-7086abc05f29",
    2026: "10.5285/4f68d5c7-45eb-f999-e063-7086abc036fa",
}
#: Editions that have a TID COG in the Portolan mirror.
TID_EDITIONS = (2025, 2026)

TID_URL = "https://data.source.coop/portolan-mirrors/gebco/tid/gebco-{year}/gebco_{year}_tid.tif"
TID_NODATA = 127

#: TID code -> (group, name), as published on the GEBCO grid page.
TID_CODES: dict[int, tuple[str, str]] = {
    0: ("land", "land"),
    10: ("direct", "singlebeam"),
    11: ("direct", "multibeam"),
    12: ("direct", "seismic"),
    13: ("direct", "isolated sounding"),
    14: ("direct", "ENC sounding"),
    15: ("direct", "lidar"),
    16: ("direct", "optical"),
    17: ("direct", "combined direct measurement"),
    40: ("indirect", "predicted from satellite gravity"),
    41: ("indirect", "interpolated by computer algorithm"),
    42: ("indirect", "contours from charts"),
    43: ("indirect", "contours from ENCs"),
    44: ("indirect", "soundings in a gravity-guided grid"),
    45: ("indirect", "predicted from airborne gravity"),
    46: ("indirect", "grounded iceberg draft"),
    47: ("indirect", "grounded Argo float"),
    48: ("indirect", "animal-borne logger"),
    70: ("unknown", "pre-generated grid"),
    71: ("unknown", "unknown source"),
    72: ("unknown", "steering points"),
}
#: Group -> codes.
TID_GROUPS: dict[str, tuple[int, ...]] = {
    group: tuple(code for code, (g, _) in TID_CODES.items() if g == group)
    for group in ("land", "direct", "indirect", "unknown")
}


def release(year: int) -> rv.Release:
    """The :class:`~planetary_datasets.providers.virtualized.raad_virtual.Release` of an edition."""
    if year not in EDITIONS:
        raise ValueError(f"GEBCO edition {year} is not published here; have {sorted(EDITIONS)}")
    doi = EDITIONS[year]
    return rv.Release(
        dataset=f"gebco-{year}",
        prefix=f"ausantarctic/gebco/virtual/gebco-{year}/icechunk",
        title=f"GEBCO {year} Grid (virtual Icechunk over GEBCO_{year}.tif)",
        license=LICENSE,
        license_note=LICENSE_NOTE,
        attribution=f"GEBCO Compilation Group ({year}) GEBCO {year} Grid",
        citation=(
            f"GEBCO Compilation Group ({year}) GEBCO {year} Grid. NERC EDS British "
            f"Oceanographic Data Centre NOC. doi:{doi}"
        ),
        doi=doi,
        crs="EPSG:4326",
        vertical={"elevation": (VERTICAL_DATUM, "up")},
        nodata={"elevation": NODATA},
    )


def open_gebco(
    year: int = 2026, *, factor: int = 1, repo: "icechunk.Repository | None" = None
) -> "xr.Dataset":
    """One level of one GEBCO edition as a lazy Dataset with ``elevation`` on ``y``, ``x``.

    Args:
        year: Edition: 2024, 2025 or 2026.
        factor: ``1`` for the 15 arc-second grid, or an overview factor (2 ... 128).
        repo: An open repository, to reuse a connection.

    Returns:
        ``elevation`` in metres (positive up, NaN where the grid has no data), with the
        licence, attribution, citation and DOI of the edition as attributes. ``y`` descends
        from the north.
    """
    return rv.open_release(release(year), factor=factor, repo=repo)


def sample(ds: "xr.Dataset", lon: Sequence[float], lat: Sequence[float]) -> np.ndarray:
    """Elevation at points, nearest cell, in metres above mean sea level (negative below it).

    NaN where the cell holds the nodata value.
    """
    return rv.sample_points(ds["elevation"], lon, lat, nodata=NODATA)


def tid_url(year: int) -> str:
    """HTTPS URL of the TID COG of an edition."""
    if year not in TID_EDITIONS:
        raise ValueError(f"no TID grid for {year}; have {list(TID_EDITIONS)}")
    return TID_URL.format(year=year)


def check_grid(shape: "tuple[int, int]", transform: Any, what: str) -> None:
    """Require the GEBCO elevation grid: 43,200 x 86,400 cells of 15 arc-seconds from -180, 90.

    Args:
        shape: ``(rows, columns)`` of the raster.
        transform: Its affine transform.
        what: Name for the error message.

    Raises:
        ValueError: If the raster is not on the grid every edition of the elevation uses.
    """
    expected = (GRID_STEP, -GRID_STEP, -180.0, 90.0)
    actual = (transform.a, transform.e, transform.c, transform.f)
    if tuple(shape) != GRID_SHAPE or not np.allclose(actual, expected, rtol=0, atol=1e-9):
        raise ValueError(f"{what} is not on the GEBCO grid {GRID_SHAPE}: {shape}, {actual}")


def check_aligned(tid: "xr.DataArray", elevation: "xr.Dataset") -> None:
    """Require that a TID window sits on the cells of the elevation Dataset it will mask.

    Args:
        tid: From :func:`read_tid`.
        elevation: Level-1 elevation Dataset of the same edition (:func:`open_gebco`).

    Raises:
        ValueError: If a TID cell centre is not a cell centre of the elevation.
    """
    for axis in ("x", "y"):
        have = np.asarray(elevation[axis].values, dtype="f8")
        want = np.asarray(tid[axis].values, dtype="f8")
        step = (have[-1] - have[0]) / (have.size - 1)
        index = np.rint((want - have[0]) / step).astype("i8")
        if index.min() < 0 or index.max() >= have.size:
            raise ValueError(f"TID {axis} cells lie outside the elevation grid")
        if not np.allclose(have[index], want, rtol=0, atol=GRID_STEP / 100):
            raise ValueError(f"TID {axis} cells are not cells of the elevation grid")


def read_tid(
    year: int,
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    source: str | None = None,
    retries: int = 4,
) -> "xr.DataArray":
    """Read the TID codes of a longitude/latitude box (a windowed range read of the COG).

    Args:
        year: Edition.
        west: West edge, degrees.
        south: South edge, degrees.
        east: East edge, degrees.
        north: North edge, degrees.
        source: Path or URL to read instead of the published COG (tests).
        retries: Attempts for the read.

    Returns:
        ``tid`` as uint8 on ``y`` (descending) and ``x`` cell-centre coordinates, with 127
        (nodata) kept as it is.
    """
    import rasterio
    import xarray as xr
    from rasterio.windows import from_bounds

    url = tid_url(year)  # validates the edition, whatever ``source`` is
    path = source if source is not None else url
    if not (-180.0 <= west < east <= 180.0 and -90.0 <= south < north <= 90.0):
        raise ValueError(
            f"box west={west} south={south} east={east} north={north} must lie inside the grid "
            "with west < east and south < north (a box across the antimeridian is two reads)"
        )

    def attempt() -> "tuple[np.ndarray, Any]":
        try:
            src = rasterio.open(path)
        except rasterio.errors.RasterioIOError as exc:
            if "No such file" in str(exc) or "404" in str(exc):
                raise FileNotFoundError(path) from exc
            raise
        with src:
            check_grid(src.shape, src.transform, path)
            window = (
                from_bounds(west, south, east, north, src.transform).round_offsets().round_lengths()
            )
            data = src.read(1, window=window, boundless=False)
            return data, src.window_transform(window)

    wrong_grid: list[ValueError] = []

    def permanent(exc: BaseException) -> bool:
        """A wrong grid will not become the right one on a retry; neither will a missing file."""
        if isinstance(exc, ValueError):
            wrong_grid.append(exc)
        return isinstance(exc, (ValueError, FileNotFoundError))

    result = _with_retries(attempt, path, retries=retries, backoff=2.0, is_permanent=permanent)
    if wrong_grid:
        raise wrong_grid[0]
    if result is None:
        raise FileNotFoundError(path)
    data, transform = result
    ys = transform.f + transform.e * (np.arange(data.shape[0]) + 0.5)
    xs = transform.c + transform.a * (np.arange(data.shape[1]) + 0.5)
    return xr.DataArray(
        data,
        dims=("y", "x"),
        coords={"y": ys, "x": xs},
        name="tid",
        attrs={
            "long_name": "GEBCO Type Identifier (source of each cell's depth)",
            "license": LICENSE,
            "license_note": LICENSE_NOTE,
            "attribution": f"GEBCO Compilation Group ({year}) GEBCO {year} Grid",
            "doi": EDITIONS[year],
            "nodata": TID_NODATA,
            "codes": {str(k): f"{g}: {n}" for k, (g, n) in TID_CODES.items()},
        },
    )


def is_measured(tid: "xr.DataArray | np.ndarray") -> np.ndarray:
    """Cells whose depth is a direct measurement (singlebeam, multibeam, seismic, lidar ...)."""
    return np.isin(np.asarray(tid), TID_GROUPS["direct"])


def is_interpolated(tid: "xr.DataArray | np.ndarray") -> np.ndarray:
    """Cells whose depth is indirect: predicted from gravity, interpolated or from contours."""
    return np.isin(np.asarray(tid), TID_GROUPS["indirect"])


def confidence_mask(
    tid: "xr.DataArray | np.ndarray", *, include_unknown: bool = False
) -> np.ndarray:
    """Land and directly measured cells, optionally also the cells of unknown source.

    Args:
        tid: TID codes from :func:`read_tid`.
        include_unknown: Also accept codes 70 to 72, whose source type is not recorded.
    """
    groups = ["land", "direct"] + (["unknown"] if include_unknown else [])
    codes = [c for g in groups for c in TID_GROUPS[g]]
    return np.isin(np.asarray(tid), codes)
