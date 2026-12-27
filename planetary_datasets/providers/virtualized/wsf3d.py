"""Reader for DLR World Settlement Footprint 3D (WSF 3D, 90 m), read in place.

The Source Coop mirror ``portolan-mirrors/dlr-wsf`` holds DLR's four global WSF 3D mosaics as
Cloud-Optimized GeoTIFFs on a regular EPSG:4326 grid of 0.000777778 degrees (about 86 m at the
equator), 462,862 columns by 180,001 rows from 84 N to 56 S. Nothing is copied: windows are
ranged reads of the COGs.

======================  ======  ==========  ==============  ====================================
layer                   unit    stored as   nodata          note
======================  ======  ==========  ==============  ====================================
``building_area``       m^2     int32       -32767          building footprint area in the cell
``building_fraction``   %       uint8       255             0 to 100 in 1 % steps
``building_height``     m       int16       -32767          stored as metres x 10 (gain 0.1)
``building_volume``     m^3     int32       -32767          building volume in the cell
======================  ======  ==========  ==============  ====================================

Cells are about 86 m in longitude only at the equator: the cell width in metres shrinks with
cos(latitude), so ``building_area`` and ``building_volume`` are per cell, not per square metre.
Divide by :func:`cell_area_m2` for a density.

Time: DLR says the input imagery was collected 2017 to 2019 and the TanDEM-X elevation
2011 to 2013, so for settlement built after 2012 there is no height information.

Licence: CC BY 4.0, (c) DLR, as DLR's dataset page and ISO 19139 record state. Attribution as DLR
gives it: "Copyright DLR (year of production)". Cite Esch et al. (2022), World Settlement Footprint
3D, Remote Sensing of Environment 270, 112877, https://doi.org/10.1016/j.rse.2021.112877.

This is the default-safe building height and volume layer: it carries no share-alike or
non-commercial terms. See :mod:`planetary_datasets.providers.virtualized.open_buildings_temporal`
for a finer resolution layer over part of the world.

Usage::

    from planetary_datasets.providers.virtualized import wsf3d

    height = wsf3d.read_window("building_height", west=9.0, south=47.0, east=9.2, north=47.2)
    wsf3d.sample("building_fraction", lon=[9.17], lat=[47.66])
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Any, Sequence

import numpy as np
from loguru import logger

from planetary_datasets.common.download import PERMANENT_ERRORS, with_retries

if TYPE_CHECKING:  # pragma: no cover
    import xarray as xr

BASE_URL = "https://data.source.coop/portolan-mirrors/dlr-wsf/wsf-3d/data/global"
LICENSE = "CC-BY-4.0"
ATTRIBUTION = "Copyright DLR (WSF 3D, German Aerospace Center, Earth Observation Center)"
CITATION = (
    "Esch, T., Brzoska, E., Dech, S., Leutner, B., Palacios-Lopez, D., Metz-Marconcini, A., "
    "Marconcini, M., Roth, A., & Zeidler, J. (2022). World Settlement Footprint 3D - A first "
    "three-dimensional survey of the global building stock. Remote Sensing of Environment, 270, "
    "112877. https://doi.org/10.1016/j.rse.2021.112877"
)
SHAPE = (180001, 462862)
STEP = 0.000777777777778
WEST = -180.00149996666667
NORTH = 84.00049995555557
MAX_CELLS = 64 * 2**20
EARTH_RADIUS_M = 6371008.8

#: layer name -> (file name, unit, scale applied to the stored integers)
LAYERS: dict[str, tuple[str, str, float]] = {
    "building_area": ("WSF3D_V02_BuildingArea.tif", "m2", 1.0),
    "building_fraction": ("WSF3D_V02_BuildingFraction.tif", "%", 1.0),
    "building_height": ("WSF3D_V02_BuildingHeight.tif", "m", 0.1),
    "building_volume": ("WSF3D_V02_BuildingVolume.tif", "m3", 1.0),
}


def layer_url(layer: str) -> str:
    """URL of the global mosaic of a layer.

    Raises:
        ValueError: For a layer that is not in :data:`LAYERS`.
    """
    if layer not in LAYERS:
        raise ValueError(f"unknown layer {layer!r}; use one of {sorted(LAYERS)}")
    return f"{BASE_URL}/{LAYERS[layer][0]}"


def cell_area_m2(lat: float | np.ndarray) -> np.ndarray:
    """Area of one grid cell in square metres at a latitude in degrees (spherical Earth)."""
    lat = np.radians(np.asarray(lat, dtype="f8"))
    step = math.radians(STEP)
    return EARTH_RADIUS_M**2 * step * (np.sin(lat + step / 2) - np.sin(lat - step / 2))


def check_grid(shape: tuple[int, int], transform: Any, where: str) -> None:
    """Refuse a file that is not the global WSF 3D grid.

    Raises:
        ValueError: If the shape or the affine transform differ from the published grid.
    """
    cell = (transform.a, transform.e, transform.c, transform.f)
    expect = (STEP, -STEP, WEST, NORTH)
    if tuple(shape) != SHAPE or not np.allclose(cell, expect, rtol=0, atol=1e-9):
        raise ValueError(f"{where}: shape {shape} and cell {cell} are not the WSF 3D grid")


def read_window(
    layer: str,
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    source: str | None = None,
    max_cells: int = MAX_CELLS,
    retries: int = 4,
) -> "xr.DataArray":
    """Read a longitude/latitude box of one layer as float32 with NaN for no data.

    Args:
        layer: One of :data:`LAYERS`.
        west: West edge, degrees east.
        south: South edge, degrees north.
        east: East edge.
        north: North edge.
        source: A path or URL to read instead of the published mosaic (tests).
        max_cells: The largest window to read; a larger one is refused.
        retries: Attempts for transient read errors.

    Returns:
        ``layer`` on ``lat`` (descending) and ``lon`` cell centres, scaled to the unit in
        ``attrs["units"]`` (height in metres), NaN where the file has no data. A box outside
        the grid (north of 84 N or south of 56 S) is an error, not an empty array.

    Raises:
        ValueError: For an unknown layer, a box that is not west < east and south < north inside
            the globe, a box that does not meet the grid, a window above ``max_cells``, or a file
            that is not the WSF 3D grid.
        FileNotFoundError: If the file is missing; any other permanent error (for example a 403
            PermissionError) is raised as itself.
    """
    import rasterio
    import xarray as xr
    from rasterio.windows import Window

    url = layer_url(layer)
    path = source if source is not None else url
    if not (-180.0 <= west < east <= 180.0 and -90.0 <= south < north <= 90.0):
        raise ValueError(
            f"box west={west} south={south} east={east} north={north} must be inside the globe "
            "with west < east and south < north (a box across 180 is two reads)"
        )
    col0 = max(int(math.ceil((west - WEST) / STEP - 0.5)), 0)
    col1 = min(int(math.floor((east - WEST) / STEP - 0.5)), SHAPE[1] - 1)
    row0 = max(int(math.ceil((NORTH - north) / STEP - 0.5)), 0)
    row1 = min(int(math.floor((NORTH - south) / STEP - 0.5)), SHAPE[0] - 1)
    if col1 < col0 or row1 < row0:
        raise ValueError(
            f"box {west},{south},{east},{north} holds no cell centre of the WSF 3D grid "
            f"(west {WEST:.3f} to east 180, south {NORTH - SHAPE[0] * STEP:.2f} to north "
            f"{NORTH:.2f})"
        )
    cells = (row1 - row0 + 1) * (col1 - col0 + 1)
    if cells > max_cells:
        raise ValueError(
            f"window of {cells} cells exceeds max_cells={max_cells}; read a smaller box or raise it"
        )

    wrong_grid: list[BaseException] = []

    def attempt() -> "tuple[np.ndarray, float, float]":
        try:
            src = rasterio.open(path)
        except rasterio.errors.RasterioIOError as exc:
            if "No such file" in str(exc) or "404" in str(exc):
                raise FileNotFoundError(path) from exc
            raise
        with src:
            check_grid(src.shape, src.transform, path)
            window = Window(col0, row0, col1 - col0 + 1, row1 - row0 + 1)
            data = src.read(1, window=window, masked=True)
            return np.ma.filled(data.astype("f4"), np.nan), src.scales[0], src.offsets[0]

    def permanent(exc: BaseException) -> bool:
        """A wrong grid, a missing file or a denial will not change on a retry; keep the error."""
        if isinstance(exc, (ValueError, *PERMANENT_ERRORS)):
            wrong_grid.append(exc)
            return True
        return False

    result = with_retries(attempt, path, retries=retries, backoff=2.0, is_permanent=permanent)
    if wrong_grid:
        raise wrong_grid[0]
    if result is None:  # pragma: no cover - only reachable with retries < 1
        raise FileNotFoundError(path)
    data, file_scale, file_offset = result
    # DLR's height file declares its gain 0.1 as a GDAL scale; use it, or the documented gain.
    scale = file_scale if file_scale != 1.0 else LAYERS[layer][2]
    values = data * np.float32(scale) + np.float32(file_offset)
    lats = NORTH - STEP * (np.arange(row0, row1 + 1) + 0.5)
    lons = WEST + STEP * (np.arange(col0, col1 + 1) + 0.5)
    logger.debug(f"read {values.shape} cells of {layer}")
    return xr.DataArray(
        values.astype("f4"),
        dims=("lat", "lon"),
        coords={"lat": lats, "lon": lons},
        name=layer,
        attrs={
            "units": LAYERS[layer][1],
            "license": LICENSE,
            "attribution": ATTRIBUTION,
            "citation": CITATION,
            "comment": (
                "Input imagery 2017-2019, TanDEM-X elevation 2011-2013: no height for settlement "
                "built after 2012. Area and volume are per cell; cell area shrinks with latitude."
            ),
            "source": url,
        },
    )


def sample(
    layer: str,
    lon: Sequence[float],
    lat: Sequence[float],
    *,
    source: str | None = None,
    retries: int = 4,
) -> np.ndarray:
    """Value of the cell containing each point; NaN for no data or a point off the grid.

    Longitudes are wrapped to [-180, 180). One cell is read per point, so use
    :func:`read_window` for many points close together.

    Raises:
        ValueError: For an unknown layer or a latitude outside [-90, 90].
    """
    layer_url(layer)
    lon = (np.asarray(lon, dtype="f8") + 180.0) % 360.0 - 180.0
    lat = np.asarray(lat, dtype="f8")
    if np.any(np.abs(lat) > 90.0):
        raise ValueError("latitude outside [-90, 90]")
    out = np.full(lon.shape, np.nan)
    col = np.floor((lon - WEST) / STEP).astype("i8")
    row = np.floor((NORTH - lat) / STEP).astype("i8")
    for k in np.flatnonzero((col >= 0) & (col < SHAPE[1]) & (row >= 0) & (row < SHAPE[0])):
        cell_lon = WEST + STEP * (col.flat[k] + 0.5)
        cell_lat = NORTH - STEP * (row.flat[k] + 0.5)
        half = STEP / 4
        window = read_window(
            layer,
            west=cell_lon - half,
            south=cell_lat - half,
            east=cell_lon + half,
            north=cell_lat + half,
            source=source,
            retries=retries,
        )
        out.flat[k] = float(window.values[0, 0])
    return out
