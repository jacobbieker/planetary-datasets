"""Reader for the Copernicus DEM GLO-30 (release 2024_1), read in place.

The Source Coop mirror ``portolan-mirrors/copernicus-dem`` holds the 30 m Copernicus DEM as one
Cloud-Optimized GeoTIFF per 1 degree by 1 degree tile (26,475 tiles, land only), plus four quality
masks per tile. Nothing is copied: windows are ranged reads of the COGs.

======  =======  =======  ======================================================================
asset   dtype    nodata   meaning
======  =======  =======  ======================================================================
dem     float32  none     height in metres above the EGM2008 geoid, a surface model (buildings,
                          infrastructure and vegetation are in the heights)
hem     float32  -32767   height error (standard deviation, m); -32767 marks edited pixels
edm     uint8    0        editing mask (handbook table 6); 0 is void, 1 not edited
flm     uint8    0        filling mask (handbook table 7), which source filled an edited pixel
wbm     uint8    none     water body mask: 0 no water, 1 ocean, 2 lake, 3 river
======  =======  =======  ======================================================================

Tiles are named by their south-west corner (``N01_E034`` covers 1 to 2 N and 34 to 35 E). Every
tile has 3600 rows; the number of columns shrinks towards the poles (3600 at low latitude, 1800
near 60 N, 720 near 80 N), so the pixel size in longitude is not constant. A window that spans
tiles of different widths therefore cannot be one array: :func:`read_box` returns one array per
tile and :func:`sample` reads one pixel at a time. Tiles over open ocean do not exist; a point or
box there has no data.

Licence: the Licence for the use of the Copernicus WorldDEM-30 (COP-DEM-GLO-30-F, "Full, Free and
Open"). Article 4 grants reproduction, distribution, communication to the public and adaptation,
worldwide, without time limit; article 5 makes it free of charge. It is not limited to research.
Article 6 requires, when the data are distributed or communicated, the notice in
:data:`ATTRIBUTION` (and :data:`ATTRIBUTION_MODIFIED` for adapted data), the liability sentence in
:data:`LIABILITY_NOTICE` in any licence or notice that covers the distribution, no impression of
official endorsement, and the same obligations on anyone the data are passed on to. The restricted
COP-DEM-GLO-30-R and EEA-10 licences in the same PDF do not apply to this mirror.

Cite ESA (2024), Copernicus Global Digital Elevation Model, https://doi.org/10.5270/ESA-c5d3d65.

Usage::

    from planetary_datasets.providers.virtualized import copernicus_dem as cdem

    height = cdem.sample("dem", lon=[34.525], lat=[1.125])
    tiles = cdem.read_box("dem", west=9.0, south=47.0, east=9.5, north=47.5)
"""

from __future__ import annotations

import math
import re
from typing import TYPE_CHECKING, Any, Sequence

import numpy as np
from loguru import logger

from planetary_datasets.common.download import PERMANENT_ERRORS, with_retries

if TYPE_CHECKING:  # pragma: no cover
    import xarray as xr

BASE_URL = "https://data.source.coop/portolan-mirrors/copernicus-dem/glo-30-2024-1"
LICENSE = "COP-DEM-GLO-30-F, Full, Free & Open (Licence for the use of the Copernicus WorldDEM-30)"
ATTRIBUTION = (
    "(c) DLR e.V. 2010-2014 and (c) Airbus Defence and Space GmbH 2014-2018 provided under "
    "COPERNICUS by the European Union and ESA; all rights reserved"
)
ATTRIBUTION_MODIFIED = "produced using Copernicus WorldDEM-30 " + ATTRIBUTION
LIABILITY_NOTICE = (
    "The organisations in charge of the Copernicus programme by law or by delegation do not "
    "incur any liability for any use of the Copernicus WorldDEM-30"
)
CITATION = (
    "European Space Agency, Sinergise (2024). Copernicus Global Digital Elevation Model, "
    "release 2024_1. Distributed by OpenTopography. https://doi.org/10.5270/ESA-c5d3d65"
)
NO_ENDORSEMENT = (
    "This product is not endorsed by the European Union, ESA, DLR, Airbus Defence and Space "
    "GmbH or any other entity in charge of the Copernicus programme"
)
ONWARD_DUTY = (
    "Anyone you pass this data on to (modified or not) must be bound by the same obligations: "
    "the attribution notice, the liability sentence and no implied endorsement"
)
ROWS = 3600
#: columns per tile by latitude band: 1.0, 1.5, 2, 3, 5 and 10 arc-second pixels in longitude
WIDTHS = (3600, 2400, 1800, 1200, 720, 360)
EXTENT_TOLERANCE = 0.01
MAX_TILES = 64
EDITED = -32767.0

#: asset -> (file suffix, unit, no-data value or None)
ASSETS: dict[str, tuple[str, str, float | None]] = {
    "dem": ("DEM", "m", None),
    "hem": ("HEM", "m", EDITED),
    "edm": ("EDM", "1", None),
    "flm": ("FLM", "1", None),
    "wbm": ("WBM", "1", None),
}


def tile_id(lon: float, lat: float) -> str:
    """Id of the 1 degree tile whose south-west corner is at or below a point.

    Raises:
        ValueError: For a longitude outside [-180, 180] or a latitude outside [-90, 90].
    """
    if not (-180.0 <= lon <= 180.0 and -90.0 <= lat <= 90.0):
        raise ValueError(f"lon={lon} lat={lat} is outside the globe")
    south = int(math.floor(lat))
    west = int(math.floor(lon))
    if south == 90:
        south = 89
    if west == 180:
        west = 179
    ns = "N" if south >= 0 else "S"
    ew = "E" if west >= 0 else "W"
    return f"{ns}{abs(south):02d}_{ew}{abs(west):03d}"


def tile_url(tile: str, asset: str = "dem", root: str = BASE_URL) -> str:
    """URL of one asset of a tile.

    Raises:
        ValueError: For an unknown asset.
    """
    if asset not in ASSETS:
        raise ValueError(f"unknown asset {asset!r}; use one of {sorted(ASSETS)}")
    return f"{root}/{tile}/{tile}_{ASSETS[asset][0]}.tif"


_MISSING = re.compile(r"HTTP response code: 404|No such file|does not exist|NoSuchKey")


MISSING = object()


def _in_cell(tile: str, bounds: Any) -> bool:
    """Whether bounds lie on the 1 degree cell the tile id names (pixel-centre offset allowed)."""
    south = (1 if tile[0] == "N" else -1) * int(tile[1:3])
    west = (1 if tile[4] == "E" else -1) * int(tile[5:8])
    expect = (west, south, west + 1, south + 1)
    got = (bounds.left, bounds.bottom, bounds.right, bounds.top)
    return all(abs(a - b) <= EXTENT_TOLERANCE for a, b in zip(got, expect))


def _read(
    path: str,
    tile: str,
    window_box: tuple[float, float, float, float] | None,
    asset: str,
    retries: int,
) -> "xr.DataArray | None":
    """Read a tile (or the part of it inside a box); None if the tile does not exist."""
    import rasterio
    import xarray as xr
    from rasterio.windows import Window

    missing: list[BaseException] = []

    def attempt() -> "tuple[np.ndarray, np.ndarray, np.ndarray] | object":
        try:
            src = rasterio.open(path)
        except rasterio.errors.RasterioIOError as exc:
            if _MISSING.search(str(exc)):
                return MISSING
            raise
        with src:
            if src.shape[0] != ROWS or src.shape[1] not in WIDTHS or src.crs is None:
                raise ValueError(f"{path}: shape {src.shape} / crs {src.crs} is not a GLO-30 tile")
            if src.crs.to_epsg() != 4326 or not _in_cell(tile, src.bounds):
                raise ValueError(f"{path}: extent {tuple(src.bounds)} is not a GLO-30 tile {tile}")
            t = src.transform
            col0, col1, row0, row1 = 0, src.width, 0, src.height
            if window_box is not None:
                west, south, east, north = window_box
                col0 = max(int(math.floor((west - t.c) / t.a + 1e-9)), 0)
                col1 = min(int(math.ceil((east - t.c) / t.a - 1e-9)), src.width)
                row0 = max(int(math.floor((t.f - north) / -t.e + 1e-9)), 0)
                row1 = min(int(math.ceil((t.f - south) / -t.e - 1e-9)), src.height)
                if west == east:  # a point: the one pixel that contains it
                    col0 = min(col0, src.width - 1)
                    col1 = col0 + 1
                if south == north:
                    row0 = min(row0, src.height - 1)
                    row1 = row0 + 1
                if col1 <= col0 or row1 <= row0:
                    return MISSING
            data = src.read(1, window=Window(col0, row0, col1 - col0, row1 - row0))
            lons = t.c + t.a * (np.arange(col0, col1) + 0.5)
            lats = t.f + t.e * (np.arange(row0, row1) + 0.5)
            return data, lats, lons

    def permanent(exc: BaseException) -> bool:
        """A wrong file or a refusal will not change on a retry."""
        if isinstance(exc, (ValueError, *PERMANENT_ERRORS)):
            missing.append(exc)
            return True
        return False

    result = with_retries(attempt, path, retries=retries, backoff=2.0, is_permanent=permanent)
    if missing:
        raise missing[0]
    if result is None:
        raise ValueError(f"retries={retries} must be at least 1")
    if result is MISSING:
        return None
    data, lats, lons = result
    nodata = ASSETS[asset][2]
    if nodata is not None:
        data = np.where(data == nodata, np.float32(np.nan), data)
    return xr.DataArray(
        data,
        dims=("lat", "lon"),
        coords={"lat": lats, "lon": lons},
        name=asset,
        attrs={
            "units": ASSETS[asset][1],
            "vertical_datum": "EGM2008 (EPSG:3855)",
            "license": LICENSE,
            "attribution": ATTRIBUTION,
            "attribution_if_modified": ATTRIBUTION_MODIFIED,
            "liability_notice": LIABILITY_NOTICE,
            "no_endorsement": NO_ENDORSEMENT,
            "onward_recipients": ONWARD_DUTY,
            "citation": CITATION,
            "comment": (
                "Surface model: buildings, infrastructure and vegetation are in the heights. "
                "Edited water bodies are flat."
            ),
            "source": path,
        },
    )


def read_box(
    asset: str,
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    root: str = BASE_URL,
    max_tiles: int = MAX_TILES,
    retries: int = 4,
) -> "dict[str, xr.DataArray]":
    """Read a longitude/latitude box, one array per tile it touches.

    Args:
        asset: One of :data:`ASSETS`.
        west: West edge, degrees east.
        south: South edge, degrees north.
        east: East edge.
        north: North edge.
        root: A folder or URL laid out like the mirror, to read instead of it (tests).
        max_tiles: The largest number of tiles to read; a larger box is refused.
        retries: Attempts for transient read errors.

    Returns:
        Tile id to an array of the pixels of that tile that overlap the box, on ``lat``
        (descending) and ``lon`` pixel centres. The pixel size in longitude differs between
        latitude bands, which is why the tiles are not merged. A tile that does not exist (open
        ocean) is left out, so an empty dict means the box has no land tile.

    Raises:
        ValueError: For an unknown asset, a box that is not west < east and south < north inside
            the globe, a box over ``max_tiles`` tiles, or a file that is not a GLO-30 tile.
    """
    tile_url("N00_E000", asset, root)
    if not (-180.0 <= west < east <= 180.0 and -90.0 <= south < north <= 90.0):
        raise ValueError(
            f"box west={west} south={south} east={east} north={north} must be inside the globe "
            "with west < east and south < north (a box across 180 is two reads)"
        )
    lon0, lon1 = int(math.floor(west)), int(math.ceil(east)) - 1
    lat0, lat1 = int(math.floor(south)), int(math.ceil(north)) - 1
    count = (lon1 - lon0 + 1) * (lat1 - lat0 + 1)
    if count > max_tiles:
        raise ValueError(f"box touches {count} tiles, over max_tiles={max_tiles}")
    out: dict[str, xr.DataArray] = {}
    for lat in range(lat0, lat1 + 1):
        for lon in range(lon0, lon1 + 1):
            tile = tile_id(lon + 0.5, lat + 0.5)
            part = _read(
                tile_url(tile, asset, root), tile, (west, south, east, north), asset, retries
            )
            if part is not None:
                out[tile] = part
    logger.debug(f"read {len(out)} of {count} tiles of {asset}")
    return out


def sample(
    asset: str,
    lon: Sequence[float],
    lat: Sequence[float],
    *,
    root: str = BASE_URL,
    retries: int = 4,
) -> np.ndarray:
    """Value of the pixel containing each point; NaN where there is no tile or no data.

    Longitudes are wrapped to [-180, 180). Integer assets are returned as float with NaN for a
    missing tile. One small window is read per point, so use :func:`read_box` for many points
    close together.

    Raises:
        ValueError: For an unknown asset or a latitude outside [-90, 90].
    """
    tile_url("N00_E000", asset, root)
    lon = (np.asarray(lon, dtype="f8") + 180.0) % 360.0 - 180.0
    lat = np.asarray(lat, dtype="f8")
    if np.any(np.abs(lat) > 90.0):
        raise ValueError("latitude outside [-90, 90]")
    out = np.full(lon.shape, np.nan)
    for k in range(lon.size):
        tile = tile_id(float(lon.flat[k]), float(lat.flat[k]))
        part = _read(
            tile_url(tile, asset, root),
            tile,
            (float(lon.flat[k]), float(lat.flat[k]), float(lon.flat[k]), float(lat.flat[k])),
            asset,
            retries,
        )
        if part is not None and part.size:
            out.flat[k] = float(part.values[0, 0])
    return out
