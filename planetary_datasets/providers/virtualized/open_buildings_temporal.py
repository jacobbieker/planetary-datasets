"""Reader for the Google Open Buildings 2.5D Temporal dataset, read in place.

Google Research's Open Buildings 2.5D Temporal (Sirko et al. 2023) has one raster per year,
2016 to 2023, over Africa, South and South-East Asia and Latin America and the Caribbean. Google
infers it from Sentinel-2 imagery of 30 June of the year. Each GeoTIFF is a 12.5 km square of
25,000 x 25,000 pixels of 0.5 m (effective resolution about 4 m) in a WGS 84 UTM zone, with three
float32 bands, nodata -99:

* ``building_fractional_count``: summed over an area, estimates the number of buildings;
* ``building_height``: height above the terrain, 0 to 100 m, a relative measure (mask it with
  presence first);
* ``building_presence``: uncalibrated model confidence, 0 to 1, for thresholding.

The Source Coop catalog ``portolan-mirrors/open-buildings-temporal`` indexes the GeoTIFFs as
STAC-GeoParquet, partitioned by S2 level-2 cell, and links them where they are in Google's
bucket; nothing is copied. :func:`find_tiles` reads the index and :func:`read_bands` reads a
window of a tile with GDAL.

Licence: Google shares the data under CC BY 4.0 and the ODbL 1.0, at the user's choice. This
reader uses the CC BY 4.0 option (``license`` attribute), which has no share-alike term, so it is
default-safe. The ODbL stays open to anyone who takes the data under it instead. Attribution:
"Google Open Buildings 2.5D Temporal Dataset, Google Research, CC BY 4.0. Leverages Copernicus
Sentinel-2 data (2016-2023) processed by the European Space Agency." Cite Sirko et al. (2023),
https://arxiv.org/abs/2310.11622. Google asks users to note its liability disclaimer, on
https://sites.research.google/gr/open-buildings/temporal/.

Quirks: the tiles are not strict COGs (overviews are stored smallest first) but GDAL reads
windows and overview levels over HTTP. Google's bucket sends no CORS headers. Sensitive areas
are omitted. Years are not perfectly comparable (spatial jitter, fewer Sentinel-2 frames in 2016
and 2017). Heights are only validated in North America, Europe and Japan (MAE 1.5 m).

Usage::

    from planetary_datasets.providers.virtualized import open_buildings_temporal as obt

    tile = obt.find_tiles(36.8219, -1.2833, year=2023)[0]
    bands = obt.read_bands(tile, lon=36.8219, lat=-1.2833, half_width_m=500)
    obt.summarise(bands)
"""

from __future__ import annotations

import dataclasses
import math
from typing import TYPE_CHECKING, Any

import numpy as np
from loguru import logger

from planetary_datasets.common.download import PERMANENT_ERRORS, with_retries

if TYPE_CHECKING:  # pragma: no cover
    import xarray as xr

INDEX_ROOT = "us-west-2.opendata.source.coop/portolan-mirrors/open-buildings-temporal"
REGION = "us-west-2"
YEARS = tuple(range(2016, 2024))
NODATA = -99.0
#: The technical report's best threshold for building segmentation in Africa (its Table 11).
PRESENCE_THRESHOLD = 0.34
MAX_CELLS = 64 * 2**20
LICENSE = "CC-BY-4.0"
LICENSE_NOTE = (
    "Google shares the data under CC BY 4.0 and the ODbL 1.0, at the user's choice; this reader "
    "applies CC BY 4.0."
)
ATTRIBUTION = (
    "Google Open Buildings 2.5D Temporal Dataset, Google Research, CC BY 4.0. Leverages "
    "Copernicus Sentinel-2 data (2016-2023) processed by the European Space Agency."
)
CITATION = (
    "W. Sirko et al. (2023). High-Resolution Building and Road Detection from Sentinel-2. "
    "https://arxiv.org/abs/2310.11622"
)
BANDS = ("building_fractional_count", "building_height", "building_presence")


@dataclasses.dataclass(frozen=True)
class Tile:
    """One GeoTIFF of the index.

    Attributes:
        year: Year of the raster (it describes 30 June).
        id: STAC item id.
        href: URL of the GeoTIFF.
        crs: Its UTM coordinate system, e.g. ``"EPSG:32737"``.
        bbox: ``(west, south, east, north)`` in degrees.
    """

    year: int
    id: str
    href: str
    crs: str
    bbox: tuple[float, float, float, float]


def _filesystem(root: str) -> "tuple[Any, str]":
    """A pyarrow filesystem and base path for a bucket path (anonymous S3) or a local directory."""
    import pyarrow.fs as pafs

    if root.startswith(("/", ".", "file:")):
        return pafs.LocalFileSystem(), root.removeprefix("file://")
    return pafs.S3FileSystem(anonymous=True, region=REGION), root.removeprefix("s3://")


def find_tiles(
    lon: float, lat: float, year: int = 2023, *, root: str = INDEX_ROOT, retries: int = 4
) -> list[Tile]:
    """The GeoTIFFs of a year that contain a point, from the STAC index.

    Tiles overlap at their edges, so there can be several; they are sorted by id so the first is
    repeatable. An empty list means the point is outside Google's coverage that year.

    Args:
        lon: Longitude, degrees east.
        lat: Latitude, degrees north.
        year: One of :data:`YEARS`.
        root: The catalog's S3 path (anonymous) or a local directory with the same layout.
        retries: Attempts for each index read.

    Raises:
        ValueError: For a year outside :data:`YEARS` or a latitude outside [-90, 90].
        FileNotFoundError: If an index file is missing; other permanent errors are raised as
            themselves.
    """
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    if year not in YEARS:
        raise ValueError(f"year {year} is not in {YEARS[0]}..{YEARS[-1]}")
    if not -90.0 <= lat <= 90.0:
        raise ValueError(f"latitude {lat} outside [-90, 90]")
    lon = (lon + 180.0) % 360.0 - 180.0
    fs, base = _filesystem(root)
    collection = f"{base}/open-buildings-temporal-{year}"

    def read(path: str, columns: list[str]):
        errors: list[BaseException] = []

        def permanent(exc: BaseException) -> bool:
            if isinstance(exc, PERMANENT_ERRORS):
                errors.append(exc)
                return True
            return False

        table = with_retries(
            lambda: pq.read_table(path, columns=columns, filesystem=fs),
            path,
            retries=retries,
            backoff=2.0,
            is_permanent=permanent,
        )
        if errors:
            raise errors[0]
        if table is None:  # pragma: no cover - only reachable with retries < 1
            raise FileNotFoundError(path)
        return table

    def inside(table) -> Any:
        field = table.column("bbox").combine_chunks().field
        return pc.and_(
            pc.and_(pc.less_equal(field("xmin"), lon), pc.greater_equal(field("xmax"), lon)),
            pc.and_(pc.less_equal(field("ymin"), lat), pc.greater_equal(field("ymax"), lat)),
        )

    cells = read(f"{collection}/items.parquet", ["bbox", "obt:s2_cell"])
    cells = cells.filter(inside(cells))
    found: list[Tile] = []
    for cell in cells.column("obt:s2_cell").to_pylist():
        index = read(
            f"{collection}/index/s2_cell={cell}/items.parquet",
            ["id", "bbox", "proj:code", "assets"],
        )
        index = index.filter(inside(index))
        for row in index.to_pylist():
            box = row["bbox"]
            found.append(
                Tile(
                    year,
                    row["id"],
                    row["assets"]["data"]["href"],
                    row["proj:code"],
                    (box["xmin"], box["ymin"], box["xmax"], box["ymax"]),
                )
            )
    return sorted(found, key=lambda tile: tile.id)


def read_bands(
    tile: Tile,
    *,
    lon: float,
    lat: float,
    half_width_m: float,
    source: str | None = None,
    overview_level: int | None = None,
    max_cells: int = MAX_CELLS,
    retries: int = 4,
) -> "xr.Dataset":
    """Read the three bands in a square of ``2 * half_width_m`` around a point.

    The window is cut to the tile: a point near its edge gets a smaller one (the neighbouring
    tile is another :func:`find_tiles` hit).

    Args:
        tile: From :func:`find_tiles`.
        lon: Longitude of the centre.
        lat: Latitude of the centre.
        half_width_m: Half the side of the square, in metres.
        source: A path or URL to read instead of ``tile.href`` (tests).
        overview_level: GDAL overview level to read (0 is the coarsest, 2 pixels wide; 13 is
            the 12,500 pixel level of 1 m), or None for the full 0.5 m resolution. An overview is
            resampled: its building count is not comparable with a full-resolution count and its
            heights and presence are smoothed.
        max_cells: The largest window to read, in pixels of the level read.
        retries: Attempts for transient read errors.

    Returns:
        A Dataset on ``y`` (descending) and ``x`` (metres of the tile's UTM zone, cell
        centres) with float32 :data:`BANDS`, NaN where the file has no data, and the CRS in
        ``attrs["crs"]``.

    Raises:
        ValueError: For a window larger than ``max_cells`` or one that misses the tile.
        FileNotFoundError: If the file is missing; any other permanent error (for example a 403
            PermissionError) is raised as itself.
    """
    import rasterio
    import xarray as xr
    from pyproj import Transformer
    from rasterio.windows import Window

    path = source if source is not None else tile.href
    easting, northing = Transformer.from_crs("OGC:CRS84", tile.crs, always_xy=True).transform(
        lon, lat
    )
    open_kwargs = {} if overview_level is None else {"overview_level": overview_level}

    def attempt() -> "tuple[np.ndarray, Any]":
        try:
            src = rasterio.open(path, **open_kwargs)
        except rasterio.errors.RasterioIOError as exc:
            if "No such file" in str(exc) or "404" in str(exc):
                raise FileNotFoundError(path) from exc
            raise
        with src:
            transform = src.transform
            col0 = int(math.floor((easting - half_width_m - transform.c) / transform.a))
            col1 = int(math.ceil((easting + half_width_m - transform.c) / transform.a))
            row0 = int(math.floor((northing + half_width_m - transform.f) / transform.e))
            row1 = int(math.ceil((northing - half_width_m - transform.f) / transform.e))
            col0, col1 = max(col0, 0), min(col1, src.width)
            row0, row1 = max(row0, 0), min(row1, src.height)
            if col1 <= col0 or row1 <= row0:
                raise ValueError(f"the window around {lon},{lat} does not meet {path}")
            pixels = (col1 - col0) * (row1 - row0)
            if pixels > max_cells:
                raise ValueError(
                    f"window of {pixels} pixels exceeds max_cells={max_cells}; use a coarser "
                    "overview_level or a smaller half_width_m"
                )
            window = Window(col0, row0, col1 - col0, row1 - row0)
            return src.read(window=window).astype("f4"), src.window_transform(window)

    errors: list[BaseException] = []

    def permanent(exc: BaseException) -> bool:
        """A window off the tile, a missing file or a denial will not change on a retry."""
        if isinstance(exc, (ValueError, *PERMANENT_ERRORS)):
            errors.append(exc)
            return True
        return False

    result = with_retries(attempt, path, retries=retries, backoff=2.0, is_permanent=permanent)
    if errors:
        raise errors[0]
    if result is None:  # pragma: no cover - only reachable with retries < 1
        raise FileNotFoundError(path)
    data, transform = result
    data[data == NODATA] = np.nan
    ys = transform.f + transform.e * (np.arange(data.shape[1]) + 0.5)
    xs = transform.c + transform.a * (np.arange(data.shape[2]) + 0.5)
    logger.debug(f"read {data.shape} pixels of {tile.id} ({tile.year})")
    return xr.Dataset(
        {name: (("y", "x"), data[k]) for k, name in enumerate(BANDS)},
        coords={"y": ys, "x": xs},
        attrs={
            "crs": tile.crs,
            "year": tile.year,
            "license": LICENSE,
            "license_note": LICENSE_NOTE,
            "attribution": ATTRIBUTION,
            "citation": CITATION,
            "source": tile.href,
            "comment": (
                "Height is relative to the terrain and only meaningful where presence is above a "
                "threshold; presence is uncalibrated; the count band is a sum, not a probability."
            ),
        },
    )


def summarise(bands: "xr.Dataset", presence_threshold: float = PRESENCE_THRESHOLD) -> dict:
    """Built share, mean height and building count of a window.

    Valid pixels are those where all three bands have data. A pixel is built when its presence
    is at least ``presence_threshold``.

    Returns:
        ``built_share`` (built / valid pixels), ``mean_height_m`` (over built pixels, NaN when
        none), ``mean_height_all_m`` (height of built pixels, zero elsewhere, averaged over valid
        pixels: building volume per ground area, m3 m-2), ``buildings`` (sum of the count band
        over valid pixels) and ``valid_pixels``. A window with no valid pixel gives NaN shares
        and heights, 0 buildings and 0 valid pixels.
    """
    count, height, presence = (bands[name].values for name in BANDS)
    valid = np.isfinite(count) & np.isfinite(height) & np.isfinite(presence)
    n_valid = int(valid.sum())
    if n_valid == 0:
        return {
            "built_share": math.nan,
            "mean_height_m": math.nan,
            "mean_height_all_m": math.nan,
            "buildings": 0.0,
            "valid_pixels": 0,
        }
    built = valid & (presence >= presence_threshold)
    return {
        "built_share": float(built.sum() / n_valid),
        "mean_height_m": float(height[built].mean()) if built.any() else math.nan,
        "mean_height_all_m": float(np.where(built, height, 0.0)[valid].sum() / n_valid),
        "buildings": float(count[valid].sum()),
        "valid_pixels": n_valid,
    }
