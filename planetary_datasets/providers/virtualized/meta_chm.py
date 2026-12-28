"""Meta's DINOv3 Canopy Height Map v2 (CHMv2), read in place from Source Cooperative.

``tge-labs/meta-chm-v2`` repackages Meta's global ~1.19 m canopy height raster (213,109 Web
Mercator COG tiles, 23.8 TB) and publishes a multiscale GeoZarr as a virtual Icechunk store,
``zarr/chm.zarr.icechunk``: one group per level, ``1x`` (1.19 m) ... ``64x`` (76.4 m), whose
chunks are byte ranges of the COGs in the same bucket. Nothing is copied. Each level holds
``chm`` (uint8, metres, ``y`` and ``x``, 512 x 512 chunks) in EPSG:3857 on the global grid
of 2^25 / factor cells, and ``spatial_ref`` with its ``GeoTransform``. There are no ``x`` and
``y`` coordinate arrays (at 1x they would be 268 MB each): :func:`read_window` computes them for
the window it returns.

Values are canopy height in whole metres, 0 to 254. **0 means a height of zero and also "no
data"**: the source has no nodata value, and a cell with no tile reads as 0 as well. To tell a
treeless cell from an absent tile use :func:`has_tile` (an absent chunk at the 64x level, which is
one 39 km tile) or the tile index. 255 does not occur.

Acquisition. The height of each tile comes from imagery of different dates;
:func:`acquisition_window`
reads the per-tile start, end and count from ``acq_dates.parquet`` (tiles without a date have
none).

Relation to the ETH canopy height. The ETH global canopy top height 2020 (Lang et al. 2023, 10 m,
a copy of which is in ``bkr/obs/landcover/eth_canopy_height_2020.icechunk``) is another model on
another date and grid (10 m, EPSG:4326, 255 nodata). CHMv2 is 1.19 m, with per-tile imagery dates
spread over several years rather than a single year, and is read in place. They are two products,
not versions of one, so neither replaces the other. Meta also publishes 10 m aggregates of CHMv2
(``..._10m_mean`` and ``..._10m_p95``, nodata 255, 722 GB each) in its own bucket
``s3://dataforgood-fb-data/forests/v2/global/``; those are not read here.

Licence (the ``license`` attr says so): the repackager's ``LICENSE`` states CC-BY-4.0 for the
data and the repackaging, crediting
Meta (Data for Good) and Taylor Geospatial Engine Labs. Meta's own pages and bucket do not state
the data licence (checked 2026-12-27), so the CC-BY-4.0 rests on that statement. Cite Tolan et al.
(2024), https://arxiv.org/abs/2304.07213, and Brandt et al. (2026), CHMv2,
https://arxiv.org/abs/2603.06382.

Usage::

    from planetary_datasets.providers.virtualized import meta_chm

    repo = meta_chm.open_repo()
    ds = meta_chm.open_level(repo, factor=64)              # 76 m, whole globe, lazy
    tile = meta_chm.read_window(ds, west=13.3, south=52.45, east=13.45, north=52.55)
    height = meta_chm.sample(ds, lon=[13.38], lat=[52.5])
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Sequence

import numpy as np
from loguru import logger

from planetary_datasets.common.download import PERMANENT_ERRORS, with_retries

if TYPE_CHECKING:
    import icechunk
    import xarray as xr

BUCKET = "us-west-2.opendata.source.coop"
REGION = "us-west-2"
STORE_PREFIX = "tge-labs/meta-chm-v2/zarr/chm.zarr.icechunk"
CONTAINER = f"s3://{BUCKET}/"
ACQ_DATES_URL = f"s3://{BUCKET}/tge-labs/meta-chm-v2/acq_dates.parquet"
FACTORS = (1, 2, 4, 8, 16, 32, 64)
#: Tile zoom of the quadkeys of the tile index and the acquisition table.
TILE_ZOOM = 10
RADIUS = 6378137.0
#: Half the width of the Web Mercator world: the extent of the grid is +-this in x and y.
ORIGIN = math.pi * RADIUS
#: Latitude at which Web Mercator ends.
MAX_LAT = 85.0511287798066
LICENSE = "CC-BY-4.0 (repackager-stated; unverified upstream)"
_STALE = "checksum of the object owning the virtual chunk has changed"
MAX_BYTES = 256 * 2**20
ATTRIBUTION = (
    "Canopy height: Meta (Data for Good), DINOv3 CHMv2; "
    "cloud-native repackaging by Taylor Geospatial Engine Labs"
)
CITATION = (
    "Tolan, J., et al. (2024). Very high resolution canopy height maps from RGB imagery using "
    "self-supervised vision transformer and convolutional decoder trained on aerial lidar. "
    "Remote Sensing of Environment, https://arxiv.org/abs/2304.07213; Brandt, J., et al. "
    "(2026). CHMv2: Improvements in Global Canopy Height Mapping using DINOv3, "
    "https://arxiv.org/abs/2603.06382"
)
ATTRS = {
    "title": "Meta DINOv3 Canopy Height Map v2 (ml3), virtual references to COGs",
    "license": LICENSE,
    "license_note": (
        "CC-BY-4.0 as stated by the repackager (tge-labs/meta-chm-v2 LICENSE) for Meta's data and "
        "the repackaging; credit both Meta (Data for Good) and Taylor Geospatial Engine Labs, "
        "link the licence and indicate changes. Meta's own pages do not state the licence; "
        "the AWS registry entry for Meta's v1 "
        "canopy height maps states CC BY 4.0, which only corroborates."
    ),
    "attribution": ATTRIBUTION,
    "citation": CITATION,
    "doi": "",
    "references": "arXiv:2304.07213; arXiv:2603.06382",
    "units": "m",
    "nodata": "none: 0 is both zero height and no data; cells without a tile read as 0",
    "crs": "EPSG:3857",
    "comment": "Read in place: chunks are byte ranges of the publisher's Cloud-Optimized GeoTIFFs.",
}


class StaleReference(RuntimeError):
    """A reference whose source COG has been replaced since the store was built."""


def open_repo(*, retries: int = 4) -> "icechunk.Repository":
    """Open the published store read-only and anonymously, authorising its S3 container.

    Args:
        retries: Attempts before the last error is raised.

    Raises:
        RuntimeError: If the repository does not list the bucket as a virtual chunk container.
    """
    import icechunk

    def attempt() -> "icechunk.Repository":
        storage = icechunk.s3_storage(
            bucket=BUCKET, prefix=STORE_PREFIX, region=REGION, anonymous=True
        )
        return icechunk.Repository.open(
            storage,
            authorize_virtual_chunk_access=icechunk.containers_credentials(
                {CONTAINER: icechunk.s3_anonymous_credentials()}
            ),
        )

    repo = with_retries(attempt, f"s3://{BUCKET}/{STORE_PREFIX}", retries=retries, backoff=2.0)
    if repo is None:
        raise FileNotFoundError(f"s3://{BUCKET}/{STORE_PREFIX}")
    if CONTAINER not in (repo.config.virtual_chunk_containers or {}):
        raise RuntimeError(f"{STORE_PREFIX} has no virtual chunk container for {CONTAINER}")
    return repo


def open_level(repo: "icechunk.Repository", factor: int = 64) -> "xr.Dataset":
    """One level of the pyramid as a lazy Dataset with ``chm`` on ``y`` and ``x``.

    Args:
        repo: From :func:`open_repo` (or a local repository of the same layout).
        factor: ``1`` (1.19 m) to ``64`` (76.4 m), a power of two.

    Returns:
        ``chm`` as uint8 metres with no coordinate arrays, and the licence, attribution and
        citation attributes. ``ds.attrs["GeoTransform"]`` is the level's affine transform.
    """
    import xarray as xr

    if factor not in FACTORS:
        raise ValueError(f"factor must be one of {FACTORS}, not {factor}")
    ds = xr.open_zarr(
        repo.readonly_session("main").store,
        group=f"{factor}x",
        consolidated=False,
        chunks=None,
        mask_and_scale=False,
    )
    ds = ds[["chm"]]
    ds.attrs.update(ATTRS)
    ds.attrs["factor"] = factor
    ds.attrs["GeoTransform"] = _transform(repo, factor)
    return ds


def _transform(repo: "icechunk.Repository", factor: int) -> str:
    """The ``GeoTransform`` string of a level's ``spatial_ref``."""
    import zarr

    group = zarr.open_group(repo.readonly_session("main").store, mode="r")[f"{factor}x"]
    return str(group["spatial_ref"].attrs["GeoTransform"])


def geotransform(ds: "xr.Dataset") -> tuple[float, float, float, float]:
    """``(x0, dx, y0, dy)`` of a level: the top-left corner and the cell size (``dy`` < 0)."""
    values = [float(v) for v in ds.attrs["GeoTransform"].split()]
    return values[0], values[1], values[3], values[5]


def lonlat_to_xy(lon: Sequence[float] | np.ndarray, lat: Sequence[float] | np.ndarray):
    """Web Mercator metres of longitudes and latitudes (degrees).

    Raises:
        ValueError: For a latitude beyond the 85.05 degrees where Web Mercator ends.
    """
    lon = np.asarray(lon, dtype="f8")
    lat = np.asarray(lat, dtype="f8")
    if np.any(np.abs(lat) > MAX_LAT):
        raise ValueError(f"latitude beyond +-{MAX_LAT}, where Web Mercator ends")
    x = np.radians(lon) * RADIUS
    y = np.log(np.tan(np.pi / 4 + np.radians(lat) / 2)) * RADIUS
    return x, y


def _window_indices(ds: "xr.Dataset", west, south, east, north) -> tuple[slice, slice]:
    """Row and column slices of the cells whose centres lie in the box."""
    if west > east:
        raise ValueError("west is east of east: a box across 180 degrees is two reads")
    x0, dx, y0, dy = geotransform(ds)
    (xmin, xmax), (ymin, ymax) = lonlat_to_xy([west, east], [south, north])
    cols = (np.ceil((xmin - x0) / dx - 0.5), np.floor((xmax - x0) / dx - 0.5))
    rows = (np.ceil((ymax - y0) / dy - 0.5), np.floor((ymin - y0) / dy - 0.5))
    size_y, size_x = ds["chm"].shape
    col0, col1 = max(int(cols[0]), 0), min(int(cols[1]), size_x - 1)
    row0, row1 = max(int(rows[0]), 0), min(int(rows[1]), size_y - 1)
    return slice(row0, row1 + 1), slice(col0, col1 + 1)


def read_window(
    ds: "xr.Dataset",
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    retries: int = 4,
    max_bytes: int = MAX_BYTES,
) -> "xr.DataArray":
    """Read the cells whose centres lie in a longitude/latitude box, with ``x`` and ``y`` in metres.

    Args:
        ds: From :func:`open_level`.
        west: West edge, degrees east.
        south: South edge, degrees north.
        east: East edge.
        north: North edge.
        retries: Attempts for transient read errors.
        max_bytes: The largest window to read (one byte per cell).

    Raises:
        ValueError: If the window is larger than ``max_bytes``; read a coarser level.
        StaleReference: If a source COG was replaced after the store was built; not retried.

    Returns:
        uint8 canopy height (metres; 0 also means no data) on EPSG:3857 cell-centre
        coordinates, ``y`` descending. A box with no cell centre gives an empty array.
    """
    rows, cols = _window_indices(ds, west, south, east, north)
    x0, dx, y0, dy = geotransform(ds)
    cells = (rows.stop - rows.start) * (cols.stop - cols.start)
    if cells > max_bytes:
        factor = ds.attrs.get("factor")
        raise ValueError(
            f"window of {cells} cells exceeds max_bytes={max_bytes} at the {factor}x level; "
            "read a coarser level or a smaller box, or raise max_bytes"
        )
    block = ds["chm"].isel(y=rows, x=cols)

    stale: list[BaseException] = []

    def permanent(exc: BaseException) -> bool:
        """A replaced source file is not going to come back on a retry."""
        if _STALE in str(exc):
            stale.append(exc)
            return True
        return isinstance(exc, PERMANENT_ERRORS)

    result = with_retries(
        block.load, "chm window", retries=retries, backoff=2.0, is_permanent=permanent
    )
    if stale:
        raise StaleReference(
            f"a source COG of the {ds.attrs.get('factor')}x level was replaced since the store "
            f"was built: {stale[0]}"
        ) from stale[0]
    if result is None:  # pragma: no cover - a permanent error from the store
        raise FileNotFoundError("chm window")
    ys = y0 + dy * (np.arange(rows.start, rows.stop) + 0.5)
    xs = x0 + dx * (np.arange(cols.start, cols.stop) + 0.5)
    logger.debug(f"read {result.shape} cells of the {ds.attrs.get('factor')}x level")
    return result.assign_coords(y=("y", ys), x=("x", xs))


def sample(ds: "xr.Dataset", lon: Sequence[float], lat: Sequence[float]) -> np.ndarray:
    """Canopy height (m) of the cell containing each point.

    Longitudes are wrapped to [-180, 180). 0 is returned as 0 and cannot be told from no data;
    see :func:`has_tile`. NaN marks a point that falls outside the level's grid.

    Raises:
        ValueError: For a latitude beyond 85.05 degrees, where Web Mercator ends.
    """
    x0, dx, y0, dy = geotransform(ds)
    lon = (np.asarray(lon, dtype="f8") + 180.0) % 360.0 - 180.0
    x, y = lonlat_to_xy(lon, lat)
    col = np.floor((x - x0) / dx).astype("i8")
    row = np.floor((y - y0) / dy).astype("i8")
    size_y, size_x = ds["chm"].shape
    inside = (col >= 0) & (col < size_x) & (row >= 0) & (row < size_y)
    out = np.full(np.shape(x), np.nan)
    if inside.any():
        picked = ds["chm"].isel(y=("pt", row[inside]), x=("pt", col[inside])).values
        out[inside] = picked
    return out


def quadkey(lon: float, lat: float, zoom: int = TILE_ZOOM) -> str:
    """Bing quadkey of the tile at ``zoom`` that contains a point."""
    x, y = lonlat_to_xy([lon], [lat])
    tiles = 2**zoom
    size = 2 * ORIGIN / tiles
    tx = min(int((x[0] + ORIGIN) // size), tiles - 1)
    ty = min(int((ORIGIN - y[0]) // size), tiles - 1)
    digits = []
    for level in range(zoom, 0, -1):
        mask = 1 << (level - 1)
        digits.append(str((1 if tx & mask else 0) + (2 if ty & mask else 0)))
    return "".join(digits)


def has_tile(
    repo: "icechunk.Repository", lon: float, lat: float, *, level: "xr.Dataset | None" = None
) -> bool:
    """Whether the source has a tile (a reference at the 64x level) where the point is.

    A cell with no tile reads as 0, as a treeless cell does; this tells them apart. In the
    published store a 64x chunk of 512 cells is one 39 km tile; the chunk size is read from the
    store.

    Args:
        repo: From :func:`open_repo`.
        lon: Longitude, degrees east.
        lat: Latitude, degrees north.
        level: The 64x level from :func:`open_level`, to avoid reopening it on every call.
    """
    from zarr.core.sync import sync

    ds = level if level is not None else open_level(repo, 64)
    chunk_rows, chunk_cols = ds["chm"].encoding["chunks"]
    x0, dx, y0, dy = geotransform(ds)
    x, y = lonlat_to_xy([(lon + 180.0) % 360.0 - 180.0], [lat])
    col = int((x[0] - x0) // dx) // chunk_cols
    row = int((y[0] - y0) // dy) // chunk_rows
    store = repo.readonly_session("main").store
    return bool(sync(store.exists(f"64x/chm/c/{row}/{col}")))


def acquisition_window(
    quadkeys: Sequence[str], *, source: str = ACQ_DATES_URL
) -> "dict[str, tuple[str | None, str | None, int]]":
    """Imagery acquisition ``(start, end, count)`` of tiles, from ``acq_dates.parquet``.

    Args:
        quadkeys: Quadkeys at zoom 10, e.g. from :func:`quadkey`.
        source: The table's URL (``s3://`` anonymous) or a local path.

    Returns:
        ``{quadkey: (start date, end date, number of acquisitions)}``; dates are ISO strings,
        None where the table has none. A quadkey not in the table is absent.
    """
    import pyarrow.compute as pc
    import pyarrow.dataset as ds_

    if source.startswith("s3://"):
        from pyarrow import fs

        filesystem = fs.S3FileSystem(anonymous=True, region=REGION)
        dataset = ds_.dataset(source.removeprefix("s3://"), filesystem=filesystem, format="parquet")
    else:
        dataset = ds_.dataset(source, format="parquet")
    table = dataset.to_table(filter=pc.field("quadkey").isin(list(quadkeys)))
    return {
        row["quadkey"]: (row["acq_start"], row["acq_end"], int(row["acq_n"]))
        for row in table.to_pylist()
    }
