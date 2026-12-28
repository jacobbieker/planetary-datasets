"""Helpers shared by the in-place imagery readers: parquet indexes, boxes and COG windows."""

from __future__ import annotations

import contextlib
import os
from collections.abc import Sequence

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import rasterio
from rasterio.merge import merge
from rasterio.transform import Affine
from rasterio.warp import transform_bounds

from planetary_datasets.common.download import url_status

GDAL_ENV = {
    "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR",
    "CPL_VSIL_CURL_ALLOWED_EXTENSIONS": ".tif,.tiff,.vrt",
    "GDAL_HTTP_MULTIRANGE": "YES",
}


def check_bbox(bbox: Sequence[float]) -> None:
    """Raise ``ValueError`` unless ``bbox`` is (west, south, east, north) with positive extent."""
    west, south, east, north = bbox
    if not (west < east and south < north):
        raise ValueError(f"bbox must be (west, south, east, north), got {tuple(bbox)}")


def _group_may_match(group, names: Sequence[str], filters: Sequence[tuple]) -> bool:
    """False only when the row group's min/max statistics prove no row can pass ``filters``."""
    for column, op, value in filters:
        stats = group.column(names.index(column)).statistics
        if stats is None or not stats.has_min_max:
            continue
        low, high = stats.min, stats.max
        if op == ">=" and high < value:
            return False
        if op == "<=" and low > value:
            return False
        if op == "in" and not any(low <= v <= high for v in value):
            return False
    return True


def _row_mask(table: pa.Table, filters: Sequence[tuple]) -> pa.ChunkedArray | None:
    """Boolean mask of the rows passing every ``(column, op, value)`` filter."""
    mask = None
    for column, op, value in filters:
        if op == "in":
            test = pc.is_in(table[column], value_set=pa.array(list(value), table[column].type))
        elif op == ">=":
            test = pc.greater_equal(table[column], pa.scalar(value, table[column].type))
        elif op == "<=":
            test = pc.less_equal(table[column], pa.scalar(value, table[column].type))
        else:
            raise ValueError(f"unknown filter operator {op!r}")
        mask = test if mask is None else pc.and_(mask, test)
    return mask


def read_index(
    source: str | os.PathLike,
    columns: Sequence[str],
    filters: Sequence[tuple[str, str, object]] | None = None,
) -> pa.Table:
    """The ``columns`` of a parquet index at an HTTP(S) URL (range-read) or a local path.

    ``filters`` are ANDed ``(column, op, value)`` tests with ``op`` one of ``">="``, ``"<="``
    and ``"in"`` (a collection). Row groups whose min/max statistics rule a filter out are never
    fetched, and the surviving rows are filtered in memory, so only the matching column chunks
    cross the network. Without ``filters`` the whole of ``columns`` is read.
    """
    if str(source).startswith("http"):
        import fsspec

        handle = fsspec.filesystem("https").open(str(source), block_size=16 << 20)
    else:
        handle = open(source, "rb")
    with handle:
        if not filters:
            return pq.read_table(handle, columns=list(columns))
        parquet = pq.ParquetFile(handle)
        names = parquet.schema_arrow.names
        wanted = list(dict.fromkeys([*columns, *(f[0] for f in filters)]))
        keep = [
            i
            for i in range(parquet.metadata.num_row_groups)
            if _group_may_match(parquet.metadata.row_group(i), names, filters)
        ]
        if not keep:
            return parquet.schema_arrow.empty_table().select(list(columns))
        table = parquet.read_row_groups(keep, columns=wanted)
        return table.filter(_row_mask(table, filters)).select(list(columns))


def query_bounds(bbox: Sequence[float], crs: str) -> tuple[float, float, float, float]:
    """The box (degrees) as bounds in the projected ``crs``, with densified edges."""
    west, south, east, north = bbox
    return transform_bounds("EPSG:4326", crs, west, south, east, north, densify_pts=21)


def gdal_path(href: str) -> str:
    """The GDAL path of a file: HTTP(S) hrefs go through ``/vsicurl/``, local paths pass."""
    return "/vsicurl/" + href if str(href).startswith("http") else str(href)


def read_window(
    paths: Sequence[str],
    bounds: tuple[float, float, float, float],
    nodata: float,
    dtype: str,
    res: float | tuple[float, float] | None = None,
) -> tuple[np.ndarray, Affine]:
    """Merge the ``bounds`` window of the files in ``paths`` (all in one CRS).

    Files are range-read, and all are closed even if one fails to open. ``res`` defaults to
    the first file's resolution. Returns the ``(band, y, x)`` data and its affine transform.
    """
    with rasterio.Env(**GDAL_ENV), contextlib.ExitStack() as stack:
        sources = [stack.enter_context(rasterio.open(gdal_path(p))) for p in paths]
        return merge(
            sources,
            bounds=bounds,
            nodata=nodata,
            dtype=dtype,
            res=sources[0].res if res is None else res,
        )


def grid(transform: Affine, height: int, width: int) -> tuple[np.ndarray, np.ndarray]:
    """Pixel-centre ``y`` and ``x`` coordinates of a north-up grid."""
    y = transform.f + (np.arange(height) + 0.5) * transform.e
    x = transform.c + (np.arange(width) + 0.5) * transform.a
    return y, x


def check_tile_limit(count: int, max_tiles: int, what: str = "tiles") -> None:
    """Raise ``ValueError`` before any request when a box needs more than ``max_tiles`` ``what``."""
    if count > max_tiles:
        raise ValueError(
            f"the box covers {count} {what}, more than the limit of {max_tiles}; use a smaller box"
        )


def probe_tiles(
    frame: pd.DataFrame,
    ok: Sequence[int] = (200,),
    absent: Sequence[int] = (403, 404),
) -> pd.DataFrame:
    """The rows of ``frame`` whose ``href`` answers a HEAD request with a status in ``ok``.

    Rows answering a status in ``absent`` (tiles the host does not hold) are left out; any other
    status raises ``RuntimeError`` naming the link.
    """
    status = frame["href"].map(url_status)
    odd = status[~status.isin([*ok, *absent])]
    if len(odd):
        raise RuntimeError(f"unexpected status {odd.iloc[0]} for {frame['href'][odd.index[0]]}")
    return frame[status.isin(ok)].reset_index(drop=True)
