"""AlphaEarth Foundations annual satellite embeddings, read in place from Source Cooperative.

``tge-labs/aef`` is an anonymous copy of Google and Google DeepMind's annual Satellite Embedding
dataset: 64-channel signed 8-bit Cloud-Optimized GeoTIFFs, 10 m, one directory per year (2017
to 2025) and UTM zone. Nothing is copied here: this module reads the dataset's own GeoParquet
index to find the files that cover a box, then range-reads just that window through the
``.vrt`` that sits next to each file (the COGs are stored bottom-up; the VRT corrects that).

``read`` returns one array per UTM zone, de-quantised as the dataset README prescribes
(divide by 127.5, square, keep the sign) to values in [-1, 1], with the masked value -128 as NaN.

Licence: CC BY 4.0. Required attribution, exactly as the dataset README states it: "The
AlphaEarth Foundations Satellite Embedding dataset is produced by Google and Google DeepMind."
The copy "is not officially supported by Google". Source: https://source.coop/tge-labs/aef

Environment: ``rasterio``, ``pyarrow`` and ``fsspec`` (HTTP); no credentials.
"""

from __future__ import annotations

import os
import pathlib
from collections.abc import Sequence

import numpy as np
import pandas as pd
import pyarrow.compute as pc
import pyarrow.parquet as pq
import xarray as xr

from planetary_datasets.providers.imagery import _cog

SOURCE_URL = "https://source.coop/tge-labs/aef"
INDEX_URL = "https://data.source.coop/tge-labs/aef/v1/annual/aef_index.parquet"
LICENSE = "CC BY 4.0"
LICENSE_URL = "https://creativecommons.org/licenses/by/4.0/"
ATTRIBUTION = (
    "The AlphaEarth Foundations Satellite Embedding dataset is produced by Google and "
    "Google DeepMind."
)
S3_PREFIX = "VRT://vsis3/us-west-2.opendata.source.coop/"
HTTPS_PREFIX = "https://data.source.coop/"
MASKED = -128
CHANNELS = [f"A{n:02d}" for n in range(64)]
COLUMNS = ["year", "utm_zone", "crs", "wgs84_west", "wgs84_south", "wgs84_east", "wgs84_north"]


def vrt_url(location: str) -> str:
    """The GDAL path of the bottom-up-correcting ``.vrt`` that belongs to an index ``location``.

    Index entries look like ``VRT://vsis3/us-west-2.opendata.source.coop/tge-labs/aef/...tiff``;
    the anonymous HTTPS equivalent is read through ``/vsicurl/``. A local path is returned
    unchanged, or its sibling ``.vrt`` when one exists.
    """
    if location.startswith(S3_PREFIX):
        path = HTTPS_PREFIX + location[len(S3_PREFIX) :]
        return "/vsicurl/" + path.rsplit(".", 1)[0] + ".vrt"
    sibling = pathlib.Path(location).with_suffix(".vrt")
    return str(sibling) if sibling.exists() else location


def find_files(
    bbox: Sequence[float], year: int, index: str | os.PathLike = INDEX_URL
) -> pd.DataFrame:
    """Index rows for the files of ``year`` that intersect ``bbox`` (west, south, east, north).

    The index is read column by column, without geometry, and filtered on the WGS84 bounds.
    A year that is not in the index at all raises ``ValueError`` naming the years it has; a year
    with no file over the box returns an empty frame.
    """
    west, south, east, north = bbox
    _cog.check_bbox(bbox)
    table = _cog.read_index(index, [*COLUMNS, "location"])
    years = sorted(set(table["year"].to_pylist()))
    if year not in years:
        raise ValueError(f"year {year} is not in the index; it has {years}")
    keep = pc.and_(
        pc.equal(table["year"], year),
        pc.and_(
            pc.and_(pc.less(table["wgs84_west"], east), pc.greater(table["wgs84_east"], west)),
            pc.and_(pc.less(table["wgs84_south"], north), pc.greater(table["wgs84_north"], south)),
        ),
    )
    return table.filter(keep).to_pandas().reset_index(drop=True)


def dequantise(values: np.ndarray) -> np.ndarray:
    """Raw int8 embeddings to float32 in [-1, 1]; the masked value -128 becomes NaN."""
    raw = values.astype("float32")
    out = np.sign(raw) * (raw / 127.5) ** 2
    out[values == MASKED] = np.nan
    return out


def read(
    bbox: Sequence[float],
    year: int,
    index: str | os.PathLike = INDEX_URL,
) -> list[xr.DataArray]:
    """The embeddings of ``year`` over ``bbox`` (west, south, east, north in degrees).

    One ``(band, y, x)`` float32 array per UTM zone the box touches, in that zone's CRS at 10 m,
    clipped to the box. ``band`` is ``A00`` to ``A63``. The array carries the licence and
    attribution in ``attrs``. A box with no coverage returns an empty list; a year absent from the
    index raises.
    """
    files = find_files(bbox, year, index)
    arrays = []
    for crs, group in files.groupby("crs"):
        data, transform = _cog.read_window(
            [vrt_url(loc) for loc in group["location"]],
            _cog.query_bounds(bbox, crs),
            nodata=MASKED,
            dtype="int8",
        )
        y, x = _cog.grid(transform, *data.shape[1:])
        array = xr.DataArray(
            dequantise(data),
            dims=("band", "y", "x"),
            coords={"band": CHANNELS, "y": y, "x": x},
            name="embedding",
            attrs={
                "crs": crs,
                "year": year,
                "license": LICENSE,
                "license_url": LICENSE_URL,
                "attribution": ATTRIBUTION,
                "source_url": SOURCE_URL,
                "units": "unit-length embedding component",
            },
        )
        arrays.append(array)
    return arrays


def cache_index(path: str | os.PathLike, index: str = INDEX_URL) -> pathlib.Path:
    """Copy the (78 MB) index without its geometry column to ``path`` for repeated queries."""
    pq.write_table(_cog.read_index(index, [*COLUMNS, "location"]), path)
    return pathlib.Path(path)
