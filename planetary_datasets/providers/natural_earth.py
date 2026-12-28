"""Natural Earth 1:10m land polygons as one GeoParquet file, for landfall detection.

A small static asset, not a time series: the ``ne_10m_land`` shapefile (about 3 MB zipped,
one MultiPolygon feature set in WGS84 longitude/latitude) is converted once to GeoParquet
and published as a single object at ``bkr/obs/static/naturalearth/ne_10m_land.parquet``.
Read it with, for example::

    geopandas.read_parquet(
        "s3://us-west-2.opendata.source.coop/bkr/obs/static/naturalearth/ne_10m_land.parquet"
    )

Publishing is idempotent: an existing object is left alone unless ``overwrite`` is set.

Source: https://www.naturalearthdata.com/downloads/10m-physical-vectors/10m-land/

Licence: public domain. Natural Earth states "All versions of Natural Earth raster + vector
map data found on this website are in the public domain. You may use the maps in any manner,
including modifying the content and design ... No permission is needed to use Natural
Earth. Crediting the authors is unnecessary."
(https://www.naturalearthdata.com/about/terms-of-use/)
"""

from __future__ import annotations

import argparse
import io
import os
import pathlib

import geopandas as gpd
import pyarrow.parquet as pq
from loguru import logger
from shapely import MultiPolygon, make_valid

from planetary_datasets.common.download import download_one
from planetary_datasets.config import Config, get_config

LAND_URL = "https://naciscdn.org/naturalearth/10m/physical/ne_10m_land.zip"
STORE_PREFIX = "bkr/obs/static/naturalearth/ne_10m_land.parquet"
LICENSE = (
    "Public domain. Natural Earth: no permission is needed to use the data and crediting "
    "the authors is unnecessary. https://www.naturalearthdata.com/about/terms-of-use/"
)


def _polygons(geometry) -> list:
    """The Polygon members of a geometry, flattening multi-part and collection types."""
    if geometry.geom_type == "Polygon":
        return [geometry]
    if hasattr(geometry, "geoms"):
        return [polygon for part in geometry.geoms for polygon in _polygons(part)]
    return []


def _repair(index, geometry):
    """``make_valid`` keeping only the polygonal parts; the original if none remain.

    ``make_valid`` can return a collection with lines or points where a polygon touches
    itself. Those parts are dropped and logged with the feature ``index``; a feature is
    never dropped, so one with no polygonal part left keeps its original geometry.
    """
    fixed = make_valid(geometry)
    polygons = _polygons(fixed)
    if not polygons:
        logger.warning(
            f"feature {index}: make_valid gave {fixed.geom_type} with no polygon; kept original"
        )
        return geometry
    dropped = sorted(
        {part.geom_type for part in getattr(fixed, "geoms", [fixed])} - {"Polygon", "MultiPolygon"}
    )
    if dropped:
        logger.warning(f"feature {index}: make_valid also gave {dropped}; dropped those parts")
    else:
        logger.info(f"feature {index}: repaired with make_valid")
    return polygons[0] if len(polygons) == 1 else MultiPolygon(polygons)


def land_to_geoparquet(archive: str | os.PathLike, dest: str | os.PathLike) -> gpd.GeoDataFrame:
    """Convert the ``ne_10m_land`` zip to a GeoParquet file at ``dest``.

    Args:
        archive: Path of ``ne_10m_land.zip``.
        dest: GeoParquet file to write.

    Returns:
        The polygons as read.

    Raises:
        ValueError: If the archive holds no features or is not in EPSG:4326.

    Invalid geometries are repaired with ``make_valid`` (polygonal parts only, logged).
    The licence and source URL are written into the file's schema metadata.
    """
    land = gpd.read_file(f"zip://{pathlib.Path(archive).resolve()}")
    if land.empty:
        raise ValueError(f"{archive} holds no features")
    if land.crs is None or land.crs.to_epsg() != 4326:
        raise ValueError(f"expected EPSG:4326, got {land.crs}")
    column = land.geometry.name
    for index in land.index[~land.geometry.is_valid]:
        land.at[index, column] = _repair(index, land.at[index, column])
    pathlib.Path(dest).parent.mkdir(parents=True, exist_ok=True)
    buffer = io.BytesIO()
    land.to_parquet(buffer, compression="zstd")
    table = pq.read_table(io.BytesIO(buffer.getvalue()))
    metadata = {
        **(table.schema.metadata or {}),
        b"license": LICENSE.encode(),
        b"source": LAND_URL.encode(),
    }
    pq.write_table(table.replace_schema_metadata(metadata), dest, compression="zstd")
    return land


def publish(local: str | os.PathLike, config: Config | None = None, overwrite: bool = False) -> str:
    """Put the GeoParquet file at :data:`STORE_PREFIX`. Returns its path or URI.

    An object that already exists is kept unless ``overwrite`` is true.
    """
    import fsspec

    config = config if config is not None else get_config()
    target = config.store_path(STORE_PREFIX)
    if config.use_local_store:
        fs = fsspec.filesystem("file")
        fs.makedirs(str(pathlib.Path(target).parent), exist_ok=True)
    else:
        fs = fsspec.filesystem("s3", **config.fsspec_storage_options())
    if fs.exists(target) and not overwrite:
        logger.info(f"{target} exists, not replacing")
        return target
    fs.put_file(str(local), target)
    logger.info(f"published {target}")
    return target


def main(argv: list[str] | None = None) -> None:
    """Download, convert and publish the land polygons into ``--work`` and the store."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--work", required=True, help="empty scratch directory")
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args(argv)
    work = pathlib.Path(args.work)
    archive = download_one(LAND_URL, work / "ne_10m_land.zip")
    if archive is None:
        raise RuntimeError(f"could not download {LAND_URL}")
    local = work / "ne_10m_land.parquet"
    land = land_to_geoparquet(archive, local)
    logger.info(f"{len(land)} land polygons")
    publish(local, overwrite=args.overwrite)


if __name__ == "__main__":
    main()
