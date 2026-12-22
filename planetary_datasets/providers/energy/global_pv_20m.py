"""Global annual 20 m solar PV maps 2019-2022 (Li et al. 2025, Sci Data 12, 637).

Zenodo 10.5281/zenodo.10684793, licence CC BY 4.0. The source is one zip per year of
~490 GeoTIFF tiles named ``ty<sub-zoning id>_<year>.tif``, each in its own UTM zone (value
1 = PV, 255 = nodata). The zips are deflated archives, so they cannot be referenced in
place; the tiles are re-encoded losslessly as Cloud Optimized GeoTIFFs and archived once::

    bkr/obs/energy/global_pv_20m/<year>/ty<id>_<year>.tif
    bkr/obs/energy/global_pv_20m/tile_index_<year>.parquet   (footprints, CRS, PV pixel counts)

Existing tiles are never overwritten.
"""

from __future__ import annotations

import os
import re
import tempfile
import zipfile
from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa

from planetary_datasets.common.vector_archive import _fs, _join, write_archive
from planetary_datasets.config import get_config

PREFIX = "bkr/obs/energy/global_pv_20m"
RECORD = "https://zenodo.org/records/10684793"
YEARS = (2019, 2020, 2021, 2022)
ZIP_MD5 = {
    2019: "a2708dec2442964d718bdc47485916b8",
    2020: "9b6465a4062079f28dbbef2e08f5baab",
    2021: "a2b429886785207f3572887061b22238",
    2022: "7d8e6ac97468b97ddac4c8b10640eea7",
}
TILE_RE = re.compile(r"ty(\d+)_(\d{4})\.tif$")
LICENSE_TEXT = """\
Li, A., Liu, L., Li, S. et al. (2024). Global Photovoltaic Solar Panel Dataset from 2019 to
2022. Zenodo, https://doi.org/10.5281/zenodo.10684793 (record https://zenodo.org/records/10684793).
Licence stated on the Zenodo record: Creative Commons Attribution 4.0 International
(CC-BY-4.0, https://creativecommons.org/licenses/by/4.0/legalcode).
Paper (CC BY 4.0): Li, A., Liu, L., Li, S. et al. Global photovoltaic solar panel dataset from
2019 to 2022. Sci Data 12, 637 (2025). https://doi.org/10.1038/s41597-025-04985-y
Files here are lossless re-encodings (Cloud Optimized GeoTIFF, deflate); values unchanged.
"""
ATTRS = {
    "license": "CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/), stated on the Zenodo record",
    "source": "Zenodo record 10684793, Li et al. (2024), annual 20 m global PV maps",
    "source_url": RECORD,
    "citation": (
        "Li, A., Liu, L., Li, S. et al. Global photovoltaic solar panel dataset from 2019 to 2022. "
        "Sci Data 12, 637 (2025). doi:10.1038/s41597-025-04985-y; dataset doi:10.5281/zenodo.10684793"
    ),
    "attribution": "Li, Liu, Li et al. (2025), CC BY 4.0",
    "values": "1 = solar PV panel, 255 = nodata (not PV)",
    "resolution_m": "20",
    "crs": "per tile (UTM), see tile index column utm_crs",
}

SCHEMA = pa.schema(
    [
        ("tile_id", pa.int32()),
        ("year", pa.int16()),
        ("path", pa.string()),
        ("utm_crs", pa.string()),
        ("left", pa.float64()),
        ("bottom", pa.float64()),
        ("right", pa.float64()),
        ("top", pa.float64()),
        ("width", pa.int32()),
        ("height", pa.int32()),
        ("pv_pixels", pa.int64()),
        ("pv_area_km2", pa.float64()),
        ("bytes", pa.int64()),
        ("geometry", pa.binary()),
    ]
)


def convert_tile(src: str, dst: str) -> dict:
    """Re-encode one tile as a deflate COG and describe it.

    Args:
        src: Source GeoTIFF.
        dst: Output COG path.

    Returns:
        Index fields: ``utm_crs``, native bounds, ``width``, ``height``, ``pv_pixels`` and the
        WGS84 footprint WKB.
    """
    import numpy as np
    import rasterio
    from rasterio.shutil import copy
    from rasterio.warp import transform_bounds
    from shapely.geometry import box

    with rasterio.open(src) as r:
        pv = 0
        for _, win in r.block_windows(1):
            pv += int(np.count_nonzero(r.read(1, window=win) == 1))
        b = r.bounds
        wgs = transform_bounds(r.crs, "EPSG:4326", *b)
        info = {
            "utm_crs": r.crs.to_string(),
            "left": b.left,
            "bottom": b.bottom,
            "right": b.right,
            "top": b.top,
            "width": r.width,
            "height": r.height,
            "pv_pixels": pv,
            "geometry": box(*wgs).wkb,
        }
        copy(r, dst, driver="COG", compress="DEFLATE", predictor=2, overview_resampling="nearest")
    return info


def _geo_meta(table: pa.Table) -> pa.Table:
    import json

    from pyproj import CRS

    geo = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": ["Polygon"],
                "crs": CRS.from_epsg(4326).to_json_dict(),
            }
        },
    }
    return table.replace_schema_metadata({b"geo": json.dumps(geo).encode()})


def archive_year(zip_path: str, year: int, config=None, workers: int = 2) -> str:
    """Convert and upload one year's tiles, then write its tile index.

    Args:
        zip_path: Local Zenodo ``<year>.zip``.
        year: Year of the zip.
        config: Configuration override.
        workers: Parallel tile conversions.

    Returns:
        The index path written; raises ``FileExistsError`` if the index already exists.
        Tiles already present are not overwritten (a re-run after a crash resumes).
    """
    config = config or get_config()
    fs = _fs(config)
    root = config.store_path(PREFIX)
    index_path = _join(root, f"tile_index_{year}.parquet")
    if fs.exists(index_path):
        raise FileExistsError(index_path)
    fs.makedirs(_join(root, str(year)), exist_ok=True)
    with zipfile.ZipFile(zip_path) as zf:
        members = sorted(
            (
                m
                for m in zf.infolist()
                if (g := TILE_RE.search(m.filename)) and int(g.group(2)) == year
            ),
            key=lambda m: m.filename,
        )
    scratch = config.scratch_dir
    scratch.mkdir(parents=True, exist_ok=True)

    def one(m):
        tile = int(TILE_RE.search(m.filename).group(1))
        name = f"ty{tile}_{year}.tif"
        target = _join(_join(root, str(year)), name)
        with tempfile.TemporaryDirectory(dir=scratch) as tmp:
            src = os.path.join(tmp, "src.tif")
            dst = os.path.join(tmp, "dst.tif")
            with zipfile.ZipFile(zip_path) as z, z.open(m) as fi, open(src, "wb") as fo:
                while chunk := fi.read(1 << 22):
                    fo.write(chunk)
            info = convert_tile(src, dst)
            if fs.exists(target):
                size = fs.info(target)["size"]
            else:
                fs.put(dst, target)
                size = os.path.getsize(dst)
        return {
            "tile_id": tile,
            "year": year,
            "path": f"{year}/{name}",
            "pv_area_km2": info["pv_pixels"] * 400e-6,
            "bytes": size,
            **info,
        }

    with ThreadPoolExecutor(workers) as pool:
        rows = list(pool.map(one, members))
    table = _geo_meta(pa.Table.from_pylist(rows, schema=SCHEMA))
    attrs = {
        "title": f"Global annual 20 m PV map tile index, {year}",
        **ATTRS,
        "year": str(year),
        "tiles": str(len(rows)),
        "pv_area_km2": f"{sum(r['pv_area_km2'] for r in rows):.1f}",
        "source_zip_md5": ZIP_MD5.get(year, ""),
    }
    return write_archive(
        table, PREFIX, f"tile_index_{year}.parquet", attrs, {"LICENSE.txt": LICENSE_TEXT}, config
    )


def tile_index(year: int, config=None):
    """Tile index of one year as a GeoDataFrame (EPSG:4326 footprints)."""
    import geopandas as gpd

    from planetary_datasets.common.vector_archive import open_archive

    with open_archive(PREFIX, f"tile_index_{year}.parquet", config) as f:
        return gpd.read_parquet(f)


def open_tile(year: int, tile_id: int, config=None):
    """Open one archived tile with rasterio (``/vsis3`` or local path)."""
    import rasterio

    config = config or get_config()
    path = _join(config.store_path(PREFIX), f"{year}/ty{tile_id}_{year}.tif")
    return rasterio.open(path.replace("s3://", "/vsis3/", 1) if path.startswith("s3://") else path)
