"""ESA WorldCover 10 m global land cover (2020 v100, 2021 v200) as a tiled Icechunk store.

Source: ``s3://esa-worldcover`` (AWS Open Data, eu-central-1, anonymous), one 3 x 3 degree
GeoTIFF per tile (36000 x 36000 px, EPSG:4326, uint8, 11 classes, 0 = no data). Not on
Source Cooperative or dynamical.org at the time of writing (checked 2026-12-22).

Store ``bkr/obs/landcover/esa_worldcover.icechunk``, variable ``map(year, lat, lon)`` uint8 on the
full global 1/12000 degree grid, chunked 3000 x 3000. Only the tiles written so far hold
data; a chunk never written reads as 0 (no data), so the store grows region by region
(CONUS first, then UK/Europe, then the rest of the world) without a rewrite.

The two years come from different algorithm versions (v100 for 2020, v200 for 2021);
the maps are not for change detection, as the producer states.

Licence: CC BY 4.0 (https://registry.opendata.aws/esa-worldcover-vito/, https://esa-worldcover.org).
Attribution: contains modified Copernicus Sentinel data (2020/2021) processed by the ESA
WorldCover consortium.

    python -m planetary_datasets.providers.esa_worldcover --bbox -125 24 -66 50 --years 2021
"""

from __future__ import annotations

import argparse
import math
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import xarray as xr
from loguru import logger

STORE_PREFIX = "bkr/obs/landcover/esa_worldcover.icechunk"
BUCKET = "esa-worldcover"
LICENSE = "CC BY 4.0"
ATTRIBUTION = (
    "Contains modified Copernicus Sentinel data (2020, 2021) processed by the ESA WorldCover "
    "consortium (Zanaga et al.)"
)
#: year -> (product version, bucket prefix)
VERSIONS = {2020: "v100", 2021: "v200"}
PIXELS_PER_DEGREE = 12000
TILE_DEGREES = 3
CHUNK = 3000
CLASSES = {
    10: "tree cover", 20: "shrubland", 30: "grassland", 40: "cropland", 50: "built-up",
    60: "bare / sparse vegetation", 70: "snow and ice", 80: "permanent water bodies",
    90: "herbaceous wetland", 95: "mangroves", 100: "moss and lichen",
}  # fmt: skip


def tile_name(lat0: int, lon0: int, year: int) -> str:
    """Object key of the tile whose south-west corner is ``(lat0, lon0)``."""
    ver = VERSIONS[year]
    code = f"{'N' if lat0 >= 0 else 'S'}{abs(lat0):02d}{'E' if lon0 >= 0 else 'W'}{abs(lon0):03d}"
    return f"{ver}/{year}/map/ESA_WorldCover_10m_{year}_{ver}_{code}_Map.tif"


def tiles_in_bbox(west: float, south: float, east: float, north: float):
    """South-west corners ``(lat0, lon0)`` of every 3-degree tile touching the box."""
    t = TILE_DEGREES
    for lat0 in range(math.floor(south / t) * t, math.ceil(north / t) * t, t):
        for lon0 in range(math.floor(west / t) * t, math.ceil(east / t) * t, t):
            yield lat0, lon0


def create_grid(store, years=tuple(VERSIONS), ppd: int = PIXELS_PER_DEGREE, chunk: int = CHUNK):
    """Write the empty global grid: coordinates, and ``map`` as a never-written (no data) array."""
    import zarr

    nlat, nlon = 180 * ppd, 360 * ppd
    ds = xr.Dataset(
        coords={
            "year": ("year", np.array(years, dtype="int16")),
            "lat": ("lat", 90 - (np.arange(nlat) + 0.5) / ppd, {"units": "degrees_north"}),
            "lon": ("lon", -180 + (np.arange(nlon) + 0.5) / ppd, {"units": "degrees_east"}),
        },
        attrs={
            "title": "ESA WorldCover 10 m land cover",
            "source": "ESA WorldCover (VITO / ESA), s3://esa-worldcover",
            "source_url": "https://registry.opendata.aws/esa-worldcover-vito/",
            "license": LICENSE,
            "attribution": ATTRIBUTION,
            "versions": "2020: v100, 2021: v200 (different algorithm versions)",
            "Conventions": "CF-1.8",
        },
    )
    ds.to_zarr(store, mode="w", consolidated=False)
    root = zarr.open_group(store, mode="r+")
    root.create_array(
        "map",
        shape=(len(years), nlat, nlon),
        chunks=(1, chunk, chunk),
        dtype="uint8",
        fill_value=0,
        dimension_names=("year", "lat", "lon"),
        attributes={
            "long_name": "ESA WorldCover land cover class",
            "flag_values": list(CLASSES),
            "flag_meanings": " ".join(
                v.replace(" / ", "_").replace(" ", "_") for v in CLASSES.values()
            ),
            "comment": "0 = no data (tile not ingested or no coverage)",
        },
    )


def read_tile(src: str, ppd: int = PIXELS_PER_DEGREE, rows: int = CHUNK):
    """Yield ``(row_offset, block)`` of a tile GeoTIFF in horizontal strips."""
    import rasterio
    from rasterio.windows import Window

    env = {"AWS_NO_SIGN_REQUEST": "YES", "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR"}
    with rasterio.Env(**env), rasterio.open(src) as f:
        t = TILE_DEGREES * ppd
        if (f.height, f.width) != (t, t):
            raise ValueError(f"{src}: expected {t}x{t}, got {f.height}x{f.width}")
        for r0 in range(0, f.height, rows):
            h = min(rows, f.height - r0)
            yield r0, f.read(1, window=Window(0, r0, f.width, h))


def write_tile(
    store, lat0: int, lon0: int, year: int, src: str, years, ppd=PIXELS_PER_DEGREE
) -> int:
    """Write one tile into ``store`` at its place on the global grid; returns pixels written."""
    import zarr

    arr = zarr.open_group(store, mode="r+")["map"]
    y = list(years).index(year)
    c0 = (lon0 + 180) * ppd
    r_top = (90 - (lat0 + TILE_DEGREES)) * ppd
    n = 0
    for r0, block in read_tile(src, ppd, arr.chunks[1]):
        arr[y, r_top + r0 : r_top + r0 + block.shape[0], c0 : c0 + block.shape[1]] = block
        n += block.size
    return n


def run(
    repo,
    bbox,
    years=tuple(VERSIONS),
    workers: int = 2,
    base: str = f"s3://{BUCKET}/",
    ppd: int = PIXELS_PER_DEGREE,
    chunk: int = CHUNK,
) -> int:
    """Create the store if empty, then write each tile of ``bbox`` for ``years``, per tile batch."""
    from rasterio.errors import RasterioIOError

    from planetary_datasets.common.store import has_committed_data

    all_years = tuple(VERSIONS)
    if not has_committed_data(repo):
        session = repo.writable_session("main")
        create_grid(session.store, all_years, ppd, chunk)
        session.commit("create global WorldCover grid (no tiles yet)")
    total = 0
    for lat0, lon0 in tiles_in_bbox(*bbox):
        todo = [(lat0, lon0, y) for y in years]
        session = repo.writable_session("main")
        store = session.store
        done = 0

        def one(job):
            la, lo, y = job
            try:
                return write_tile(store, la, lo, y, base + tile_name(la, lo, y), all_years, ppd)
            except RasterioIOError as e:  # ocean tiles do not exist; anything else must fail
                logger.info(f"skip {tile_name(la, lo, y)}: {type(e).__name__}")
                return 0

        with ThreadPoolExecutor(workers) as ex:
            done = sum(ex.map(one, todo))
        if done:
            session.commit(f"WorldCover tile lat0={lat0} lon0={lon0} years={list(years)}")
            total += done
        logger.info(f"tile {lat0},{lon0}: {done} px")
    return total


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--bbox", type=float, nargs=4, metavar=("W", "S", "E", "N"), required=True)
    p.add_argument("--years", type=int, nargs="+", default=[2021])
    p.add_argument("--workers", type=int, default=2)
    p.add_argument("--prefix", default=STORE_PREFIX)
    a = p.parse_args(argv)
    from planetary_datasets.config import get_config

    run(get_config().icechunk_repo(a.prefix), a.bbox, a.years, a.workers)


if __name__ == "__main__":
    main()
