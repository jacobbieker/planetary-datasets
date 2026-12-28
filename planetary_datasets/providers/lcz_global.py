"""Global Local Climate Zone (LCZ) map at 100 m (Demuzere et al. 2022), Zenodo 8419340, v3.

Source: ``https://zenodo.org/records/8419340`` (``lcz_v3.tif``, 1.8 GB, EPSG:4326, uint8, tiled
LZW, ~0.0009 degree, classes 1-17 = LCZ 1-10 built, LCZ A-G natural; 0 = no data). The optional
``lcz_filter_v3.tif`` is the LCZ map after the majority filter. Not on Source Cooperative or
dynamical.org (full catalogue checked 2026-12-22), and CC BY, so it is copied (one 1.8 GB file).

Store ``bkr/obs/landcover/lcz_global_v3.icechunk``: ``lcz(lat, lon)`` and ``lcz_filter(lat, lon)``
uint8 (0 = no data) on the source grid, chunks 2048 x 2048.

Licence: CC BY 4.0 (Zenodo record 8419340, ``license.id = cc-by-4.0``).
Citation: Demuzere, M., Kittner, J., Martilli, A., Mills, G., Moede, C., Stewart, I. D.,
van Vliet, J., Bechtel, B., 2022: A global map of local climate zones to support
earth system modelling and urban scale environmental science. Earth Syst. Sci. Data 14,
3835-3873, doi:10.5194/essd-14-3835-2022; data doi:10.5281/zenodo.8419340.

    python -m planetary_datasets.providers.lcz_global lcz_v3.tif lcz_filter_v3.tif
"""

from __future__ import annotations

import sys

import numpy as np
import xarray as xr
from loguru import logger

STORE_PREFIX = "bkr/obs/landcover/lcz_global_v3.icechunk"
SOURCE_URL = "https://zenodo.org/records/8419340"
LICENSE = "CC BY 4.0"
CITATION = (
    "Demuzere et al. (2022) Earth Syst. Sci. Data 14, 3835-3873, doi:10.5194/essd-14-3835-2022; "
    "data doi:10.5281/zenodo.8419340"
)
CHUNK = 2048
CLASSES = {
    1: "compact high-rise", 2: "compact midrise", 3: "compact low-rise", 4: "open high-rise",
    5: "open midrise", 6: "open low-rise", 7: "lightweight low-rise", 8: "large low-rise",
    9: "sparsely built", 10: "heavy industry", 11: "dense trees (A)", 12: "scattered trees (B)",
    13: "bush, scrub (C)", 14: "low plants (D)", 15: "bare rock or paved (E)",
    16: "bare soil or sand (F)", 17: "water (G)",
}  # fmt: skip
NAMES = {"lcz": "LCZ map", "lcz_filter": "LCZ map after the majority filter"}


def grid(path):
    """``(height, width, lat, lon)`` of cell centres of a GeoTIFF on a north-up lat/lon grid."""
    import rasterio

    with rasterio.open(path) as f:
        t = f.transform
        if t.b or t.d or t.e >= 0 or f.crs is None or f.crs.to_epsg() != 4326:
            raise ValueError(f"{path}: need a north-up EPSG:4326 grid")
        lon = t.c + (np.arange(f.width) + 0.5) * t.a
        lat = t.f + (np.arange(f.height) + 0.5) * t.e
        return f.height, f.width, lat, lon


def create(store, shape_lat_lon, names, chunk: int = CHUNK):
    """Write coordinates and empty uint8 arrays ``names`` on the grid."""
    import zarr

    _, _, lat, lon = shape_lat_lon
    ds = xr.Dataset(
        coords={
            "lat": ("lat", lat, {"units": "degrees_north"}),
            "lon": ("lon", lon, {"units": "degrees_east"}),
        },
        attrs={
            "title": "Global map of Local Climate Zones, 100 m, v3",
            "source": "Demuzere et al. 2022, Zenodo",
            "source_url": SOURCE_URL,
            "license": LICENSE,
            "citation": CITATION,
            "attribution": CITATION,
            "Conventions": "CF-1.8",
        },
    )
    ds.to_zarr(store, mode="w", consolidated=False)
    root = zarr.open_group(store, mode="r+")
    for n in names:
        root.create_array(
            n, shape=(len(lat), len(lon)), chunks=(chunk, chunk), dtype="uint8", fill_value=0,
            dimension_names=("lat", "lon"),
            attributes={
                "long_name": NAMES[n],
                "flag_values": list(CLASSES),
                "flag_meanings": " ".join(
                    v.replace(", ", "_").replace(" ", "_") for v in CLASSES.values()
                ),
                "comment": "0 = no data",
            },
        )  # fmt: skip


def copy_raster(path, store, name: str, rows: int = CHUNK) -> int:
    """Copy a GeoTIFF into array ``name`` strip by strip; returns the strips written."""
    import rasterio
    import zarr
    from rasterio.windows import Window

    arr = zarr.open_group(store, mode="r+")[name]
    n = 0
    with rasterio.open(path) as f:
        if (f.height, f.width) != arr.shape:
            raise ValueError(f"{path} is {f.height}x{f.width}, store has {arr.shape}")
        for r0 in range(0, f.height, rows):
            h = min(rows, f.height - r0)
            arr[r0 : r0 + h, :] = f.read(1, window=Window(0, r0, f.width, h))
            n += 1
    return n


def write_store(repo, files: dict[str, str], chunk: int = CHUNK) -> None:
    """Create the store from ``{"lcz": path, "lcz_filter": path}``; refuses a non-empty repository."""
    from planetary_datasets.common.store import has_committed_data

    if has_committed_data(repo):
        raise RuntimeError("store already holds data; LCZ v3 is written once, never over it")
    first = next(iter(files.values()))
    session = repo.writable_session("main")
    create(session.store, grid(first), list(files), chunk)
    session.commit("create LCZ v3 grid")
    for name, path in files.items():
        session = repo.writable_session("main")
        strips = copy_raster(path, session.store, name, chunk)
        session.commit(f"LCZ v3 {name}")
        logger.info(f"{name}: {strips} strips")


def main(argv=None) -> None:
    from planetary_datasets.config import get_config

    a = list(sys.argv[1:] if argv is None else argv)
    if not a:
        raise SystemExit(__doc__)
    files = {"lcz": a[0]}
    if len(a) > 1:
        files["lcz_filter"] = a[1]
    write_store(get_config().icechunk_repo(STORE_PREFIX), files)


if __name__ == "__main__":
    main()
