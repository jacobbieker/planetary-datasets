"""GHSL built-up surface (GHS-BUILT-S R2023A) in Mollweide, as a tiled Icechunk store.

Source: JRC Open Data (``jeodpp.jrc.ec.europa.eu/ftp/jrc-opendata/GHSL``), product
``GHS_BUILT_S_GLOBE_R2023A``: built-up surface (m2 per cell) for the epochs 1975-2030 (every
5 years; 2025 and 2030 are projections), World Mollweide (ESRI:54009), 100 m (tiles of
10000 x 10000, 18 rows x 36 columns, zipped GeoTIFF) and 1 km (one zip). Only the JRC publishes
the original; ``nlebovits/ghsl`` and ``wfp/jrc-ghsl-pop`` on Source Cooperative mirror GHS-POP
only, so BUILT is not available as a ready store (full catalogue checked 2026-12-22).

Store ``bkr/obs/urban/ghsl_built_s_<res>m.icechunk`` with ``built_s(epoch, y, x)`` uint16 on the
global Mollweide grid (origin (-18041000, 9000000) m), chunks 1 x 2000 x 2000 (100 m) or
1 x 1000 x 1000 (1 km); a never-written chunk is 0 (no built-up surface), so the 100 m store
grows region by region (CONUS, then UK/Europe, then the rest), by tile row/column.

Licence: CC BY 4.0, European Commission JRC (GHSL data package, reuse under Commission
Decision 2011/833/EU). Citation: Pesaresi, M., Politis, P. (2023): GHS-BUILT-S R2023A -
GHS built-up surface grid, derived from Sentinel2 composite and Landsat, multitemporal
(1975-2030). European Commission, JRC, doi:10.2905/9F06F36F-4B11-47EC-ABB0-4F8B7B1D72FA.

    python -m planetary_datasets.providers.ghsl_built --res 1000 --epochs 2020
    python -m planetary_datasets.providers.ghsl_built --res 100 --epochs 2020 --rows 4 5 --cols 8 9
"""

from __future__ import annotations

import argparse
import io
import zipfile

import numpy as np
import xarray as xr
from loguru import logger

BASE = "https://jeodpp.jrc.ec.europa.eu/ftp/jrc-opendata/GHSL/GHS_BUILT_S_GLOBE_R2023A"
EPOCHS = tuple(range(1975, 2031, 5))
X0, Y0 = -18041000.0, 9000000.0
WIDTH_M, HEIGHT_M = 36082000.0, 18000000.0
TILE_PX = 10000
LICENSE = "CC BY 4.0"
CITATION = (
    "Pesaresi & Politis (2023) GHS-BUILT-S R2023A, European Commission JRC, "
    "doi:10.2905/9F06F36F-4B11-47EC-ABB0-4F8B7B1D72FA"
)
USER_AGENT = "planetary-datasets (ghsl)"


def store_prefix(res: int) -> str:
    return f"bkr/obs/urban/ghsl_built_s_{res}m.icechunk"


def zip_url(epoch: int, res: int, row: int | None = None, col: int | None = None) -> str:
    """URL of the 1 km global zip (``row``/``col`` None) or one 100 m tile zip."""
    stem = f"GHS_BUILT_S_E{epoch}_GLOBE_R2023A_54009_{res}"
    if row is None:
        return f"{BASE}/{stem}/V1-0/{stem}_V1_0.zip"
    return f"{BASE}/{stem}/V1-0/tiles/{stem}_V1_0_R{row}_C{col}.zip"


def grid_shape(res: int) -> tuple[int, int]:
    return round(HEIGHT_M / res), round(WIDTH_M / res)


def create(store, res: int, epochs=EPOCHS, chunk: int | None = None) -> None:
    """Write coordinates and the empty ``built_s`` array on the global Mollweide grid."""
    import zarr

    h, w = grid_shape(res)
    chunk = chunk or (2000 if res <= 100 else 1000)
    ds = xr.Dataset(
        coords={
            "epoch": ("epoch", np.array(epochs, dtype="int16"), {"long_name": "epoch (year)"}),
            "y": ("y", Y0 - (np.arange(h) + 0.5) * res, {"units": "m", "standard_name": "projection_y_coordinate"}),
            "x": ("x", X0 + (np.arange(w) + 0.5) * res, {"units": "m", "standard_name": "projection_x_coordinate"}),
        },
        attrs={
            "title": f"GHS-BUILT-S R2023A built-up surface, {res} m, World Mollweide",
            "source": "European Commission, JRC, GHSL",
            "source_url": BASE,
            "license": LICENSE,
            "citation": CITATION,
            "attribution": CITATION,
            "crs": "ESRI:54009",
            "note": "epochs 2025 and 2030 are projections",
            "Conventions": "CF-1.8",
        },
    )  # fmt: skip
    ds.to_zarr(store, mode="w", consolidated=False)
    zarr.open_group(store, mode="r+").create_array(
        "built_s", shape=(len(epochs), h, w), chunks=(1, chunk, chunk), dtype="uint16",
        fill_value=0, dimension_names=("epoch", "y", "x"),
        attributes={"long_name": "built-up surface", "units": "m2 per cell", "grid_mapping": "ESRI:54009"},
    )  # fmt: skip


def fetch_zip_tif(url: str) -> bytes:
    """Download a zip and return its first ``.tif`` member."""
    import requests

    r = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=600)
    r.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        name = next(n for n in z.namelist() if n.lower().endswith(".tif"))
        return z.read(name)


def write_raster(store, epoch: int, res: int, tif: bytes, epochs=EPOCHS) -> int:
    """Place a GeoTIFF (global or one tile) on the global grid at its own transform; returns cells."""
    import rasterio
    import zarr
    from rasterio.io import MemoryFile

    arr = zarr.open_group(store, mode="r+")["built_s"]
    k = list(epochs).index(epoch)
    with MemoryFile(tif) as mf, mf.open() as f:
        t = f.transform
        if abs(t.a - res) > 1e-6 or abs(-t.e - res) > 1e-6 or t.b or t.d:
            raise ValueError(f"raster is {t.a} m, store is {res} m")
        c0, r0 = round((t.c - X0) / res), round((Y0 - t.f) / res)
        if c0 < 0 or r0 < 0 or r0 + f.height > arr.shape[1] or c0 + f.width > arr.shape[2]:
            raise ValueError("raster falls outside the global Mollweide grid")
        data = f.read(1)
    data = np.where(np.isfinite(data) & (data > 0), np.minimum(data, 65535), 0).astype("uint16")
    arr[k, r0 : r0 + data.shape[0], c0 : c0 + data.shape[1]] = data
    return data.size


def run(repo, res: int, epochs, rows=(), cols=(), fetch=fetch_zip_tif) -> int:
    """Create the store if empty, then write the epochs (1 km global, or 100 m ``rows`` x ``cols`` tiles)."""
    from planetary_datasets.common.store import has_committed_data

    if res not in (100, 1000):
        raise ValueError("res must be 100 or 1000")
    if not has_committed_data(repo):
        session = repo.writable_session("main")
        create(session.store, res)
        session.commit("create GHS-BUILT-S grid")
    n = 0
    for epoch in epochs:
        jobs = [(None, None)] if res == 1000 else [(r, c) for r in rows for c in cols]
        for r, c in jobs:
            session = repo.writable_session("main")
            try:
                cells = write_raster(session.store, epoch, res, fetch(zip_url(epoch, res, r, c)))
            except Exception as e:  # ocean tiles are not published
                logger.info(f"skip E{epoch} R{r} C{c}: {type(e).__name__}: {e}")
                continue
            session.commit(f"GHS-BUILT-S {res} m E{epoch} R{r} C{c}")
            n += cells
    return n


def main(argv=None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--res", type=int, choices=(100, 1000), required=True)
    p.add_argument("--epochs", type=int, nargs="+", default=list(EPOCHS))
    p.add_argument("--rows", type=int, nargs="*", default=[])
    p.add_argument("--cols", type=int, nargs="*", default=[])
    a = p.parse_args(argv)
    from planetary_datasets.config import get_config

    run(get_config().icechunk_repo(store_prefix(a.res)), a.res, a.epochs, a.rows, a.cols)


if __name__ == "__main__":
    main()
