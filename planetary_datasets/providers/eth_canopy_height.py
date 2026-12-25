"""ETH global canopy top height 2020 (10 m, Lang et al. 2023) as a tiled Icechunk store.

Source: the ETH Research Collection data product (DOI 10.3929/ethz-b-000609802), served from
a public Nextcloud share at ``libdrive.ethz.ch``: 2651 cloud-optimised GeoTIFFs of 3 x 3
degrees (36000 x 36000 px, EPSG:4326, uint8 metres, 255 = no data). The share is read the way
the share itself documents: HTTP Basic with the public share token as the user name and an
empty password. Each tile is downloaded whole, copied into the store and deleted.

Store ``bkr/obs/landcover/eth_canopy_height_2020.icechunk``: ``canopy_height(lat, lon)`` uint8 on
the global 1/12000 degree grid (same grid as the ESA WorldCover store), chunked 3000 x 3000.
Unwritten chunks read as 255 (no data). ``tile_done(tile_lat, tile_lon)`` is the resume ledger:
it is set in the same commit as the tile's pixels, so a tile is either complete or absent. Only
the canopy height ("Map") layer is copied; the standard-deviation layer is not.

Licence: CC BY 4.0 ("provided free of charge, without restriction of use" in the share's
LICENSE.txt). Cite Lang, N., Jetz, W., Schindler, K., Wegner, J.D. (2023), A high-resolution
canopy height model of the Earth, Nature Ecology & Evolution, doi:10.1038/s41559-023-02206-6.

    python -m planetary_datasets.providers.eth_canopy_height --workers 3
"""

from __future__ import annotations

import argparse
import re
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import xarray as xr
from loguru import logger

STORE_PREFIX = "bkr/obs/landcover/eth_canopy_height_2020.icechunk"
SHARE_TOKEN = "cO8or7iOe5dT2Rt"  # public share token, used as the share's own Basic-auth user
BASE_URL = "https://libdrive.ethz.ch/public.php/webdav/3deg_cogs/"
USER_AGENT = "planetary-datasets (eth-canopy-height)"
LICENSE = "CC BY 4.0"
CITATION = (
    "Lang, N., Jetz, W., Schindler, K., Wegner, J.D. (2023). A high-resolution canopy height "
    "model of the Earth. Nature Ecology & Evolution. doi:10.1038/s41559-023-02206-6"
)
PIXELS_PER_DEGREE = 12000
TILE_DEGREES = 3
CHUNK = 3000
NODATA = 255
_TILE_RE = re.compile(r"ETH_GlobalCanopyHeight_10m_2020_([NS])(\d{2})([EW])(\d{3})_Map\.tif$")


def tile_name(lat0: int, lon0: int) -> str:
    """File name of the canopy height tile whose south-west corner is ``(lat0, lon0)``."""
    code = f"{'N' if lat0 >= 0 else 'S'}{abs(lat0):02d}{'E' if lon0 >= 0 else 'W'}{abs(lon0):03d}"
    return f"ETH_GlobalCanopyHeight_10m_2020_{code}_Map.tif"


def parse_tile_name(name: str) -> tuple[int, int] | None:
    """South-west corner ``(lat0, lon0)`` of a Map tile name, or None for any other file."""
    m = _TILE_RE.search(name)
    if not m:
        return None
    lat0 = int(m[2]) * (1 if m[1] == "N" else -1)
    lon0 = int(m[4]) * (1 if m[3] == "E" else -1)
    return lat0, lon0


def parse_listing(xml: str) -> list[tuple[int, int]]:
    """Tile corners found in a WebDAV PROPFIND response (Map tiles only, sorted)."""
    names = re.findall(r"<d:href>([^<]*)</d:href>", xml)
    return sorted({c for n in names if (c := parse_tile_name(n))})


def list_tiles(session=None) -> list[tuple[int, int]]:
    """Tile corners offered by the share."""
    import requests

    s = session or requests.Session()
    r = s.request(
        "PROPFIND",
        BASE_URL,
        headers={"Depth": "1", "User-Agent": USER_AGENT},
        auth=(SHARE_TOKEN, ""),
        timeout=120,
    )
    r.raise_for_status()
    return parse_listing(r.text)


def download_tile(lat0: int, lon0: int, dest: Path, retries: int = 5, session=None) -> Path:
    """Stream one tile to ``dest`` with retries; returns the path."""
    import requests

    s = session or requests.Session()
    url = BASE_URL + tile_name(lat0, lon0)
    for attempt in range(retries):
        try:
            with s.get(
                url,
                auth=(SHARE_TOKEN, ""),
                headers={"User-Agent": USER_AGENT},
                stream=True,
                timeout=(30, 120),
            ) as r:
                r.raise_for_status()
                with open(dest, "wb") as f:
                    for part in r.iter_content(1 << 22):
                        f.write(part)
            return dest
        except (requests.RequestException, OSError) as e:
            logger.warning(f"{url}: {type(e).__name__} (attempt {attempt + 1}/{retries})")
            time.sleep(min(60, 5 * 2**attempt))
    raise RuntimeError(f"giving up on {url}")


def create_grid(store, ppd: int = PIXELS_PER_DEGREE, chunk: int = CHUNK):
    """Write the empty global grid: coordinates, ``canopy_height`` (all no data), ``tile_done``."""
    import zarr

    nlat, nlon = 180 * ppd, 360 * ppd
    ds = xr.Dataset(
        coords={
            "lat": ("lat", 90 - (np.arange(nlat) + 0.5) / ppd, {"units": "degrees_north"}),
            "lon": ("lon", -180 + (np.arange(nlon) + 0.5) / ppd, {"units": "degrees_east"}),
        },
        attrs={
            "title": "ETH global canopy top height 2020 (10 m)",
            "source": "ETH Zurich Research Collection ETH_GlobalCanopyHeight_10m_2020_version1",
            "source_url": "https://doi.org/10.3929/ethz-b-000609802",
            "license": LICENSE,
            "attribution": CITATION,
            "tile_degrees": TILE_DEGREES,
            "Conventions": "CF-1.8",
        },
    )
    ds.to_zarr(store, mode="w", consolidated=False)
    root = zarr.open_group(store, mode="r+")
    root.create_array(
        "canopy_height",
        shape=(nlat, nlon),
        chunks=(chunk, chunk),
        dtype="uint8",
        fill_value=NODATA,
        dimension_names=("lat", "lon"),
        attributes={
            "long_name": "canopy top height",
            "units": "m",
            "_FillValue": NODATA,
            "comment": "255 = no data (tile not ingested, ocean or no coverage)",
        },
    )
    root.create_array(
        "tile_done",
        shape=(180 // TILE_DEGREES, 360 // TILE_DEGREES),
        chunks=(180 // TILE_DEGREES, 360 // TILE_DEGREES),
        dtype="uint8",
        fill_value=0,
        dimension_names=("tile_lat", "tile_lon"),
        attributes={
            "comment": "1 once the tile is written; row (90-lat0-3)/3, col (lon0+180)/3"
        },
    )


def tile_index(lat0: int, lon0: int) -> tuple[int, int]:
    """Row and column of a tile in the ``tile_done`` ledger (row 0 is the northernmost)."""
    return (90 - (lat0 + TILE_DEGREES)) // TILE_DEGREES, (lon0 + 180) // TILE_DEGREES


def read_tile(src, ppd: int = PIXELS_PER_DEGREE, rows: int = CHUNK):
    """Yield ``(row_offset, block)`` of a tile GeoTIFF in horizontal strips."""
    import rasterio
    from rasterio.windows import Window

    with rasterio.open(src) as f:
        t = TILE_DEGREES * ppd
        if (f.height, f.width) != (t, t):
            raise ValueError(f"{src}: expected {t}x{t}, got {f.height}x{f.width}")
        if f.dtypes[0] != "uint8":
            raise ValueError(f"{src}: expected uint8, got {f.dtypes[0]}")
        for r0 in range(0, f.height, rows):
            h = min(rows, f.height - r0)
            yield r0, f.read(1, window=Window(0, r0, f.width, h))


def write_tile(store, lat0: int, lon0: int, src, ppd: int = PIXELS_PER_DEGREE) -> int:
    """Copy one tile into its place on the global grid; returns pixels written."""
    import zarr

    root = zarr.open_group(store, mode="r+")
    arr = root["canopy_height"]
    c0 = (lon0 + 180) * ppd
    r_top = (90 - (lat0 + TILE_DEGREES)) * ppd
    n = 0
    for r0, block in read_tile(src, ppd, arr.chunks[0]):
        arr[r_top + r0 : r_top + r0 + block.shape[0], c0 : c0 + block.shape[1]] = block
        n += block.size
    return n


def mark_done(store, corners) -> None:
    """Set the ledger flags of ``corners`` (single thread: the ledger is one chunk)."""
    import zarr

    ledger = zarr.open_group(store, mode="r+")["tile_done"]
    for lat0, lon0 in corners:
        row, col = tile_index(lat0, lon0)
        ledger[row, col] = 1


def done_tiles(repo) -> set[tuple[int, int]]:
    """Tile corners already marked done in the ledger."""
    import zarr

    arr = zarr.open_group(repo.readonly_session("main").store, mode="r")["tile_done"][:]
    rows, cols = np.nonzero(arr)
    return {
        (90 - (int(r) + 1) * TILE_DEGREES, int(c) * TILE_DEGREES - 180) for r, c in zip(rows, cols)
    }


def run(
    repo,
    tiles,
    workers: int = 3,
    fetch=download_tile,
    ppd: int = PIXELS_PER_DEGREE,
    chunk: int = CHUNK,
    scratch: str | None = None,
) -> int:
    """Create the store if empty, then copy every not-yet-done tile of ``tiles``.

    Tiles go in batches of ``workers``: downloaded and written in parallel, then committed once
    with their ledger flags. Re-running skips tiles already in the ledger.
    """
    from planetary_datasets.common.store import has_committed_data

    if not has_committed_data(repo):
        session = repo.writable_session("main")
        create_grid(session.store, ppd, chunk)
        session.commit("create global ETH canopy height grid (no tiles yet)")
    done = done_tiles(repo)
    todo = [t for t in tiles if t not in done]
    logger.info(f"{len(todo)} tile(s) to copy, {len(done)} already done")
    total = 0
    with tempfile.TemporaryDirectory(dir=scratch, prefix="eth_chm_") as tmp:
        for i in range(0, len(todo), workers):
            batch = todo[i : i + workers]
            session = repo.writable_session("main")

            def one(corner):
                lat0, lon0 = corner
                path = Path(tmp) / tile_name(lat0, lon0)
                try:
                    fetch(lat0, lon0, path)
                    return write_tile(session.store, lat0, lon0, path, ppd)
                finally:
                    path.unlink(missing_ok=True)

            with ThreadPoolExecutor(len(batch)) as ex:
                n = sum(ex.map(one, batch))
            mark_done(session.store, batch)
            session.commit(f"ETH canopy height tiles {batch}")
            total += n
            logger.info(f"{i + len(batch)}/{len(todo)} tiles, {n} px")
    return total


def main(argv=None) -> None:
    """Command line entry point."""
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--workers", type=int, default=3)
    p.add_argument("--bbox", type=float, nargs=4, metavar=("W", "S", "E", "N"))
    p.add_argument("--limit", type=int, help="copy at most this many not-yet-done tiles")
    p.add_argument("--prefix", default=STORE_PREFIX)
    p.add_argument("--scratch", help="directory for the temporary tile downloads")
    a = p.parse_args(argv)
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(a.prefix)
    tiles = list_tiles()
    if a.bbox:
        w, s, e, n = a.bbox
        t = TILE_DEGREES
        tiles = [(la, lo) for la, lo in tiles if la < n and la + t > s and lo < e and lo + t > w]
    if a.limit:
        from planetary_datasets.common.store import has_committed_data

        skip = done_tiles(repo) if has_committed_data(repo) else set()
        tiles = [x for x in tiles if x not in skip][: a.limit]
    logger.info(f"{len(tiles)} tile(s) selected")
    run(repo, tiles, a.workers, scratch=a.scratch)


if __name__ == "__main__":
    main()
