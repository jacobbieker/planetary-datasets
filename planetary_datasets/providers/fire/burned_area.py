"""Monthly burned-area grids (MODIS MCD64A1, VIIRS VNP64A1) as burn dates, shared layout.

MCD64A1 Collection 6.1 (Giglio et al. 2018) maps, every month and for every 500 m cell of
the MODIS sinusoidal grid, the day a cell burned, from daily surface-reflectance change
guided by active-fire detections. It is the longest consistent global burned-area record
(November 2000 on) and the one fire-spread verification usually starts from. VNP64A1
Collection 2 is the same algorithm on S-NPP VIIRS (March 2012 on), on the same tiles,
with the same layers. One store each, laid out identically::

    bkr/obs/fire/burn_date/mcd64a1.icechunk
    bkr/obs/fire/burn_date/vnp64a1.icechunk

is the whole global grid (86,400 x 43,200 cells, ``x``/``y`` cell centres in metres on
the MODIS sinusoidal projection, ``crs`` its CF grid mapping), one ``time`` step per
month, one chunk per MODIS tile (2,400 x 2,400 cells). Tiles that are not mapped (open
ocean) are never written. Variables, following :mod:`planetary_datasets.fire.schema`:

* ``burn_time`` -- the UTC day the cell burned (00:00 of it); NaT where it did not burn.
* ``burn_time_uncertainty`` -- MCD64A1's estimated uncertainty of that day, in days
  (a plain number, NaN where the cell did not burn).
* ``burn_status`` -- 1 burned, 0 not burned, -1 not mapped (too little data, or no tile),
  -2 water. Cells with ``burn_status >= 0`` are the ones a model can be scored on.
* ``src_qa`` -- the product's QA bits, unchanged.

The products' ``First_Day``/``Last_Day`` (each cell's detection window) are not copied: they
were 90% of the store's size, and the product's own files keep them.

``time`` is the first day of the month the grid covers. To score a model over a fire,
take ``burn_time`` over the months it spans, ``.min("time")`` it and pass it with the
model's grid to :func:`planetary_datasets.fire.scoring.arrival_from_burn_dates`.

Sources: MCD64A1 from the cloud-optimised GeoTIFFs on Microsoft Planetary Computer
(collection ``modis-64A1-061``), read through its signed URLs; LP DAAC's own archive is the
same data. VNP64A1 from LP DAAC's Earthdata Cloud bucket (HDF4 tiles, listed through CMR,
read with an Earthdata login). NASA data, no restrictions. Each is published a few months
after the month it maps; a month is copied once all its tiles are listed.

    python -m planetary_datasets.providers.fire.burned_area --follow
    python -m planetary_datasets.providers.fire.burned_area --source vnp64a1 --follow
"""

from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Callable, Sequence

import dask.array
import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.common import earthdata, multidim
from planetary_datasets.config import get_config
from planetary_datasets.fire import store

STAC_API = "https://planetarycomputer.microsoft.com/api/stac/v1"
#: Days since this date, as stored for every date variable.
EPOCH = pd.Timestamp("2000-01-01")
DATE_FILL = np.int16(-32768)
UNCERTAINTY_FILL = np.uint8(255)
STATUS_FILL = np.int8(-1)
#: MODIS sinusoidal sphere (radius 6,371,007.181 m), as PROJ and as the grid's WKT.
SINUSOIDAL = "+proj=sinu +lon_0=0 +x_0=0 +y_0=0 +R=6371007.181 +units=m +no_defs"
#: MCD64A1 ``Burn_Date`` codes below 1.
UNMAPPED, WATER = -1, -2
#: The layers a tile is read as (MCD64A1's COG asset names).
ASSETS = ("Burn_Date", "Burn_Date_Uncertainty", "QA")
WORKERS = 16
SEARCH_PAUSE_S = 5
READ_ATTEMPTS = 4
#: Wait between passes when following.
FOLLOW_SLEEP_S = 6 * 3600


@dataclasses.dataclass(frozen=True)
class TileGrid:
    """The MODIS sinusoidal tile grid: ``nh`` x ``nv`` tiles of ``px`` cells each."""

    nh: int = 36
    nv: int = 18
    px: int = 2400
    #: Width of a tile, metres (the sphere's half circumference over 18).
    tile_m: float = 1111950.5197665233

    @property
    def cell_m(self) -> float:
        """Width of a cell, metres."""
        return self.tile_m / self.px

    def coords(self) -> tuple[np.ndarray, np.ndarray]:
        """``x`` (west to east) and ``y`` (north to south) cell centres, metres."""
        x = -self.nh / 2 * self.tile_m + (np.arange(self.nh * self.px) + 0.5) * self.cell_m
        y = self.nv / 2 * self.tile_m - (np.arange(self.nv * self.px) + 0.5) * self.cell_m
        return x, y

    def region(self, h: int, v: int) -> tuple[slice, slice]:
        """The ``y`` and ``x`` slices of tile ``h``/``v``."""
        return slice(v * self.px, (v + 1) * self.px), slice(h * self.px, (h + 1) * self.px)


GRID = TileGrid()


@dataclasses.dataclass(frozen=True)
class Product:
    """One burned-area product and where its tiles are listed."""

    source: str
    first_month: pd.Timestamp
    #: Tiles the product maps every month (land tiles); fewer listed means incomplete.
    tiles: int
    title: str
    origin: str
    #: Planetary Computer STAC collection, or CMR ``(short_name, version)``.
    stac_collection: str | None = None
    cmr: tuple[str, str] | None = None


PRODUCTS = {
    p.source: p
    for p in (
        Product(
            "mcd64a1",
            pd.Timestamp("2000-11-01"),
            268,
            "MODIS MCD64A1 C6.1 burned area, monthly burn dates",
            "Microsoft Planetary Computer modis-64A1-061",
            stac_collection="modis-64A1-061",
        ),
        Product(
            "vnp64a1",
            pd.Timestamp("2012-03-01"),
            286,
            "VIIRS S-NPP VNP64A1 C2 burned area, monthly burn dates",
            "LP DAAC Earthdata Cloud VNP64A1.002",
            cmr=("VNP64A1", "002"),
        ),
    )
}
MCD64A1 = PRODUCTS["mcd64a1"]
#: VNP64A1's HDF4 layer names, by :data:`ASSETS` name.
HDF_LAYERS = {
    "Burn_Date": "Burn Date",
    "Burn_Date_Uncertainty": "Burn Date Uncertainty",
    "QA": "QA",
}

#: A tile read: the layers by :data:`ASSETS` name, each ``px`` x ``px``.
Tile = dict[str, np.ndarray]


def _crs_attrs() -> dict:
    from pyproj import CRS

    crs = CRS.from_proj4(SINUSOIDAL)
    attrs = crs.to_cf()
    attrs["crs_wkt"] = crs.to_wkt()
    return attrs


def doy_to_days(doy: np.ndarray, month: pd.Timestamp) -> np.ndarray:
    """MCD64A1 day-of-year codes as days since :data:`EPOCH`; codes below 1 to the fill.

    A code is taken in whichever of the month's year and the years either side puts it
    nearest the month (a January grid's detection window can open in December).
    """
    doy = np.asarray(doy).astype("int32")
    middle = int((month - EPOCH).days) + 14
    candidates = np.stack(
        [
            (pd.Timestamp(year=month.year + k, month=1, day=1) - EPOCH).days + doy - 1
            for k in (-1, 0, 1)
        ]
    )
    days = np.take_along_axis(candidates, np.abs(candidates - middle).argmin(0)[None], 0)[0]
    return np.where(doy >= 1, days, DATE_FILL).astype("int16")


def encode_tile(tile: Tile, month: pd.Timestamp) -> dict[str, np.ndarray]:
    """One tile's stored arrays, from its MCD64A1 layers."""
    burn = tile["Burn_Date"]
    burned = burn >= 1
    status = np.where(burned, 1, np.clip(burn, WATER, 0)).astype("int8")
    uncertainty = np.where(burned, tile["Burn_Date_Uncertainty"], UNCERTAINTY_FILL)
    return {
        "burn_time": doy_to_days(burn, month),
        "burn_time_uncertainty": uncertainty.astype("uint8"),
        "burn_status": status,
        "src_qa": np.asarray(tile["QA"], dtype="uint8"),
    }


def _template(month: pd.Timestamp, grid: TileGrid, product: Product) -> xr.Dataset:
    """One month of the store, lazily: only its metadata is ever written from this."""
    x, y = grid.coords()
    shape = (1, len(y), len(x))
    chunks = (1, grid.px, grid.px)
    dims = ("time", "y", "x")

    def lazy(dtype, fill, attrs):
        data = dask.array.full(shape, fill, dtype=dtype, chunks=chunks)
        return xr.Variable(dims, data, attrs={"grid_mapping": "crs", **attrs})

    date = {"units": f"days since {EPOCH:%Y-%m-%d}", "calendar": "proleptic_gregorian"}
    crs = _crs_attrs()
    ds = xr.Dataset(
        {
            "burn_time": lazy(
                "int16",
                DATE_FILL,
                {**date, "long_name": "UTC day the cell burned", "crs_wkt": crs["crs_wkt"]},
            ),
            "burn_time_uncertainty": lazy(
                "uint8",
                UNCERTAINTY_FILL,
                # No time "units": xarray would decode them as timedeltas inconsistently.
                {"long_name": "burn day uncertainty, days"},
            ),
            "burn_status": lazy(
                "int8",
                STATUS_FILL,
                {
                    "flag_values": np.array([-2, -1, 0, 1], dtype="int8"),
                    "flag_meanings": "water unmapped unburned burned",
                },
            ),
            "src_qa": lazy("uint8", 0, {"long_name": f"{product.source.upper()} QA bits"}),
            "crs": xr.Variable((), np.int32(0), attrs=crs),
        },
        coords={
            "time": ("time", [month.to_datetime64()], {"long_name": "first day of the month"}),
            "x": ("x", x, {"units": "m", "standard_name": "projection_x_coordinate"}),
            "y": ("y", y, {"units": "m", "standard_name": "projection_y_coordinate"}),
        },
        attrs={
            "fire_schema": "burn_date",
            "source": product.source,
            "title": product.title,
            "origin": product.origin,
            "Conventions": "CF-1.8",
        },
    )
    return ds


def _encoding(ds: xr.Dataset, grid: TileGrid) -> dict:
    fills = {
        "burn_time": DATE_FILL,
        "burn_time_uncertainty": UNCERTAINTY_FILL,
        "burn_status": STATUS_FILL,
        "src_qa": np.uint8(0),
    }
    # burn_status and src_qa are codes, every value meaningful: never masked to NaN.
    unmasked = ("burn_status", "src_qa")
    encoding = {
        name: {
            "chunks": (1, grid.px, grid.px),
            "_FillValue": None if name in unmasked else fill,
            "fill_value": fill,
        }
        for name, fill in fills.items()
    }
    encoding["time"] = {
        "units": f"days since {EPOCH:%Y-%m-%d}",
        "calendar": "proleptic_gregorian",
        "dtype": "int32",
        "chunks": (1024,),
    }
    return encoding


def _stored_months(session_store) -> list[pd.Timestamp]:
    try:
        ds = xr.open_zarr(session_store, consolidated=False)
    except (FileNotFoundError, KeyError, zarr.errors.GroupNotFoundError):
        return []
    return [pd.Timestamp(t) for t in ds["time"].values]


def written(repo: icechunk.Repository) -> set[str]:
    """Months the store holds, ``YYYY-MM``."""
    return store.written(repo)


def write_month(
    repo: icechunk.Repository,
    month: pd.Timestamp,
    tiles: dict[tuple[int, int], Callable[[], Tile]],
    grid: TileGrid = GRID,
    workers: int = WORKERS,
    product: Product = MCD64A1,
) -> bool:
    """Append ``month`` from ``tiles`` (``(h, v)`` to a reader); False if already there.

    Months are appended in the order written, so ``time`` is sorted only if they were
    written in order; sort it when reading (``ds.sortby("time")``).
    """
    key = f"{month:%Y-%m}"
    if key in written(repo):
        return False
    session = repo.writable_session("main")
    months = _stored_months(session.store)
    template = _template(month, grid, product)
    if months:
        template.drop_vars(["x", "y", "crs"]).to_zarr(
            session.store, append_dim="time", compute=False, consolidated=False, zarr_format=3
        )
    else:
        template.to_zarr(
            session.store,
            mode="a",
            compute=False,
            consolidated=False,
            zarr_format=3,
            encoding=_encoding(template, grid),
        )
    group = zarr.open_group(session.store, mode="a")
    row = len(months)

    def put(item):
        (h, v), read = item
        arrays = encode_tile(read(), month)
        ys, xs = grid.region(h, v)
        for name, values in arrays.items():
            group[name][row, ys, xs] = values

    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        list(pool.map(put, tiles.items()))
    group.attrs[multidim.LEDGER_ATTR] = sorted(written(repo) | {key})
    session.commit(f"{product.source}: {key} ({len(tiles)} tiles)")
    logger.info(f"{product.source}: wrote {key}, {len(tiles)} tiles")
    return True


def _read_cog(href: str) -> np.ndarray:
    import planetary_computer
    import rasterio

    # sign() reuses its token until shortly before it expires, so a long month is safe.
    with rasterio.open(planetary_computer.sign(href)) as src:
        return src.read(1)


#: The netCDF-C library (and HDF4 under it) is not thread-safe: tiles read at once from
#: the worker threads crashed the process, so files are opened one at a time.
_NETCDF_LOCK = threading.Lock()


def _read_hdf(url: str, s3: earthdata.EarthdataS3) -> Tile:
    """A VNP64A1 tile's layers, from its HDF4 file (netCDF4 reads HDF4; h5py does not)."""
    import netCDF4

    with tempfile.TemporaryDirectory(prefix="vnp64a1-") as scratch:
        path = Path(scratch) / url.rsplit("/", 1)[-1]
        s3.filesystem().get_file(url, str(path))
        with _NETCDF_LOCK, netCDF4.Dataset(path) as ds:
            ds.set_auto_maskandscale(False)
            # Stored big-endian; native order for the arithmetic in encode_tile.
            return {
                name: np.asarray(ds.variables[layer][:]).astype(
                    ds.variables[layer].dtype.newbyteorder("=")
                )
                for name, layer in HDF_LAYERS.items()
            }


def _tile_id(item_id: str) -> tuple[int, int]:
    """``(h, v)`` from an item id such as ``MCD64A1.A2020245.h08v05.061.2021309112146``."""
    part = item_id.split(".")[2]
    return int(part[1:3]), int(part[4:6])


def listed(product: Product, start: pd.Timestamp, end: pd.Timestamp) -> dict[pd.Timestamp, dict]:
    """Every month's tiles from ``start`` to ``end``, by month and ``(h, v)``.

    Planetary Computer items (unsigned) for a STAC product, ``s3://`` URLs for a CMR one.
    """
    if product.cmr:
        return _listed_cmr(product.cmr, start, end)
    return _listed_stac(product.stac_collection, start, end)


def _listed_cmr(cmr: tuple[str, str], start: pd.Timestamp, end: pd.Timestamp) -> dict:
    months: dict[pd.Timestamp, dict] = {}
    for entry in earthdata.granules(*cmr, start, end + pd.offsets.MonthBegin(1)):
        month = pd.Timestamp(entry["time_start"]).tz_convert(None).normalize()
        months.setdefault(month, {})[_tile_id(entry["title"])] = earthdata.s3_url(entry)
    return months


def _listed_stac(collection: str | None, start: pd.Timestamp, end: pd.Timestamp) -> dict:
    """One paged search per year, slowly, as Planetary Computer rate-limits searches."""
    from planetary_datasets.common.stac_client import open_client

    catalog = open_client(STAC_API)
    months: dict[pd.Timestamp, dict] = {}
    for year in range(start.year, end.year + 1):
        lo, hi = (
            max(start, pd.Timestamp(year=year, month=1, day=1)),
            min(end, pd.Timestamp(year=year, month=12, day=1)),
        )
        search = catalog.search(
            collections=[collection], datetime=f"{lo:%Y-%m-%d}/{hi:%Y-%m-%d}", limit=1000
        )
        for item in search.items():
            month = pd.Timestamp(item.properties["start_datetime"][:10])
            if lo <= month <= hi:
                months.setdefault(month, {})[_tile_id(item.id)] = item
        time.sleep(SEARCH_PAUSE_S)
    return months


def tile_readers(
    items: dict, month: pd.Timestamp, product: Product = MCD64A1, config=None
) -> dict[tuple[int, int], Callable[[], Tile]]:
    """A reader per tile of ``month`` (``items`` by tile), retrying on read errors."""
    s3 = earthdata.EarthdataS3("lpdaac", config) if product.cmr else None

    def fetch(item: Any) -> Tile:
        if s3 is not None:
            return _read_hdf(item, s3)
        return {name: _read_cog(item.assets[name].href) for name in ASSETS}

    def reader(tile: tuple[int, int]) -> Callable[[], Tile]:
        def read() -> Tile:
            for attempt in range(1, READ_ATTEMPTS + 1):
                try:
                    return fetch(items[tile])
                except Exception as exc:  # noqa: BLE001 - rasterio/S3/HTTP errors vary
                    if attempt == READ_ATTEMPTS:
                        raise
                    where = f"{product.source} {month:%Y-%m} h{tile[0]:02d}v{tile[1]:02d}"
                    logger.warning(f"{where}: {exc}")
                    time.sleep(10 * attempt)
            raise AssertionError("unreachable")

        return read

    return {tile: reader(tile) for tile in sorted(items)}


def run(config=None, now: pd.Timestamp | None = None, product: Product = MCD64A1) -> int:
    """Copy every complete month not stored yet, oldest first; months written.

    A month is complete once all ``product.tiles`` tiles are listed. Planetary Computer
    has gaps (2025-09 had none, 2025-10 one, in December 2026); they are logged and
    copied whenever they are filled, at the end of ``time``.
    """
    config = config or get_config()
    repo = store.repo("burn_date", product.source, config)
    done = written(repo)
    end = (now or pd.Timestamp.now()).normalize().replace(day=1) - pd.offsets.MonthBegin(1)
    months_due = pd.date_range(product.first_month, end, freq="MS")
    todo = [m for m in months_due if f"{m:%Y-%m}" not in done]
    if not todo:
        return 0
    months = listed(product, todo[0], todo[-1])
    count = 0
    for month in todo:
        items = months.get(month, {})
        if len(items) < product.tiles:
            have = f"{len(items)}/{product.tiles}"
            logger.warning(f"{product.source}: {month:%Y-%m} has {have} tiles listed")
            continue
        readers = tile_readers(items, month, product, config)
        count += write_month(repo, month, readers, product=product)
    return count


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: copy what is missing; ``--follow`` re-checks every six hours."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--source", choices=sorted(PRODUCTS), default=MCD64A1.source)
    parser.add_argument("--follow", action="store_true")
    args = parser.parse_args(argv)
    config = get_config()
    product = PRODUCTS[args.source]
    while True:
        written_now = run(config, product=product)
        logger.info(f"{product.source}: pass done, {written_now} month(s)")
        if not args.follow:
            return 0
        for _ in range(FOLLOW_SLEEP_S // 600):  # saying so every ten minutes for the guard
            time.sleep(600)
            logger.info(f"{product.source}: waiting for the next pass")


if __name__ == "__main__":
    sys.exit(main())
