"""Canadian Fire Spread Dataset (CFSDS) day-of-burning grids, in the shared burn-date layout.

CFSDS (Barber et al. 2024, Scientific Data 11:764; version 1.1) maps, for every Canadian
fire over 500 ha in 2002-2024 (NBAC perimeters), the day each 90 m cell inside the
perimeter burned, kriged from VIIRS and MODIS active-fire detections. Version 1.1 ships
one small GeoTIFF per fire, all on one 90 m lattice of the same Lambert conformal conic
projection (NAD83, central meridian 95 W, standard parallels 49 N and 77 N). Here they
are laid onto one fixed Canada-wide grid on that lattice::

    bkr/obs/fire/burn_date/cfsds.icechunk

``x``/``y`` are cell centres in metres (``crs`` the CF grid mapping), one ``time`` step per
fire year (1 January), in chunks of :data:`CHUNK` x :data:`CHUNK` cells; chunks with no
fire are never written. No two fires of a year share a cell. Variables, following
:mod:`planetary_datasets.fire.schema` and laid out as the MODIS burn-date stores are:

* ``burn_time`` -- the day the cell burned (00:00 of it); NaT outside the fires. CFSDS
  gives a day of year only; its days are those of the detections it is kriged from, which
  are not said to be UTC or local.
* ``burn_status`` -- 1 inside a fire, -1 elsewhere: CFSDS maps fires, not the land
  around them, so cells outside a perimeter are "not mapped", never "unburned".
* ``src_fire_number`` -- the NBAC fire number within the year (the file name's), -1 where
  no fire. With the year it names the NBAC fire.

There is no uncertainty layer. CFSDS's per-pixel covariate tables and daily summaries
(about 9 GB, as CSV) are not copied.

Source: OSF project f48ry (doi:10.17605/OSF.IO/F48RY), ``Fire growth rasters/
<year>_fireDOYrasters.zip``, each checked against OSF's md5. Licence: CC BY 4.0. A
one-off copy that picks up any year not yet written::

    python -m planetary_datasets.providers.fire.cfsds
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import pathlib
import re
import sys
import tempfile
import zipfile
from typing import Iterable, Sequence

import dask.array
import icechunk
import numpy as np
import pandas as pd
import requests
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one
from planetary_datasets.config import get_config
from planetary_datasets.fire import store
from planetary_datasets.providers.fire.burned_area import DATE_FILL, EPOCH, STATUS_FILL

SOURCE = "cfsds"
VERSION = "1.1"
OSF_FOLDER = "https://api.osf.io/v2/nodes/f48ry/files/osfstorage/6854179ee993e0295d4588fa/"
#: The rasters' projection (their own WKT names it "unknown"; the parameters are these).
LCC = (
    "+proj=lcc +lat_0=0 +lon_0=-95 +lat_1=49 +lat_2=77 +x_0=0 +y_0=0 "
    "+ellps=GRS80 +towgs84=0,0,0,0,0,0,0 +units=m +no_defs"
)
CHUNK = 1024
FIRE_FILL = np.int32(-1)
_NAME = re.compile(r"(\d{4})_(\d+)_krig\.tif$")


@dataclasses.dataclass(frozen=True)
class Grid:
    """A north-up grid of ``ny`` x ``nx`` cells of ``cell`` metres, top-left at ``x0``/``y0``."""

    #: Canada on the CFSDS lattice (cell edges at 30 m + 90 k in x, 90 k in y), whole
    #: chunks; the fires of 2002-2024 span x -2,194,260..2,746,020, y 6,357,960..9,298,800.
    x0: float = -2_249_970.0
    y0: float = 9_399_960.0
    nx: int = 56 * CHUNK
    ny: int = 34 * CHUNK
    cell: float = 90.0
    chunk: int = CHUNK

    def coords(self) -> tuple[np.ndarray, np.ndarray]:
        """``x`` (west to east) and ``y`` (north to south) cell centres, metres."""
        x = self.x0 + (np.arange(self.nx) + 0.5) * self.cell
        y = self.y0 - (np.arange(self.ny) + 0.5) * self.cell
        return x, y

    def offset(self, left: float, top: float) -> tuple[int, int]:
        """Row and column of the cell whose top-left corner is ``left``/``top``."""
        col, row = (left - self.x0) / self.cell, (self.y0 - top) / self.cell
        if not (float(col).is_integer() and float(row).is_integer()):
            raise ValueError(f"({left}, {top}) is off the {self.cell} m lattice")
        return int(row), int(col)


GRID = Grid()


@dataclasses.dataclass
class Fire:
    """One fire's day-of-year raster, placed on the grid at ``row``/``col``."""

    number: int
    row: int
    col: int
    doy: np.ndarray  # uint32, 0 where the fire did not burn


def read_fire(path: pathlib.Path, grid: Grid = GRID) -> Fire:
    """One ``<year>_<fire>_krig.tif``, checked to be on the grid's lattice."""
    import rasterio

    match = _NAME.search(path.name)
    if not match:
        raise ValueError(f"{path.name}: not a CFSDS fire raster")
    with rasterio.open(path) as src:
        t = src.transform
        if (t.a, t.e) != (grid.cell, -grid.cell) or t.b or t.d:
            raise ValueError(f"{path.name}: not a north-up {grid.cell} m raster")
        row, col = grid.offset(t.c, t.f)
        data = src.read(1)
        valid = data != src.nodata if src.nodata is not None else np.ones(data.shape, bool)
    doy = np.where(valid, data, 0).astype("uint32")
    if row < 0 or col < 0 or row + doy.shape[0] > grid.ny or col + doy.shape[1] > grid.nx:
        raise ValueError(f"{path.name}: outside the grid")
    return Fire(int(match.group(2)), row, col, doy)


def chunk_arrays(
    fires: Iterable[Fire], year: int, grid: Grid = GRID
) -> dict[tuple[int, int], dict[str, np.ndarray]]:
    """The year's stored arrays for every chunk a fire touches, by chunk ``(row, col)``."""
    start = (pd.Timestamp(year=year, month=1, day=1) - EPOCH).days - 1
    chunks: dict[tuple[int, int], dict[str, np.ndarray]] = {}
    n = grid.chunk
    for fire in fires:
        burned = fire.doy >= 1
        rows, cols = fire.doy.shape
        for cr in range(fire.row // n, (fire.row + rows - 1) // n + 1):
            for cc in range(fire.col // n, (fire.col + cols - 1) // n + 1):
                # The fire's part inside chunk (cr, cc), in fire and in chunk coordinates.
                r0, r1 = max(fire.row, cr * n), min(fire.row + rows, (cr + 1) * n)
                c0, c1 = max(fire.col, cc * n), min(fire.col + cols, (cc + 1) * n)
                part = (slice(r0 - fire.row, r1 - fire.row), slice(c0 - fire.col, c1 - fire.col))
                mask = burned[part]
                if not mask.any():
                    continue
                arrays = chunks.setdefault((cr, cc), _empty_chunk(n))
                here = (slice(r0 - cr * n, r1 - cr * n), slice(c0 - cc * n, c1 - cc * n))
                if (arrays["burn_status"][here][mask] == 1).any():
                    raise ValueError(f"{year} fire {fire.number} overlaps another fire")
                days = start + fire.doy[part].astype("int32")
                arrays["burn_time"][here] = np.where(mask, days, arrays["burn_time"][here])
                arrays["burn_status"][here] = np.where(mask, 1, arrays["burn_status"][here])
                number = arrays["src_fire_number"][here]
                arrays["src_fire_number"][here] = np.where(mask, fire.number, number)
    return chunks


def _empty_chunk(n: int) -> dict[str, np.ndarray]:
    return {
        "burn_time": np.full((n, n), DATE_FILL, "int16"),
        "burn_status": np.full((n, n), STATUS_FILL, "int8"),
        "src_fire_number": np.full((n, n), FIRE_FILL, "int32"),
    }


def _crs_attrs() -> dict:
    from pyproj import CRS

    crs = CRS.from_proj4(LCC)
    attrs = crs.to_cf()
    attrs["crs_wkt"] = crs.to_wkt()
    return attrs


FILLS = {"burn_time": DATE_FILL, "burn_status": STATUS_FILL, "src_fire_number": FIRE_FILL}


def _template(year: int, grid: Grid) -> xr.Dataset:
    """One year of the store, lazily: only its metadata is ever written from this."""
    x, y = grid.coords()
    shape, chunks, dims = (1, grid.ny, grid.nx), (1, grid.chunk, grid.chunk), ("time", "y", "x")

    def lazy(name, attrs):
        fill = FILLS[name]
        data = dask.array.full(shape, fill, dtype=fill.dtype, chunks=chunks)
        return xr.Variable(dims, data, attrs={"grid_mapping": "crs", **attrs})

    date = {"units": f"days since {EPOCH:%Y-%m-%d}", "calendar": "proleptic_gregorian"}
    crs = _crs_attrs()
    return xr.Dataset(
        {
            "burn_time": lazy("burn_time", {**date, "long_name": "day the cell burned"}),
            "burn_status": lazy(
                "burn_status",
                {
                    "flag_values": np.array([-2, -1, 0, 1], dtype="int8"),
                    "flag_meanings": "water unmapped unburned burned",
                },
            ),
            "src_fire_number": lazy("src_fire_number", {"long_name": "NBAC fire number"}),
            "crs": xr.Variable((), np.int32(0), attrs=crs),
        },
        coords={
            "time": ("time", [np.datetime64(f"{year}-01-01", "ns")], {"long_name": "fire year"}),
            "x": ("x", x, {"units": "m", "standard_name": "projection_x_coordinate"}),
            "y": ("y", y, {"units": "m", "standard_name": "projection_y_coordinate"}),
        },
        attrs={
            "fire_schema": "burn_date",
            "source": SOURCE,
            "title": f"Canadian Fire Spread Dataset v{VERSION}, day of burning, 90 m",
            "origin": "OSF f48ry, Fire growth rasters",
            "references": "Barber et al. 2024, Scientific Data 11:764",
            "license": "CC-BY-4.0",
            "Conventions": "CF-1.8",
        },
    )


def _encoding(grid: Grid) -> dict:
    encoding = {
        name: {
            "chunks": (1, grid.chunk, grid.chunk),
            # Codes are never masked to NaN; burn_time decodes its fill to NaT.
            "_FillValue": fill if name == "burn_time" else None,
            "fill_value": fill,
        }
        for name, fill in FILLS.items()
    }
    encoding["time"] = {
        "units": f"days since {EPOCH:%Y-%m-%d}",
        "calendar": "proleptic_gregorian",
        "dtype": "int32",
        "chunks": (1024,),
    }
    return encoding


def write_year(
    repo: icechunk.Repository, year: int, fires: Sequence[Fire], grid: Grid = GRID
) -> bool:
    """Append ``year`` from its fires; False if already written."""
    key = str(year)
    done = store.written(repo)
    if key in done:
        return False
    session = repo.writable_session("main")
    try:
        rows = xr.open_zarr(session.store, consolidated=False).sizes["time"]
    except (FileNotFoundError, KeyError, zarr.errors.GroupNotFoundError):
        rows = 0
    template = _template(year, grid)
    if rows:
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
            encoding=_encoding(grid),
        )
    group = zarr.open_group(session.store, mode="a")
    chunks = chunk_arrays(fires, year, grid)
    n = grid.chunk
    for (cr, cc), arrays in chunks.items():
        for name, values in arrays.items():
            group[name][rows, cr * n : (cr + 1) * n, cc * n : (cc + 1) * n] = values
    group.attrs[multidim.LEDGER_ATTR] = sorted(done | {key})
    session.commit(f"{SOURCE}: {year} ({len(fires)} fires, {len(chunks)} chunks)")
    logger.info(f"{SOURCE}: wrote {year}, {len(fires)} fires in {len(chunks)} chunks")
    return True


def listed(session: requests.Session | None = None) -> dict[int, tuple[str, str]]:
    """Each year's raster zip on OSF: download URL and md5."""
    http = session or requests.Session()
    response = http.get(OSF_FOLDER, params={"page[size]": 100}, timeout=60)
    response.raise_for_status()
    years = {}
    for entry in response.json()["data"]:
        name = entry["attributes"]["name"]
        match = re.fullmatch(r"(\d{4})_fireDOYrasters\.zip", name)
        if match:
            md5 = entry["attributes"]["extra"]["hashes"]["md5"]
            years[int(match.group(1))] = (entry["links"]["download"], md5)
    return years


def _md5(path: pathlib.Path) -> str:
    digest = hashlib.md5(usedforsecurity=False)  # matches the published checksum
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def run(config=None, temp_dir=None) -> int:
    """Copy every year on OSF not yet written, oldest first; years written."""
    repo = store.repo("burn_date", SOURCE, config or get_config())
    done = store.written(repo)
    count = 0
    for year, (url, md5) in sorted(listed().items()):
        if str(year) in done:
            continue
        with tempfile.TemporaryDirectory(dir=temp_dir) as tmp:
            path = download_one(url, pathlib.Path(tmp) / f"{year}.zip", retries=5, timeout=600)
            if path is None:
                raise RuntimeError(f"could not download {url}")
            if _md5(path) != md5:
                raise RuntimeError(f"{url}: checksum differs from OSF's")
            with zipfile.ZipFile(path) as zf:
                members = [m for m in zf.namelist() if _NAME.search(m)]
                zf.extractall(tmp, members)
            fires = [read_fire(pathlib.Path(tmp) / m) for m in members]
        if any(_NAME.search(m).group(1) != str(year) for m in members):
            raise ValueError(f"{url}: holds rasters of another year")
        count += write_year(repo, year, fires)
    return count


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: copy every year not yet written."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.parse_args(argv)
    written = run(get_config())
    logger.info(f"{SOURCE}: done, {written} year(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
