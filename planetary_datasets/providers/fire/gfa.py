"""Global Fire Atlas burn days and spread on the MODIS burned-area grid, shared layout.

The Global Fire Atlas (Andela et al. 2019, ESSD 11:529; updated release v20260408 on
Zenodo, record 17669692) splits MCD64A1 Collection 6.1 burned area into individual fires
and tracks each one's daily spread, 2002 to February 2026. Its day-of-burn GeoTIFFs are on
the MODIS sinusoidal grid of MCD64A1 itself (86,400 x 31,200 cells, about 70 N to 60 S,
two tiles below the grid's top), so they are laid onto the same full grid, chunks and
variables as ``mcd64a1`` and ``vnp64a1``::

    bkr/obs/fire/burn_date/gfa.icechunk

and compare with them cell for cell.

**Fire seasons, not years.** Each file covers one *fire season*: for every MODIS tile,
twelve months starting at a fixed calendar month (the season is centred on the tile's
climatological peak burning month), labelled by the calendar year it starts in. A
season's day-of-burn values are plain day-of-year numbers, so in a tile whose season
starts in June, day 20 is 20 January of the *next* year. That start month is not
published, so it is found here per tile (:func:`season_start_month`): GFA is MCD64A1
split into fires, so for sample seasons each burned cell's two candidate dates are
looked up in the ``mcd64a1`` store, and the start month that agrees with the most
cells is taken. Every cell is then given the one candidate date inside its tile's
season. ``src_season_start_month`` keeps the month found for each tile.

GFA's day of burn is MCD64A1's burn date *adjusted* by its fire-tracking filters, so about
85% of cells carry exactly MCD64A1's date and nearly all the rest one within three days;
in the sample checked, only 1-2% of cells matched MCD64A1 in the other candidate year.

Variables (``time`` is 1 January of the season's label year):

* ``burn_time`` -- the decoded day the cell burned (00:00 of it); NaT elsewhere.
* ``burn_status`` -- 1 where the cell burned in that season, -1 elsewhere (GFA does not
  say which other cells were mapped; ``mcd64a1``'s ``burn_status`` does).
* ``src_fire_line_time`` -- the day the cell was on its fire's line (decoded likewise).
* ``src_speed`` -- the fire's spread speed at the cell, km/day; NaN where none.
* ``src_direction`` -- the dominant spread direction, 1 north, 2 northeast ... 8 northwest
  clockwise, 0 none (multi-day fires only).
* ``src_season_start_month`` (``y``, ``x``) -- the tile's season start month, 0 where
  no fire.

The latest two seasons are incomplete, as the release notes say. GFA's per-fire
perimeter and ignition shapefiles and its 0.25-degree monthly summaries are not copied
here.

Licence: CC BY 4.0. A one-off copy from the downloaded zips (md5-checked against Zenodo)
in one directory::

    python -m planetary_datasets.providers.fire.gfa /path/to/zips
"""

from __future__ import annotations

import argparse
import dataclasses
import pathlib
import re
import sys
import zipfile
from typing import Sequence

import dask.array
import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.common import multidim
from planetary_datasets.config import get_config
from planetary_datasets.fire import store
from planetary_datasets.providers.fire.burned_area import (
    DATE_FILL,
    EPOCH,
    GRID,
    STATUS_FILL,
    TileGrid,
    _crs_attrs,
)

SOURCE = "gfa"
RELEASE = "v20260408"
RECORD = "17669692"
#: Rows of the full MODIS grid above the GFA rasters' top edge (two tiles).
ROW_OFFSET = 4800
#: Seasons whose cells are matched with MCD64A1 to find a tile's season start month.
SAMPLE_SEASONS = (2004, 2008, 2012, 2016, 2020)
#: A tile with fewer agreeing cells than this falls back on GFA's own burn months.
MIN_VOTES = 200
MONTH_FILL = np.int8(0)
#: The release's 500 m layers: zip, and the dtype a row of tiles is read as.
LAYERS = {
    "day_of_burn": ("GeoTIFF_day_of_burn.zip", "int16"),
    "fire_line": ("GeoTIFF_fire_line.zip", "int16"),
    "speed": ("GeoTIFF_speed.zip", "float32"),
    "direction": ("GeoTIFF_direction.zip", "int8"),
}
_MEMBER = re.compile(r"GFA_v\d+_(day_of_burn|fire_line|speed|direction)_(\d{4})\.tif$")


def candidates(doy: np.ndarray, season: int) -> tuple[np.ndarray, np.ndarray]:
    """Days since :data:`EPOCH` of day-of-year ``doy`` in ``season`` and in the year after."""
    doy = np.asarray(doy).astype("int32")
    first = (pd.Timestamp(year=season, month=1, day=1) - EPOCH).days - 1
    following = (pd.Timestamp(year=season + 1, month=1, day=1) - EPOCH).days - 1
    return first + doy, following + doy


def decode(doy: np.ndarray, season: int, start_month: int) -> np.ndarray:
    """Day-of-year codes of a season's cells as days since :data:`EPOCH` (fill below 1).

    The season runs twelve months from ``start_month`` of ``season``; each code is the
    candidate date inside it (the first, where a leap day makes both fit).
    """
    doy = np.asarray(doy)
    this, after = candidates(doy, season)
    opens = (pd.Timestamp(year=season, month=start_month, day=1) - EPOCH).days
    closes = (pd.Timestamp(year=season + 1, month=start_month, day=1) - EPOCH).days
    days = np.where((this >= opens) & (this < closes), this, after)
    return np.where(doy >= 1, days, DATE_FILL).astype("int16")


def _month_of(days: np.ndarray) -> np.ndarray:
    return (EPOCH + pd.to_timedelta(days, unit="D")).month.to_numpy()


def best_start(votes: np.ndarray) -> int:
    """The start month whose window agrees with most matches.

    ``votes[m - 1, k]`` counts cells of calendar month ``m`` that MCD64A1 confirms in the
    season's first (``k`` 0) or following (``k`` 1) year. A window starting at ``s`` puts
    months ``>= s`` in the first year and the rest in the following one.
    """
    return _best(_scores(votes))


def _scores(votes: np.ndarray) -> np.ndarray:
    return np.array([votes[s - 1 :, 0].sum() + votes[: s - 1, 1].sum() for s in range(1, 13)])


def _best(scores: np.ndarray, prefer: int | None = None) -> int:
    """The best-scoring start month; among ties, the one nearest ``prefer`` (cyclically)."""
    tied = np.flatnonzero(scores == scores.max()) + 1
    if prefer is None:
        return int(tied[0])
    distance = np.minimum((tied - prefer) % 12, (prefer - tied) % 12)
    return int(tied[np.argmin(distance)])


def fallback_start(months: np.ndarray) -> int:
    """A start month from burn months alone: six months before the busiest month."""
    counts = np.bincount(months, minlength=13)[1:]
    return int((np.argmax(counts) - 6) % 12) + 1


@dataclasses.dataclass
class Mcd64a1:
    """Raw ``burn_time`` (days since :data:`EPOCH`) of the ``mcd64a1`` store, by month."""

    group: zarr.Group
    months: dict[pd.Timestamp, int]

    @classmethod
    def open(cls, config=None) -> "Mcd64a1":
        """The configured ``mcd64a1`` store's ``burn_time``, indexed by month."""
        repo = store.repo("burn_date", "mcd64a1", config)
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
        units = group["time"].attrs["units"]
        base = pd.Timestamp(units.split("since", 1)[1].strip())
        times = base + pd.to_timedelta(group["time"][:], unit="D")
        return cls(group, {t: i for i, t in enumerate(times)})

    def days(self, season: int, ys: slice, xs: slice) -> np.ndarray:
        """Burn days of the two calendar years from ``season``, months stacked."""
        rows = [
            self.months[m]
            for m in pd.date_range(f"{season}-01-01", f"{season + 1}-12-01", freq="MS")
            if m in self.months
        ]
        return np.stack([self.group["burn_time"][r, ys, xs] for r in rows])


def season_start_month(
    seasons: dict[int, np.ndarray], mcd: Mcd64a1 | None, ys: slice, xs: slice
) -> int | None:
    """One tile's season start month from sample seasons' day-of-burn arrays (tile-sized).

    ``None`` if the tile never burned in them.
    """
    votes = np.zeros((12, 2), dtype="int64")
    months = []
    for season, doy in seasons.items():
        burned = doy >= 1
        if not burned.any():
            continue
        this, after = candidates(doy[burned], season)
        month = _month_of(this)
        months.append(month)
        if mcd is None:
            continue
        seen = mcd.days(season, ys, xs)[:, burned]
        for k, days in enumerate((this, after)):
            hit = (seen == days[None]).any(0)
            np.add.at(votes[:, k], month[hit] - 1, 1)
    if not months:
        return None
    guess = fallback_start(np.concatenate(months))
    if votes.sum() >= MIN_VOTES:
        # Months with no burns tie; the climatological guess breaks the tie.
        return _best(_scores(votes), prefer=guess)
    return guess


# --------------------------------------------------------------------------- the store

FILLS = {
    "burn_time": DATE_FILL,
    "burn_status": STATUS_FILL,
    "src_fire_line_time": DATE_FILL,
    "src_speed": np.float32(np.nan),
    "src_direction": np.int8(0),
}
#: Variables whose fill is a code, never masked to NaN.
_UNMASKED = ("burn_status", "src_direction")


def _template(season: int, grid: TileGrid) -> xr.Dataset:
    x, y = grid.coords()
    shape, chunks, dims = (1, len(y), len(x)), (1, grid.px, grid.px), ("time", "y", "x")

    def lazy(name, attrs):
        fill = FILLS[name]
        data = dask.array.full(shape, fill, dtype=fill.dtype, chunks=chunks)
        return xr.Variable(dims, data, attrs={"grid_mapping": "crs", **attrs})

    date = {"units": f"days since {EPOCH:%Y-%m-%d}", "calendar": "proleptic_gregorian"}
    month = dask.array.full((len(y), len(x)), MONTH_FILL, dtype="int8", chunks=chunks[1:])
    return xr.Dataset(
        {
            "burn_time": lazy("burn_time", {**date, "long_name": "UTC day the cell burned"}),
            "burn_status": lazy(
                "burn_status",
                {
                    "flag_values": np.array([-2, -1, 0, 1], dtype="int8"),
                    "flag_meanings": "water unmapped unburned burned",
                },
            ),
            "src_fire_line_time": lazy(
                "src_fire_line_time", {**date, "long_name": "UTC day the cell was on the fire line"}
            ),
            "src_speed": lazy("src_speed", {"units": "km/day", "long_name": "fire spread speed"}),
            "src_direction": lazy(
                "src_direction",
                {
                    "long_name": "dominant direction of spread (multi-day fires)",
                    "flag_values": np.arange(9, dtype="int8"),
                    "flag_meanings": "none north northeast east southeast south southwest west"
                    " northwest",
                },
            ),
            "src_season_start_month": xr.Variable(
                ("y", "x"),
                month,
                {"grid_mapping": "crs", "long_name": "first month of the tile's fire season"},
            ),
            "crs": xr.Variable((), np.int32(0), attrs=_crs_attrs()),
        },
        coords={
            "time": (
                "time",
                [np.datetime64(f"{season}-01-01", "ns")],
                {"long_name": "1 January of the fire season's label year"},
            ),
            "x": ("x", x, {"units": "m", "standard_name": "projection_x_coordinate"}),
            "y": ("y", y, {"units": "m", "standard_name": "projection_y_coordinate"}),
        },
        attrs={
            "fire_schema": "burn_date",
            "source": SOURCE,
            "title": f"Global Fire Atlas {RELEASE}, day of burn and spread per fire season",
            "origin": f"Zenodo record {RECORD}, " + ", ".join(z for z, _ in LAYERS.values()),
            "references": "Andela et al. 2019, ESSD 11:529; Andela and Jones, update",
            "license": "CC-BY-4.0",
            "Conventions": "CF-1.8",
        },
    )


def _encoding(grid: TileGrid) -> dict:
    encoding = {
        name: {
            "chunks": (1, grid.px, grid.px),
            "_FillValue": None if name in _UNMASKED else fill,
            "fill_value": fill,
        }
        for name, fill in FILLS.items()
    }
    encoding["src_season_start_month"] = {
        "chunks": (grid.px, grid.px),
        "_FillValue": None,
        "fill_value": MONTH_FILL,
    }
    encoding["time"] = {
        "units": f"days since {EPOCH:%Y-%m-%d}",
        "calendar": "proleptic_gregorian",
        "dtype": "int32",
        "chunks": (1024,),
    }
    return encoding


def write_season(
    repo: icechunk.Repository,
    season: int,
    read_band,
    starts: dict[tuple[int, int], int],
    grid: TileGrid = GRID,
) -> bool:
    """Append one season; ``read_band(layer, v)`` gives a layer's tile row ``v``.

    ``starts`` holds each burning tile's season start month. False if already written.
    """
    key = str(season)
    done = store.written(repo)
    if key in done:
        return False
    session = repo.writable_session("main")
    try:
        rows = xr.open_zarr(session.store, consolidated=False).sizes["time"]
    except (FileNotFoundError, KeyError, zarr.errors.GroupNotFoundError):
        rows = 0
    template = _template(season, grid)
    if rows:
        template.drop_vars(["x", "y", "crs", "src_season_start_month"]).to_zarr(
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
    tiles = 0
    bands, band_row = {}, None
    for (v, h), start in sorted(((v, h), m) for (h, v), m in starts.items()):
        if band_row != v:
            bands, band_row = {layer: read_band(layer, v) for layer in LAYERS}, v
        ys, xs = grid.region(h, v)
        doy = bands["day_of_burn"][:, xs]
        burned = doy >= 1
        if not rows:
            group["src_season_start_month"][ys, xs] = np.full(doy.shape, start, "int8")
        if not burned.any():
            continue
        group["burn_time"][rows, ys, xs] = decode(doy, season, start)
        group["burn_status"][rows, ys, xs] = np.where(burned, 1, STATUS_FILL).astype("int8")
        group["src_fire_line_time"][rows, ys, xs] = decode(bands["fire_line"][:, xs], season, start)
        speed = bands["speed"][:, xs]
        group["src_speed"][rows, ys, xs] = np.where(speed > 0, speed, np.nan).astype("float32")
        group["src_direction"][rows, ys, xs] = bands["direction"][:, xs]
        tiles += 1
    group.attrs[multidim.LEDGER_ATTR] = sorted(done | {key})
    session.commit(f"{SOURCE}: season {season} ({tiles} tiles)")
    logger.info(f"{SOURCE}: wrote season {season}, {tiles} tiles")
    return True


# ------------------------------------------------------------------------------ inputs


class Rasters:
    """The release's 500 m GeoTIFFs, read a row of tiles at a time.

    The zips' members are deflated, which makes reading a window deep into one slow, so
    they are extracted once under ``<folder>/extracted/<layer>/``.
    """

    def __init__(self, folder, grid: TileGrid = GRID, row_offset: int = ROW_OFFSET):
        """Extract (once) and index the zips in ``folder``: every layer's file per season."""
        self.folder = pathlib.Path(folder)
        self.grid = grid
        self.row_offset = row_offset
        self.members: dict[str, dict[int, pathlib.Path]] = {}
        for layer, (name, _) in LAYERS.items():
            target = self.folder / "extracted" / layer
            target.mkdir(parents=True, exist_ok=True)
            found = {}
            with zipfile.ZipFile(self.folder / name) as zf:
                for info in zf.infolist():
                    m = _MEMBER.search(info.filename)
                    if not m or m.group(1) != layer:
                        continue
                    path = target / pathlib.PurePosixPath(info.filename).name
                    if not path.exists() or path.stat().st_size != info.file_size:
                        partial = path.with_suffix(".part")
                        with zf.open(info) as src, open(partial, "wb") as dst:
                            while block := src.read(1 << 24):
                                dst.write(block)
                        partial.replace(path)
                    found[int(m.group(2))] = path
            self.members[layer] = found

    def seasons(self) -> list[int]:
        """Season labels every layer has, oldest first."""
        return sorted(set.intersection(*(set(m) for m in self.members.values())))

    def band(self, layer: str, season: int, v: int) -> np.ndarray:
        """Tile row ``v`` of a layer and season, every tile across (0 outside the rasters).

        The rasters are stored in full-width strips, so a row of tiles is read at once.
        """
        import rasterio
        from rasterio.windows import Window

        px, width = self.grid.px, self.grid.nh * self.grid.px
        _, dtype = LAYERS[layer]
        out = np.zeros((px, width), dtype=dtype)
        top = v * px - self.row_offset
        path = self.members[layer][season]
        with rasterio.open(path) as src:
            top_edge = self.grid.nv / 2 * self.grid.tile_m - self.row_offset * self.grid.cell_m
            if (
                src.width != width
                or not np.isclose(src.transform.a, self.grid.cell_m)
                or not np.isclose(src.transform.f, top_edge)
            ):
                raise ValueError(f"{path}: not the MODIS grid {self.row_offset} rows down")
            r0, r1 = max(top, 0), min(top + px, src.height)
            if r1 > r0:
                window = Window(0, r0, width, r1 - r0)
                out[r0 - top : r1 - top] = src.read(1, window=window).astype(dtype)
        return out


def find_starts(
    rasters: Rasters, mcd: Mcd64a1 | None, grid: TileGrid = GRID
) -> dict[tuple[int, int], int]:
    """Every tile's season start month (tiles that never burn in the sample are left out)."""
    sample = [s for s in SAMPLE_SEASONS if s in rasters.seasons()]
    starts = {}
    for v in range(grid.nv):
        bands = {s: rasters.band("day_of_burn", s, v) for s in sample}
        for h in range(grid.nh):
            ys, xs = grid.region(h, v)
            seasons = {s: band[:, xs] for s, band in bands.items()}
            start = season_start_month(seasons, mcd, ys, xs)
            if start is not None:
                starts[(h, v)] = start
                logger.debug(f"{SOURCE}: h{h:02d}v{v:02d} season starts in month {start}")
    return starts


def run(folder, config=None) -> int:
    """Copy every season not yet written from the zips in ``folder``; seasons written."""
    config = config or get_config()
    repo = store.repo("burn_date", SOURCE, config)
    rasters = Rasters(folder)
    todo = [s for s in rasters.seasons() if str(s) not in store.written(repo)]
    if not todo:
        return 0
    starts = find_starts(rasters, Mcd64a1.open(config))
    logger.info(f"{SOURCE}: season start months for {len(starts)} tiles")
    count = 0
    for season in todo:
        read = lambda layer, v, s=season: rasters.band(layer, s, v)  # noqa: E731
        count += write_season(repo, season, read, starts)
    return count


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: copy every season not yet written."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("folder", help="directory holding the release's GeoTIFF_*.zip")
    args = parser.parse_args(argv)
    written = run(args.folder, get_config())
    logger.info(f"{SOURCE}: done, {written} season(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
