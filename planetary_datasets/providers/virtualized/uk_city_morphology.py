"""Open building morphology inputs for a UK city region (Edinburgh), read in place.

Inputs, all under the Open Government Licence v3 or the equivalent OS OpenData licence:

* Scottish public-sector LiDAR digital surface and terrain models (DSM and DTM), Cloud Optimized
  GeoTIFFs in ``s3://srsp-open-data`` (eu-west-2, anonymous), British National Grid (EPSG:27700),
  phases 1 to 6 (1 m for phases 1 and 2, 0.5 m after). Nothing is copied: a small append-only
  Icechunk tile index records each tile's phase, product, grid bounds and URI, and
  :func:`building_heights` reads windows of the tiles in place. The rasters are never mirrored.
* OS OpenMap - Local building polygons (``Building`` layer, no heights), downloaded anonymously
  from the OS Downloads API, cut to the region and archived as one small GeoParquet by
  :func:`write_footprints`.

Heights are the normalised surface ``DSM - DTM`` summarised inside each footprint. Google Open
Buildings (2.5D heights and v3 polygons) does not cover Europe, so it is not used. ODbL sources
(Overture, OSM, Microsoft footprints) are not read here; they would need an explicit opt-in.

Licence: Open Government Licence v3.0. Attribution: "Contains Scottish Government and Scottish
Public Sector LiDAR data, Crown copyright, licensed under the Open Government Licence v3.0"
(each phase adds its own credit line, e.g. phase 5 "Crown copyright Scottish Government and Fugro
(2021)") and "Contains Ordnance Survey data (c) Crown copyright and database right".

The index store claims the root attribute ``writer`` for the duration of a write. Appends only
add tiles of a phase not older than the newest stored phase and never change a stored row.
"""

from __future__ import annotations

import contextlib
import re
from typing import Any, Iterable, Sequence

import numpy as np
import pandas as pd
from loguru import logger

BUCKET = "srsp-open-data"
REGION = "eu-west-2"
PHASES = (1, 2, 3, 4, 5, 6)
PRODUCTS = ("dsm", "dtm")
#: Edinburgh and surroundings, British National Grid metres (west, south, east, north).
EDINBURGH_BBOX = (305_000.0, 655_000.0, 340_000.0, 685_000.0)
STORE_PREFIX = "bkr/obs/urban/uk_city_morphology.icechunk"
FOOTPRINT_PREFIX = "bkr/obs/urban/uk_city_morphology"
OS_DOWNLOAD_URL = "https://api.os.uk/downloads/v1/products/OpenMapLocal/downloads"
USER_AGENT = "planetary-datasets-uk-city-morphology"
LICENSE = "Open Government Licence v3.0"
LICENSE_URL = "https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/"
LIDAR_ATTRIBUTION = (
    "Contains Scottish Government and Scottish Public Sector LiDAR data, Crown copyright, "
    "licensed under the Open Government Licence v3.0"
)
OS_LICENSE_URL = "https://www.ordnancesurvey.co.uk/documents/licensing/os-opendata-licence.pdf"
OS_ATTRIBUTION = "Contains Ordnance Survey data (c) Crown copyright and database right"
_GRID_LETTERS = "ABCDEFGHJKLMNOPQRSTUVWXYZ"
_TILE = re.compile(r"^(?P<sq>[A-Z]{2})(?P<e>\d)(?P<n>\d)(?P<q>NE|NW|SE|SW)?_")
WIDTHS = {"uri": 160, "tile": 8, "product": 3}


class OutOfOrder(ValueError):
    """The tiles to append are of an older phase than the newest stored one."""


def os_grid_bounds(tile: str) -> tuple[float, float, float, float]:
    """British National Grid bounds ``(xmin, ymin, xmax, ymax)`` of a tile name.

    Names look like ``NT27SE`` (a 5 km quarter of a 10 km square) or ``NT27`` (the whole
    10 km square), with an optional ``_...`` suffix such as ``NT27SE_50CM_DSM_PHASE5``.

    Raises:
        ValueError: when the name is not a tile name.
    """
    match = _TILE.match(tile if "_" in tile else tile + "_")
    if match is None:
        raise ValueError(f"not an OS grid tile name: {tile!r}")
    first, second = (_GRID_LETTERS.index(c) for c in match["sq"])
    east_100 = ((first - 2) % 5) * 5 + second % 5
    north_100 = 19 - (first // 5) * 5 - second // 5
    size = 10_000.0 if match["q"] is None else 5_000.0
    west = east_100 * 100_000.0 + int(match["e"]) * 10_000.0
    south = north_100 * 100_000.0 + int(match["n"]) * 10_000.0
    quarter = match["q"] or ""
    if "E" in quarter:
        west += 5_000.0
    if "N" in quarter:
        south += 5_000.0
    return west, south, west + size, south + size


def _resolution(phase: int) -> float:
    return 1.0 if phase <= 2 else 0.5


def list_tiles(
    phases: Iterable[int] = PHASES,
    products: Iterable[str] = PRODUCTS,
    bbox: Sequence[float] = EDINBURGH_BBOX,
    fs: Any = None,
) -> pd.DataFrame:
    """LiDAR raster tiles intersecting ``bbox``, from an anonymous bucket listing.

    Args:
        phases: Phases to list.
        products: ``dsm`` and/or ``dtm``.
        bbox: ``(xmin, ymin, xmax, ymax)`` in EPSG:27700.
        fs: An fsspec filesystem (default anonymous S3 in the bucket's region).

    Returns:
        One row per tile sorted by ``(phase, product, tile)`` with ``uri``, ``size_bytes``,
        ``resolution_m`` and the tile bounds.
    """
    if fs is None:
        import s3fs

        fs = s3fs.S3FileSystem(anon=True, client_kwargs={"region_name": REGION})
    west, south, east, north = bbox
    rows = []
    for phase in phases:
        for product in products:
            root = f"{BUCKET}/lidar/phase-{phase}/{product}/27700/gridded"
            try:
                entries = fs.ls(root, detail=True)
            except FileNotFoundError:
                continue
            for entry in entries:
                name = entry["name"].rsplit("/", 1)[-1]
                if not name.endswith(".tif"):
                    continue
                try:
                    xmin, ymin, xmax, ymax = os_grid_bounds(name)
                except ValueError:
                    logger.warning(f"uk city morphology: skipped unrecognised file {name}")
                    continue
                if xmax <= west or xmin >= east or ymax <= south or ymin >= north:
                    continue
                rows.append(
                    {
                        "phase": phase,
                        "product": product,
                        "tile": name.split("_")[0],
                        "uri": f"s3://{entry['name']}",
                        "size_bytes": int(entry["size"]),
                        "resolution_m": _resolution(phase),
                        "xmin": xmin,
                        "ymin": ymin,
                        "xmax": xmax,
                        "ymax": ymax,
                    }
                )
    frame = pd.DataFrame(
        rows,
        columns=[
            "phase",
            "product",
            "tile",
            "uri",
            "size_bytes",
            "resolution_m",
            "xmin",
            "ymin",
            "xmax",
            "ymax",
        ],
    )
    return frame.sort_values(["phase", "product", "tile"]).reset_index(drop=True)


def _dataset(frame: pd.DataFrame):
    import xarray as xr

    text = {}
    for key, width in WIDTHS.items():
        values = frame[key].astype(str)
        too_long = values.str.len() > width
        if too_long.any():
            raise ValueError(f"{key} longer than {width} characters: {values[too_long].iloc[0]!r}")
        text[key] = values.to_numpy().astype(f"<U{width}")
    ds = xr.Dataset(
        {
            "phase": ("tile_index", frame["phase"].to_numpy("int8")),
            "size_bytes": ("tile_index", frame["size_bytes"].to_numpy("int64")),
            "resolution_m": ("tile_index", frame["resolution_m"].to_numpy("float32")),
            **{
                k: ("tile_index", frame[k].to_numpy("float64"))
                for k in ("xmin", "ymin", "xmax", "ymax")
            },
            **{k: ("tile_index", v) for k, v in text.items()},
        }
    )
    ds.attrs = {
        "title": "Scottish public-sector LiDAR DSM/DTM tile index (EPSG:27700)",
        "source": f"s3://{BUCKET}/lidar",
        "license": LICENSE,
        "license_url": LICENSE_URL,
        "attribution": LIDAR_ATTRIBUTION,
        "note": "An index only: no pixels. Read windows in place with building_heights.",
    }
    return ds


def _group(repo):
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        return zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return None


def stored_uris(repo) -> set[str]:
    """URIs of the tiles already in the index (empty for a store that does not exist yet)."""
    group = _group(repo)
    if group is None or "uri" not in group:
        return set()
    return set(group["uri"][:].tolist())


def _stored_rows(repo) -> int:
    group = _group(repo)
    return int(group["uri"].shape[0]) if group is not None and "uri" in group else 0


def append_tiles(repo, frame: pd.DataFrame, name: str) -> int:
    """Append tiles not yet stored, as one commit, holding the writer claim as ``name``.

    Rows whose ``uri`` is stored are skipped and stored rows are never touched. The new rows
    are appended in ``(phase, product, tile)`` order and must be of a phase not older than the
    newest stored phase, else :class:`OutOfOrder` is raised before anything is written. After
    the commit the new rows are read back and the store is checked for duplicate URIs and the
    expected row count.

    Returns:
        Rows added.

    Raises:
        OutOfOrder: for tiles of a phase older than the newest stored one.
        AssertionError: when the readback after the commit disagrees.
    """
    from planetary_datasets.providers.odim.pvol import writer_claim

    frame = frame.sort_values(["phase", "product", "tile"]).reset_index(drop=True)
    with writer_claim(repo, name):
        new = frame[~frame["uri"].isin(stored_uris(repo))].reset_index(drop=True)
        if new.empty:
            return 0
        group = _group(repo)
        exists = group is not None and "phase" in group
        last_phase = int(group["phase"][-1]) if exists and group["phase"].shape[0] else 0
        if int(new["phase"].min()) < last_phase:
            raise OutOfOrder(f"phase {int(new['phase'].min())} is older than stored {last_phase}")
        before = _stored_rows(repo)
        ds = _dataset(new)
        session = repo.writable_session("main")
        if exists:
            ds.drop_attrs().to_zarr(session.store, append_dim="tile_index", consolidated=False)
        else:
            ds.to_zarr(session.store, mode="a", consolidated=False)
        session.commit(f"uk city morphology: add {len(new)} LiDAR tiles")
        readback(repo, new, expect_rows=before + len(new))
        return len(new)


def readback(repo, frame: pd.DataFrame, expect_rows: int | None = None) -> None:
    """Check every row of ``frame`` is in the store with equal values.

    Args:
        repo: The index repository.
        frame: Rows that must be stored.
        expect_rows: The exact number of stored rows, when known.

    Raises:
        AssertionError: on a duplicate URI, a wrong row count, a missing row, a column that
            differs or a phase order that is not ascending.
    """
    import xarray as xr

    stored = xr.open_zarr(repo.readonly_session("main").store, consolidated=False).load()
    table = stored.to_dataframe()
    assert not table["uri"].duplicated().any(), "duplicate uri in the store"
    if expect_rows is not None:
        assert len(table) == expect_rows, f"{len(table)} rows stored, expected {expect_rows}"
    table = table.set_index("uri")
    want = frame.set_index("uri")
    missing = want.index.difference(table.index)
    assert len(missing) == 0, f"{len(missing)} tiles missing from the store"
    for column in want.columns:
        got = table.loc[want.index, column]
        assert (got.to_numpy() == want[column].to_numpy()).all(), f"column {column} differs"
    assert (np.diff(stored["phase"].to_numpy()) >= 0).all(), "phase order is not ascending"


def footprints(zip_path: str, bbox: Sequence[float] = EDINBURGH_BBOX):
    """OS OpenMap - Local building polygons inside ``bbox`` from a downloaded area zip.

    Args:
        zip_path: The ESRI Shapefile zip of the 100 km area (``NT`` for Edinburgh).
        bbox: ``(xmin, ymin, xmax, ymax)`` in EPSG:27700.

    Returns:
        GeoDataFrame with ``ID`` and ``FEATCODE`` in EPSG:27700. The product has no heights.
    """
    import zipfile

    import geopandas as gpd

    with zipfile.ZipFile(zip_path) as archive:
        names = [n for n in archive.namelist() if n.endswith("_Building.shp")]
    if len(names) != 1:
        raise ValueError(f"expected one Building layer in {zip_path}, found {names}")
    return gpd.read_file(f"zip://{zip_path}!{names[0]}", bbox=tuple(bbox))


def _md5(file: str) -> str:
    import hashlib

    digest = hashlib.md5()
    with open(file, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def download_area(area: str, directory: str) -> str:
    """Download the OS OpenMap - Local shapefile zip of a 100 km grid ``area`` (e.g. ``NT``).

    The OS Downloads API is anonymous. The file is written into ``directory`` under the base
    name of the published file name; a file that exists with the published md5 is reused, and
    a download whose md5 differs is removed and raises.

    Returns:
        The zip path.

    Raises:
        ValueError: for an unknown area or a listing that lacks the expected fields.
        OSError: on an md5 mismatch.
    """
    import os

    import requests

    listing = requests.get(OS_DOWNLOAD_URL, headers={"User-Agent": USER_AGENT}, timeout=60)
    listing.raise_for_status()
    entries = listing.json()
    needed = {"area", "format", "fileName", "url", "md5"}
    if not isinstance(entries, list) or not all(
        isinstance(e, dict) and needed <= e.keys() for e in entries
    ):
        raise ValueError("unexpected OS Downloads listing")
    entry = next(
        (e for e in entries if e["area"] == area and e["format"].endswith("Shapefile")), None
    )
    if entry is None:
        raise ValueError(f"no OS OpenMap - Local shapefile for area {area!r}")
    path = os.path.join(directory, os.path.basename(entry["fileName"]))
    if os.path.exists(path) and _md5(path) == entry["md5"]:
        return path
    headers = {"User-Agent": USER_AGENT}
    with requests.get(entry["url"], headers=headers, stream=True, timeout=300) as response:
        response.raise_for_status()
        with open(path + ".part", "wb") as handle:
            for block in response.iter_content(1 << 20):
                handle.write(block)
    if _md5(path + ".part") != entry["md5"]:
        os.remove(path + ".part")
        raise OSError(f"md5 mismatch for {entry['fileName']}")
    os.replace(path + ".part", path)
    return path


def write_footprints(gdf, name: str, config=None) -> str:
    """Archive building polygons as one GeoParquet with licence sidecars; never overwrites.

    Raises:
        planetary_datasets.common.vector_archive.AlreadyArchived: when the file exists.
    """
    import io

    import pyarrow.parquet as pq

    from planetary_datasets.common.vector_archive import write_archive

    attrs = {
        "title": "OS OpenMap - Local buildings, Edinburgh region (no heights)",
        "source": "OS OpenMap - Local (OS Downloads API), Building layer",
        "license": "OS OpenData licence (Open Government Licence v3.0)",
        "license_url": OS_LICENSE_URL,
        "attribution": OS_ATTRIBUTION,
        "crs": "EPSG:27700",
        "rows": str(len(gdf)),
    }
    buffer = io.BytesIO()
    gdf.to_parquet(buffer, index=False)
    buffer.seek(0)
    table = pq.read_table(buffer)
    return write_archive(
        table,
        FOOTPRINT_PREFIX,
        name,
        attrs,
        {"LICENSE.txt": f"{OS_ATTRIBUTION}\n{attrs['license']}\n{attrs['license_url']}\n"},
        config,
    )


@contextlib.contextmanager
def _gdal_env():
    import rasterio

    with rasterio.Env(
        AWS_NO_SIGN_REQUEST="YES",
        AWS_REGION=REGION,
        GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR",
    ):
        yield


def _valid(array: np.ndarray, nodata) -> np.ndarray:
    ok = np.isfinite(array)
    if nodata is not None and np.isfinite(nodata):
        ok &= array != nodata
    return ok


def _aligned(a, b) -> bool:
    return (
        a.crs == b.crs
        and a.crs is not None
        and a.crs.to_epsg() == 27700
        and a.shape == b.shape
        and a.transform.almost_equals(b.transform)
    )


def building_heights(gdf, tiles: pd.DataFrame, percentile: float = 90.0) -> pd.DataFrame:
    """Height of each footprint from ``DSM - DTM`` read in place, one phase's tiles.

    Each footprint is read from the tile that holds its centroid; a footprint that crosses a
    tile edge uses only the part inside that tile. A pixel counts when it is finite and not
    equal to the nodata value of either raster (each raster's own value is used). Footprints
    that cover no pixel centre are retried with every touched pixel. A tile pair whose rasters
    are not in EPSG:27700 or differ in shape or transform is skipped with a warning and its
    footprints get NaN; the skipped pairs are listed in ``result.attrs["skipped_tiles"]``.

    The raw ``DSM - DTM`` values are kept, so they can be negative (vegetation removed from the
    DTM, registration error). The published statistics clip at 0 and ``n_negative_pixels``
    counts the clipped pixels. The percentile is a heuristic for the roof height, not a
    measured eave or ridge height.

    Args:
        gdf: Footprints in EPSG:27700 with an ``ID`` column.
        tiles: Rows from :func:`list_tiles` of one phase, both products.
        percentile: Percentile of the clipped ``DSM - DTM`` inside the footprint, published as
            ``height_pctl_m``.

    Returns:
        ``ID``, ``height_pctl_m``, ``height_median_m``, ``height_max_m``, ``n_pixels`` and
        ``n_negative_pixels``.

    Raises:
        ValueError: for tiles of more than one phase or footprints not in EPSG:27700.
    """
    import rasterio
    from rasterio import features, windows
    from rasterio.errors import WindowError

    if tiles["phase"].nunique() != 1:
        raise ValueError("pass the tiles of one phase")
    if gdf.crs is None or gdf.crs.to_epsg() != 27700:
        raise ValueError("footprints must be in EPSG:27700")
    dsm = tiles[tiles["product"] == "dsm"].set_index("tile")
    dtm = tiles[tiles["product"] == "dtm"].set_index("tile")
    out = pd.DataFrame(
        {
            "ID": gdf["ID"].to_numpy(),
            "height_pctl_m": np.nan,
            "height_median_m": np.nan,
            "height_max_m": np.nan,
            "n_pixels": 0,
            "n_negative_pixels": 0,
        }
    )
    skipped: list[str] = []
    centre = gdf.geometry.centroid
    with _gdal_env():
        for tile in dsm.index.intersection(dtm.index):
            row = dsm.loc[tile]
            inside = (
                (centre.x >= row["xmin"])
                & (centre.x < row["xmax"])
                & (centre.y >= row["ymin"])
                & (centre.y < row["ymax"])
            ).to_numpy()
            if not inside.any():
                continue
            with rasterio.open(row["uri"]) as a, rasterio.open(dtm.loc[tile, "uri"]) as b:
                if not _aligned(a, b):
                    logger.warning(f"uk city morphology: tile {tile} DSM and DTM are not aligned")
                    skipped.append(tile)
                    continue
                for i in np.flatnonzero(inside):
                    geom = gdf.geometry.iloc[i]
                    try:
                        raw_win = windows.from_bounds(*geom.bounds, transform=a.transform)
                        col0, row0 = np.floor(raw_win.col_off), np.floor(raw_win.row_off)
                        col1 = np.ceil(raw_win.col_off + raw_win.width)
                        row1 = np.ceil(raw_win.row_off + raw_win.height)
                        win = windows.Window(col0, row0, col1 - col0, row1 - row0).intersection(
                            windows.Window(0, 0, a.width, a.height)
                        )
                    except WindowError:
                        continue
                    if win.width < 1 or win.height < 1:
                        continue
                    z = a.read(1, window=win).astype("float64")
                    g = b.read(1, window=win).astype("float64")
                    transform = windows.transform(win, a.transform)
                    ok = _valid(z, a.nodata) & _valid(g, b.nodata)
                    for touched in (False, True):
                        mask = features.geometry_mask(
                            [geom], z.shape, transform, invert=True, all_touched=touched
                        )
                        if (mask & ok).any():
                            break
                    use = mask & ok
                    if not use.any():
                        continue
                    raw = z[use] - g[use]
                    h = np.clip(raw, 0.0, None)
                    out.loc[
                        i,
                        [
                            "height_pctl_m",
                            "height_median_m",
                            "height_max_m",
                            "n_pixels",
                            "n_negative_pixels",
                        ],
                    ] = [
                        np.percentile(h, percentile),
                        np.median(h),
                        h.max(),
                        int(use.sum()),
                        int((raw < 0).sum()),
                    ]
    for column in ("n_pixels", "n_negative_pixels"):
        out[column] = out[column].astype("int64")
    out.attrs["skipped_tiles"] = skipped
    return out


HEIGHT_COLUMNS = (
    "ID",
    "phase",
    "height_pctl_m",
    "height_median_m",
    "height_max_m",
    "n_pixels",
    "n_negative_pixels",
)


class DuplicateIds(ValueError):
    """The heights table holds a building id more than once."""


def write_heights(heights: pd.DataFrame, name: str, config=None) -> str:
    """Archive per-building heights as one Parquet next to the footprints; never overwrites.

    The table is keyed by the footprint ``ID`` and carries the statistics of
    :func:`building_heights` plus the LiDAR ``phase`` each row was read from. After the write
    the file is read back and compared with ``heights``.

    Args:
        heights: ``ID``, ``phase`` and the statistic columns, one row per building.
        name: Parquet file name inside :data:`FOOTPRINT_PREFIX`.
        config: Configuration override.

    Returns:
        The path or URI written.

    Raises:
        DuplicateIds: for a repeated ``ID``.
        ValueError: for a missing column.
        planetary_datasets.common.vector_archive.AlreadyArchived: when the file exists.
        AssertionError: when the readback disagrees.
    """
    import pyarrow as pa

    from planetary_datasets.common.vector_archive import write_archive

    missing = [c for c in HEIGHT_COLUMNS if c not in heights.columns]
    if missing:
        raise ValueError(f"heights lack columns {missing}")
    table = heights[list(HEIGHT_COLUMNS)].reset_index(drop=True)
    repeated = table["ID"].duplicated()
    if repeated.any():
        raise DuplicateIds(f"duplicate building id {table['ID'][repeated].iloc[0]!r}")
    attrs = {
        "title": "Edinburgh region building heights from LiDAR DSM - DTM",
        "source": f"s3://{BUCKET}/lidar read in place, footprints from OS OpenMap - Local",
        "license": LICENSE,
        "license_url": LICENSE_URL,
        "attribution": f"{LIDAR_ATTRIBUTION}; {OS_ATTRIBUTION}",
        "key": "ID (OS OpenMap - Local building id)",
        "note": (
            "height_pctl_m is the 90th percentile of DSM - DTM clipped at 0 inside the footprint, "
            "a heuristic for the roof height; NaN where no valid pixel was read. phase is the "
            "newest LiDAR phase that covered the building."
        ),
        "rows": str(len(table)),
    }
    path = write_archive(
        pa.Table.from_pandas(table, preserve_index=False),
        FOOTPRINT_PREFIX,
        name,
        attrs,
        {"LICENSE-HEIGHTS.txt": f"{LIDAR_ATTRIBUTION}\n{LICENSE}\n{LICENSE_URL}\n"},
        config,
    )
    readback_heights(table, name, config)
    return path


def readback_heights(heights: pd.DataFrame, name: str, config=None) -> None:
    """Check the stored heights file equals ``heights`` (NaN equal to NaN).

    Raises:
        AssertionError: on a row count, id set or column value that differs.
    """
    from planetary_datasets.common.vector_archive import read_archive

    table, _ = read_archive(FOOTPRINT_PREFIX, name, config)
    stored = table.to_pandas().set_index("ID")
    want = heights.set_index("ID")
    assert len(stored) == len(want), f"{len(stored)} rows stored, expected {len(want)}"
    assert not stored.index.duplicated().any(), "duplicate ID in the stored heights"
    assert stored.index.isin(want.index).all(), "stored IDs differ from the written IDs"
    stored = stored.loc[want.index]
    for column in want.columns:
        same = np.isclose(
            stored[column].to_numpy("float64"),
            want[column].to_numpy("float64"),
            rtol=0,
            atol=0,
            equal_nan=True,
        )
        assert same.all(), f"column {column} differs"
