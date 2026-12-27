"""Reader for gridfinder, the predicted global power grid, read in place.

The Source Coop mirror ``portolan-mirrors/gridfinder`` holds gridfinder version 1.1.1 (Arderne,
Zorn, Nicolas and Koks; model year 2019) as three files, all read with ranged requests and none
copied:

* ``grid``: 3,678,243 power lines as GeoParquet with a ``bbox`` struct. ``source`` is
  ``gridfinder`` for a line the model predicted (1,858,899 lines, 5,136,070 km) or
  ``openstreetmap`` for an existing line taken from OpenStreetMap (1,819,344 lines, 3,893,861 km).
  There is no voltage column: the paper's networks are high voltage (>70 kV) and medium voltage
  (10-70 kV) but the file does not say which a line is.
* ``low-voltage``: predicted kilometres of low-voltage (<1 kV) line per 250 m cell, a Float32 COG
  in World Mollweide (ESRI:54009); 0 is no data.
* ``targets``: 1 where a 1/240 degree cell is predicted to be connected to the distribution grid
  (night-time lights over a threshold), a Byte COG in WGS 84; 0 is no data.

Licence: the Zenodo record (10.5281/zenodo.3628142) and the paper state CC BY 4.0 for the data.
The ``openstreetmap`` lines are OpenStreetMap's own data (ODbL 1.0, share-alike), so they are held
back: asking for them needs ``accept_odbl=True``, and a default read returns only the lines the
model predicted. The predicted lines, the low-voltage raster and the targets are model outputs
that the authors release under CC BY 4.0; the model routes lines along OpenStreetMap roads and
known distribution lines, so treat them as built using OpenStreetMap. The paper does not discuss
the ODbL. This module is not imported by the package.

A model, not a survey: the paper says the data "does not attempt to replicate actual network
configurations or precise structures", with 75 % accuracy over 14 validation countries.

Usage::

    from planetary_datasets.providers.virtualized import gridfinder

    km = gridfinder.line_km(west=36.0, south=-2.0, east=38.0, north=0.0, cell_deg=0.25)
    lv = gridfinder.low_voltage_km(west=36.0, south=-2.0, east=38.0, north=0.0, cell_deg=0.25)
"""

from __future__ import annotations

import math
import re
from typing import TYPE_CHECKING, Sequence

import numpy as np
from loguru import logger

from planetary_datasets.common.download import PERMANENT_ERRORS, with_retries
from planetary_datasets.providers.virtualized.footprint_grid import cell_area_m2

if TYPE_CHECKING:  # pragma: no cover
    import pyarrow as pa
    import xarray as xr

BASE = "https://data.source.coop/portolan-mirrors/gridfinder"
GRID_PATH = (
    "us-west-2.opendata.source.coop/portolan-mirrors/gridfinder/grid/gridfinder-grid.parquet"
)
LV_URL = f"{BASE}/low-voltage/lv.tif"
TARGETS_URL = f"{BASE}/targets/targets.tif"
REGION = "us-west-2"
LV_SHAPE = (59448, 138679)
LV_CELL_M = 250.0
TARGETS_SHAPE = (31434, 85655)
TARGETS_STEP = 1.0 / 240.0
SOURCES = ("gridfinder", "openstreetmap")
EARTH_RADIUS_KM = 6371.0088
MAX_ROWS = 5_000_000
MIN_LV_CELL_DEG = 0.0025
MAX_CELLS = 64 * 2**20

LICENSE = "CC-BY-4.0"
ODBL_LICENSE = "ODbL-1.0"
ATTRIBUTION = (
    "gridfinder (Arderne, Zorn, Nicolas and Koks), version 1.1.1, model year 2019, CC BY 4.0"
)
ODBL_ATTRIBUTION = "Contains lines (c) OpenStreetMap contributors, available under the ODbL 1.0"
CITATION = (
    "Arderne, C., Zorn, C., Nicolas, C. & Koks, E. E. (2020). Predictive mapping of the global "
    "power system using open data. Scientific Data 7, 19. "
    "https://doi.org/10.1038/s41597-019-0347-4; data: https://doi.org/10.5281/zenodo.3628142"
)
COMMENT = (
    "gridfinder 1.1.1, model year 2019; no voltage. A model, not a survey: it does not replicate "
    "actual network configurations and is not for power-flow modelling."
)


class LicenceNotAccepted(PermissionError):
    """Raised when OpenStreetMap lines are asked for without ``accept_odbl=True``."""


def _check_box(west: float, south: float, east: float, north: float) -> None:
    """Refuse a non-finite, empty, inverted or antimeridian-crossing box."""
    if not all(math.isfinite(e) for e in (west, south, east, north)):
        raise ValueError("box edges must be finite numbers")
    if west > east:
        raise ValueError(
            f"west={west} is east of east={east}: a box across the antimeridian is two reads"
        )
    if not (west < east and south < north and -90.0 <= south and north <= 90.0):
        raise ValueError("need west < east and -90 <= south < north <= 90")


def _check_sources(sources: Sequence[str], accept_odbl: bool) -> tuple[str, ...]:
    """Validate ``sources`` and require the ODbL opt-in for the OpenStreetMap lines."""
    if isinstance(sources, str) or not sources or any(s not in SOURCES for s in sources):
        raise ValueError(f"sources must be a non-empty subset of {SOURCES}, got {sources!r}")
    if "openstreetmap" in sources and accept_odbl is not True:
        raise LicenceNotAccepted(
            "the openstreetmap lines are OpenStreetMap data (ODbL 1.0, share-alike); "
            "pass accept_odbl=True to read them"
        )
    return tuple(sources)


def _terms(sources: Sequence[str]) -> dict[str, str]:
    """Licence, attribution and citation for a read of these sources."""
    terms = {"license": LICENSE, "attribution": ATTRIBUTION, "citation": CITATION}
    if "openstreetmap" in sources:
        terms["license"] = f"{LICENSE}; openstreetmap lines {ODBL_LICENSE}"
        terms["attribution"] = f"{ATTRIBUTION}. {ODBL_ATTRIBUTION}"
    return terms


def read_lines(
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    sources: Sequence[str] = ("gridfinder",),
    accept_odbl: bool = False,
    geometry: bool = False,
    path: str = GRID_PATH,
    max_rows: int = MAX_ROWS,
    retries: int = 4,
) -> "pa.Table":
    """Power lines whose bounding box meets a box, as a pyarrow table.

    Args:
        west: West edge, degrees east.
        south: South edge, degrees north.
        east: East edge.
        north: North edge.
        sources: ``"gridfinder"`` (predicted lines, the default) and/or ``"openstreetmap"``.
        accept_odbl: Must be True to include ``"openstreetmap"`` lines (ODbL, share-alike).
        geometry: Also read the line (WKB ``geometry``) and its ``bbox``.
        path: The GeoParquet file (anonymous S3 path or local file), to read another one (tests).
        max_rows: The most lines to return; a larger result is refused.
        retries: Attempts for the read.

    Returns:
        A table of ``fid``, ``source`` and ``length_km`` (geodesic length of the whole line on
        the WGS 84 ellipsoid, not clipped to the box), with the terms in the schema metadata.

    Raises:
        LicenceNotAccepted: For ``openstreetmap`` without ``accept_odbl=True``.
        ValueError: For a bad box or ``sources``, or more than ``max_rows`` lines.
        FileNotFoundError: If the file is missing; other permanent errors are raised as
            themselves.
    """
    import pyarrow.dataset as pads
    import pyarrow.fs as pafs

    sources = _check_sources(sources, accept_odbl)
    _check_box(west, south, east, north)
    flt = (
        (pads.field(("bbox", "xmin")) <= east)
        & (pads.field(("bbox", "xmax")) >= west)
        & (pads.field(("bbox", "ymin")) <= north)
        & (pads.field(("bbox", "ymax")) >= south)
        & pads.field("source").isin(list(sources))
    )
    columns = ["fid", "source", "length_km"] + (["geometry", "bbox"] if geometry else [])
    local = path.startswith(("/", ".", "file:"))
    fs = pafs.LocalFileSystem() if local else pafs.S3FileSystem(anonymous=True, region=REGION)
    errors: list[BaseException] = []

    def read() -> "pa.Table":
        try:
            dataset = pads.dataset(path.removeprefix("file://"), filesystem=fs, format="parquet")
            return dataset.to_table(columns=columns, filter=flt)
        except OSError as exc:
            mapped = _classify(exc, path)
            if mapped is exc:
                raise
            raise mapped from exc

    def permanent(exc: BaseException) -> bool:
        """A missing or forbidden file will not change on a retry; keep the real error."""
        if isinstance(exc, PERMANENT_ERRORS):
            errors.append(exc)
            return True
        return False

    table = with_retries(read, path, retries=retries, backoff=2.0, is_permanent=permanent)
    if errors:
        raise errors[0]
    if table is None:
        raise ValueError(f"retries={retries} must be at least 1")
    if table.num_rows > max_rows:
        raise ValueError(f"{table.num_rows} lines exceed max_rows={max_rows}; use a smaller box")
    logger.debug(f"read {table.num_rows} lines")
    meta = {k.encode(): v.encode() for k, v in _terms(sources).items()}
    return table.replace_schema_metadata({**(table.schema.metadata or {}), **meta})


_STATUS = r"\bHTTP (?:status |code |response code:? ?)?"
_MISSING = re.compile(rf"does not exist|NoSuchKey|No such file|{_STATUS}404\b")
_DENIED = re.compile(rf"ACCESS_DENIED|AccessDenied|Forbidden|{_STATUS}403\b")


def _classify(exc: OSError, path: str) -> OSError:
    """Map pyarrow's plain OSError for a missing or refused object to a permanent error.

    Matches error names and whole HTTP status words, not bare digits, so a request id that
    contains 403 or 404 does not make a transient error permanent. Anonymous S3 can answer 403
    for a key that does not exist, and the message says both.
    """
    if isinstance(exc, PERMANENT_ERRORS):
        return exc
    text = str(exc)
    if _MISSING.search(text):
        return FileNotFoundError(path)
    if _DENIED.search(text):
        return PermissionError(f"access refused for {path} (or the file does not exist): {text}")
    return exc


def _grid_shape(
    west: float, south: float, east: float, north: float, cell_deg: float
) -> tuple[int, int]:
    """Rows and columns of a box that is a whole number of cells."""
    if not (math.isfinite(cell_deg) and cell_deg > 0):
        raise ValueError("cell_deg must be positive and finite")
    wide, high = (east - west) / cell_deg, (north - south) / cell_deg
    if abs(wide - round(wide)) > 1e-6 or abs(high - round(high)) > 1e-6:
        raise ValueError("the box must be a whole number of cells wide and high")
    n_rows, n_cols = round(high), round(wide)
    if n_rows * n_cols > MAX_CELLS:
        raise ValueError(f"{n_rows * n_cols} cells exceed {MAX_CELLS}; use bigger cells")
    return n_rows, n_cols


def _cells(
    lon: np.ndarray, lat: np.ndarray, west: float, north: float, cell_deg: float
) -> tuple[np.ndarray, np.ndarray]:
    """Column and row of the half-open cell holding each point (as footprint_grid does)."""
    col = np.floor(np.round((lon - west) / cell_deg, 9)).astype("i8")
    row = np.floor(np.round((north - lat) / cell_deg, 9)).astype("i8")
    return col, row


def _dataset(
    values: dict[str, tuple[np.ndarray, str]],
    west: float,
    north: float,
    cell_deg: float,
    shape: tuple[int, int],
    sources: Sequence[str],
    **attrs: object,
) -> "xr.Dataset":
    """A lon/lat Dataset of 2-D arrays with units, the terms and the model caveat."""
    import xarray as xr

    n_rows, n_cols = shape
    coords = {
        "lat": north - cell_deg * (np.arange(n_rows) + 0.5),
        "lon": west + cell_deg * (np.arange(n_cols) + 0.5),
    }
    out = xr.Dataset({k: (("lat", "lon"), v) for k, (v, _) in values.items()}, coords=coords)
    for name, (_, unit) in values.items():
        out[name].attrs["units"] = unit
    out.attrs.update(_terms(sources), comment=COMMENT, **attrs)
    return out


def _ground_km2(lat: np.ndarray, cell_deg: float) -> np.ndarray:
    """Area in km2 of the cells in each row, shaped (rows, 1)."""
    south = np.maximum(lat - cell_deg / 2, -90.0)
    north = np.minimum(lat + cell_deg / 2, 90.0)
    return (cell_area_m2(south, north, cell_deg) / 1e6)[:, None]


def line_km(
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    cell_deg: float,
    sources: Sequence[str] = ("gridfinder",),
    accept_odbl: bool = False,
    path: str = GRID_PATH,
    max_rows: int = MAX_ROWS,
    retries: int = 4,
) -> "xr.Dataset":
    """Kilometres of power line per ``cell_deg`` cell of a box, split between cells by segment.

    Each line is cut into pieces no longer than half a cell and each piece goes to the cell
    holding its midpoint; the pieces are scaled so a line inside the box adds up to its published
    ``length_km``. A line that leaves the box only counts the part inside, a segment across the
    antimeridian takes the short way round, and the parts of a multilinestring are not joined.
    Cells are half-open like
    :func:`~planetary_datasets.providers.virtualized.footprint_grid.aggregate`: a line on a
    parallel belongs to the cell south of it. With both sources the predicted lines may follow
    OpenStreetMap lines, so their km can double count the same wire.

    Returns:
        A Dataset on ``lat`` (descending) and ``lon`` cell centres with ``line_km`` and
        ``line_km_per_km2`` and the terms in ``attrs``. See :func:`read_lines` for the arguments.

    Raises:
        LicenceNotAccepted, ValueError, FileNotFoundError: As :func:`read_lines`; also for a box
            that is not a whole number of cells.
    """
    import shapely

    sources = _check_sources(sources, accept_odbl)
    _check_box(west, south, east, north)
    shape = _grid_shape(west, south, east, north, cell_deg)
    table = read_lines(
        west=west,
        south=south,
        east=east,
        north=north,
        sources=sources,
        accept_odbl=accept_odbl,
        geometry=True,
        path=path,
        max_rows=max_rows,
        retries=retries,
    )
    n_rows, n_cols = shape
    total = np.zeros(n_rows * n_cols)
    if table.num_rows:
        geoms = shapely.from_wkb(table.column("geometry").to_numpy(zero_copy_only=False))
        length = table.column("length_km").to_numpy(zero_copy_only=False).astype("f8")
        parts, parent = shapely.get_parts(geoms, return_index=True)
        if not np.all(shapely.get_type_id(parts) == 1):
            raise ValueError("the lines file holds a geometry that is not a (multi)linestring")
        xy, owner = shapely.get_coordinates(parts, return_index=True)
        same = owner[1:] == owner[:-1]  # no connector between the parts of a multilinestring
        a, b, line = xy[:-1][same], xy[1:][same], parent[owner[:-1][same]]
        d_lon = (b[:, 0] - a[:, 0] + 180.0) % 360.0 - 180.0  # a segment never spans over 180
        phi_a, phi_b = np.radians(a[:, 1]), np.radians(b[:, 1])
        hav = (
            np.sin((phi_b - phi_a) / 2) ** 2
            + np.cos(phi_a) * np.cos(phi_b) * np.sin(np.radians(d_lon) / 2) ** 2
        )
        seg_km = 2 * EARTH_RADIUS_KM * np.arcsin(np.sqrt(np.clip(hav, 0, 1)))
        per_line = np.bincount(line, weights=seg_km, minlength=len(length))
        scale = np.divide(length, per_line, out=np.zeros(len(length)), where=per_line > 0)
        span = np.maximum(np.maximum(np.abs(d_lon), np.abs(b[:, 1] - a[:, 1])), 1e-12)
        pieces = np.maximum(np.ceil(span / (cell_deg / 2)).astype("i8"), 1)
        seg = np.repeat(np.arange(len(a)), pieces)
        first = np.repeat(np.cumsum(pieces) - pieces, pieces)
        frac = (np.arange(len(seg)) - first + 0.5) / pieces[seg]
        mid = np.column_stack(
            [
                (a[seg, 0] + d_lon[seg] * frac + 180.0) % 360.0 - 180.0,
                a[seg, 1] + (b[seg, 1] - a[seg, 1]) * frac,
            ]
        )
        km = seg_km[seg] / pieces[seg] * scale[line[seg]]
        col, row = _cells(mid[:, 0], mid[:, 1], west, north, cell_deg)
        keep = (col >= 0) & (col < n_cols) & (row >= 0) & (row < n_rows)
        total = np.bincount(row[keep] * n_cols + col[keep], weights=km[keep], minlength=total.size)
    grid = total.reshape(shape)
    lat = north - cell_deg * (np.arange(n_rows) + 0.5)
    return _dataset(
        {
            "line_km": (grid, "km"),
            "line_km_per_km2": (grid / _ground_km2(lat, cell_deg), "km/km2"),
        },
        west,
        north,
        cell_deg,
        shape,
        sources,
        sources_read=",".join(sources),
        lines=int(table.num_rows),
    )


def _read_window(
    url: str,
    bounds: tuple[float, float, float, float],
    retries: int,
    max_cells: int,
    crs_name: str,
):
    """Read the pixels of a COG inside bounds in the file's CRS; returns (array, transform, crs).

    The file must be in ``crs_name`` ("ESRI:54009" or "EPSG:4326"). A box outside the raster
    gives an empty array.
    """
    import rasterio
    from rasterio.crs import CRS
    from rasterio.windows import from_bounds

    errors: list[BaseException] = []

    def attempt():
        try:
            src = rasterio.open(url)
        except rasterio.errors.RasterioIOError as exc:
            mapped = _classify(exc, url)
            if mapped is exc:
                raise
            raise mapped from exc
        with src:
            if src.crs is None or src.crs != CRS.from_string(crs_name):
                raise ValueError(f"{url}: CRS {src.crs} is not {crs_name}")
            window = from_bounds(*bounds, transform=src.transform).round_offsets().round_lengths()
            try:
                window = window.intersection(rasterio.windows.Window(0, 0, src.width, src.height))
            except rasterio.errors.WindowError:  # the box is outside the raster
                return np.zeros((0, 0), dtype="f4"), src.transform, src.crs
            if window.width * window.height > max_cells:
                raise ValueError(
                    f"window of {int(window.width * window.height)} cells exceeds "
                    f"max_cells={max_cells}"
                )
            data = src.read(1, window=window)
            return data, src.window_transform(window), src.crs

    def permanent(exc: BaseException) -> bool:
        """A missing file, a refusal or a bad window will not change on a retry."""
        if isinstance(exc, (ValueError, *PERMANENT_ERRORS)):
            errors.append(exc)
            return True
        return False

    result = with_retries(attempt, url, retries=retries, backoff=2.0, is_permanent=permanent)
    if errors:
        raise errors[0]
    if result is None:
        raise ValueError(f"retries={retries} must be at least 1")
    return result


def _mollweide_bounds(
    west: float, south: float, east: float, north: float
) -> tuple[float, float, float, float]:
    """Bounds in World Mollweide of a lon/lat box, from points along its edges."""
    from rasterio.warp import transform

    t = np.linspace(0.0, 1.0, 41)
    lons = np.concatenate([west + (east - west) * t, west + (east - west) * t, np.full(41, west),
                           np.full(41, east)])  # fmt: skip
    lats = np.concatenate([np.full(41, south), np.full(41, north), south + (north - south) * t,
                           south + (north - south) * t])  # fmt: skip
    x, y = transform("EPSG:4326", "ESRI:54009", lons.tolist(), lats.tolist())
    pad = LV_CELL_M
    return min(x) - pad, min(y) - pad, max(x) + pad, max(y) + pad


def low_voltage_km(
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    cell_deg: float,
    url: str = LV_URL,
    max_cells: int = MAX_CELLS,
    retries: int = 4,
) -> "xr.Dataset":
    """Predicted low-voltage line length per ``cell_deg`` cell of a box.

    The 250 m World Mollweide pixels are equal-area; the km of each pixel with a value goes to
    the lon/lat cell holding the pixel centre, so ``cell_deg`` should be well above 250 m (about
    0.0025 degrees). Pixels at the box edge count only if their centre is inside.

    Returns:
        A Dataset with ``lv_km`` and ``lv_km_per_km2`` on ``lat`` and ``lon`` cell centres.

    Raises:
        ValueError: For a bad box or cell size or a window above ``max_cells``.
        FileNotFoundError: If the file is missing.
    """
    from rasterio.warp import transform

    _check_box(west, south, east, north)
    if cell_deg < MIN_LV_CELL_DEG:
        raise ValueError(f"cell_deg={cell_deg} is below {MIN_LV_CELL_DEG} (about 250 m pixels)")
    shape = _grid_shape(west, south, east, north, cell_deg)
    data, affine, crs = _read_window(
        url, _mollweide_bounds(west, south, east, north), retries, max_cells, "ESRI:54009"
    )
    n_rows, n_cols = shape
    total = np.zeros(n_rows * n_cols)
    rows, cols = np.nonzero(np.isfinite(data) & (data > 0))
    if rows.size:
        xs = affine.c + affine.a * (cols + 0.5)
        ys = affine.f + affine.e * (rows + 0.5)
        lon, lat = transform(crs, "EPSG:4326", np.asarray(xs).tolist(), np.asarray(ys).tolist())
        col, row = _cells(np.asarray(lon), np.asarray(lat), west, north, cell_deg)
        keep = (col >= 0) & (col < n_cols) & (row >= 0) & (row < n_rows)
        total = np.bincount(
            row[keep] * n_cols + col[keep],
            weights=data[rows[keep], cols[keep]],
            minlength=total.size,
        )
    grid = total.reshape(shape)
    lat_c = north - cell_deg * (np.arange(n_rows) + 0.5)
    return _dataset(
        {
            "lv_km": (grid, "km"),
            "lv_km_per_km2": (grid / _ground_km2(lat_c, cell_deg), "km/km2"),
        },
        west,
        north,
        cell_deg,
        shape,
        ("gridfinder",),
        source=url,
    )


def target_fraction(
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    cell_deg: float,
    url: str = TARGETS_URL,
    max_cells: int = MAX_CELLS,
    retries: int = 4,
) -> "xr.Dataset":
    """Electrification-target pixels per ``cell_deg`` cell of a box, and their share.

    A target is a 1/240 degree pixel predicted to be connected to the distribution grid from
    night-time lights; each pixel goes to the cell holding its centre. The file uses 0 both for
    "not a target" and for "no data", so the share is over the pixels of the raster that fall in
    the cell (cells partly or wholly outside the raster's extent count only what is inside, and
    a cell with no pixel is NaN), not over every pixel the cell could hold.

    Returns:
        A Dataset with ``target_pixels`` (count), ``valid_pixels`` (raster pixels in the cell)
        and ``target_fraction`` (their ratio) on ``lat`` and ``lon``.

    Raises:
        ValueError: For a bad box, a cell size below one pixel (1/240 degree) or a window above
            ``max_cells``.
        FileNotFoundError: If the file is missing.
    """
    _check_box(west, south, east, north)
    if cell_deg < TARGETS_STEP * (1 - 1e-9):
        raise ValueError(f"cell_deg={cell_deg} is below one pixel ({TARGETS_STEP})")
    shape = _grid_shape(west, south, east, north, cell_deg)
    data, affine, crs = _read_window(
        url, (west, south, east, north), retries, max_cells, "EPSG:4326"
    )
    n_rows, n_cols = shape
    rows, cols = np.nonzero(data == 1)
    xs = affine.c + affine.a * (np.arange(data.shape[1]) + 0.5)
    ys = affine.f + affine.e * (np.arange(data.shape[0]) + 0.5)
    col_of, _ = _cells(xs, np.zeros_like(xs), west, north, cell_deg)
    _, row_of = _cells(np.zeros_like(ys), ys, west, north, cell_deg)
    in_col = (col_of >= 0) & (col_of < n_cols)
    in_row = (row_of >= 0) & (row_of < n_rows)
    per_col = np.bincount(col_of[in_col], minlength=n_cols)
    per_row = np.bincount(row_of[in_row], minlength=n_rows)
    valid = np.outer(per_row, per_col).astype("f8")
    hit = in_col[cols] & in_row[rows]
    flat = row_of[rows[hit]] * n_cols + col_of[cols[hit]]
    grid = np.bincount(flat, minlength=n_rows * n_cols).astype("f8").reshape(shape)
    with np.errstate(invalid="ignore", divide="ignore"):
        fraction = np.where(valid > 0, grid / np.maximum(valid, 1), np.nan)
    return _dataset(
        {
            "target_pixels": (grid, "1"),
            "valid_pixels": (valid, "1"),
            "target_fraction": (fraction, "1"),
        },
        west,
        north,
        cell_deg,
        shape,
        ("gridfinder",),
        source=url,
    )
