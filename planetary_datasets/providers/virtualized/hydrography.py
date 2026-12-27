"""Readers for river and lake hydrography on Source Cooperative, read in place.

Four datasets. SWORD, LakeATLAS and GLOBathy are read in place with ranged requests (GeoParquet by
bounding-box row-group pruning, Cloud-Optimized GeoTIFF by window); HydroLAKES is downloaded on
demand from its producer into a local cache. Every table returned carries ``license``,
``attribution`` and ``citation`` in its schema metadata.

======================  ===========================================  ===========================
dataset                 Source Cooperative                           licence
======================  ===========================================  ===========================
SWORD river network     ``portolan-mirrors/sword``                   CC BY 4.0
HydroLAKES polygons     HydroSHEDS file, cached locally              CC BY 4.0
LakeATLAS attributes    ``nthh/lakeatlas``                           CC BY 4.0 and ODbL 1.0
GLOBathy                ``portolan-mirrors/globathy``                CC0 1.0 (outlines: CC BY)
======================  ===========================================  ===========================

Licence findings, each checked against the producer's own statement:

* SWORD v17c: CC BY 4.0, from the Zenodo record 10.5281/zenodo.23870877 (its API reports
  ``cc-by-4.0``). Cite the record or Altenau et al. (2021), doi:10.1029/2021EA001896.
* HydroLAKES v1.0: CC BY 4.0 (HydroLAKES technical documentation, section 4.1). The authors add:
  "we ask users to refrain from redistributing the data in whole in its original format on other
  websites without the explicit written permission from the authors". For that reason the
  polygons are read from the producer's own file (data.hydrosheds.org), downloaded once into a
  local cache, and never from a Source Cooperative mirror. Do not republish the whole table.
  Cite Messager et al. (2016), doi:10.1038/ncomms13603.
* LakeATLAS v1.0 (HydroATLAS): a Collective Database under CC BY 4.0 as a whole, but each attribute
  column is CC BY 4.0 or ODbL 1.0 (HydroATLAS technical documentation, section 4.1, and the
  LakeATLAS catalog). Where an attribute's original licence is non-commercial or share-alike, the
  producers state they obtained special permission to release it under CC BY 4.0. The ODbL
  attributes are the SoilGrids columns ``cly_pc_*``, ``slt_pc_*``, ``snd_pc_*``, ``soc_th_*`` and
  the GRIP road density ``rdd_mk_*``. They are left out unless ``accept_odbl=True`` (share-alike,
  opt-in). Cite Lehner et al. (2022), doi:10.1038/s41597-022-01425-z.
* GLOBathy: CC0 1.0 for the depth rasters and the lake parameters (the figshare records); the
  outlines it reuses are HydroLAKES (CC BY 4.0). Depths are modelled (distance to shore scaled to
  an estimated maximum depth), not surveyed. Cite Khazaei et al. (2022),
  doi:10.1038/s41597-022-01132-9.

Usage::

    from planetary_datasets.providers.virtualized import hydrography as hy

    reaches = hy.read_sword("eu", west=8.0, south=47.0, east=9.0, north=48.0)
    lakes = hy.read_hydrolakes(west=9.0, south=47.4, east=9.8, north=47.8)
    atlas = hy.read_lakeatlas(
        west=9.0, south=47.4, east=9.8, north=47.8, columns=["Hylak_id", "pre_mm_lyr"]
    )
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Any, Sequence

from loguru import logger

from planetary_datasets.common.download import PERMANENT_ERRORS, with_retries

if TYPE_CHECKING:  # pragma: no cover
    import pyarrow as pa
    import xarray as xr

BUCKET = "us-west-2.opendata.source.coop"
REGION = "us-west-2"
SWORD_REGIONS = ("af", "as", "eu", "na", "oc", "sa")
MAX_ROWS = 20_000_000
#: HydroATLAS attribute columns under the ODbL 1.0 (share-alike), by their prefix.
ODBL_PREFIXES = ("cly_pc_", "slt_pc_", "snd_pc_", "soc_th_", "rdd_mk_")
GEOMETRY_COLUMNS = ("geometry", "wkb_geometry")
HYDROLAKES_URL = "https://data.hydrosheds.org/file/hydrolakes/HydroLAKES_polys_v10_shp.zip"
HYDROLAKES_ZIP_BYTES = 820_295_132
HYDROLAKES_SHAPEFILE = "HydroLAKES_polys_v10_shp/HydroLAKES_polys_v10.shp"
SWORD_NO_DATA = -9999
HYDROLAKES_PARTS = (".shp", ".shx", ".dbf", ".prj")

TERMS: dict[str, dict[str, str]] = {
    "sword": {
        "license": "CC-BY-4.0",
        "attribution": "SWORD: SWOT River Database v17c, Global Hydrology Lab, UNC Chapel Hill",
        "citation": (
            "Altenau, E. H., et al. (2021). The Surface Water and Ocean Topography (SWOT) Mission "
            "River Database (SWORD). Water Resources Research, doi:10.1029/2021EA001896; "
            "Zenodo doi:10.5281/zenodo.23870877"
        ),
    },
    "hydrolakes": {
        "license": "CC-BY-4.0",
        "attribution": "HydroLAKES v1.0, Lehner and Messager / HydroSHEDS",
        "citation": (
            "Messager, M. L., Lehner, B., Grill, G., Nedeva, I., Schmitt, O. (2016). Estimating "
            "the volume and age of water stored in global lakes using a geo-statistical approach. "
            "Nature Communications 7, 13603, doi:10.1038/ncomms13603"
        ),
        "license_note": (
            "The authors ask users not to redistribute the data in whole in its original format "
            "on other websites without their written permission."
        ),
    },
    "lakeatlas": {
        "license": "CC-BY-4.0 (attribute columns CC BY 4.0 or ODbL 1.0, see license_note)",
        "attribution": "LakeATLAS v1.0 (HydroATLAS), Lehner et al.",
        "citation": (
            "Lehner, B., Messager, M. L., Korver, M. C., Linke, S. (2022). Global hydro-"
            "environmental lake characteristics at high spatial resolution. Scientific Data 9, "
            "351, doi:10.1038/s41597-022-01425-z"
        ),
        "license_note": (
            "Collective Database: each attribute column is CC BY 4.0 or ODbL 1.0 "
            "(cly_pc_, slt_pc_, snd_pc_, soc_th_, rdd_mk_ columns are ODbL and are only read "
            "with accept_odbl=True)."
        ),
    },
    "globathy": {
        "license": "CC0-1.0",
        "attribution": "GLOBathy (Khazaei et al. 2022); lake outlines from HydroLAKES (CC BY 4.0)",
        "citation": (
            "Khazaei, B., Read, L. K., Casali, M., Sampson, K. M., Yates, D. N. (2022). GLOBathy, "
            "the global lakes bathymetry dataset. Scientific Data 9, 36, "
            "doi:10.1038/s41597-022-01132-9"
        ),
    },
}


class LicenceNotAccepted(PermissionError):
    """Raised when ODbL (share-alike) attribute columns are asked for without ``accept_odbl``."""


def _filesystem(root: str) -> "tuple[Any, str]":
    """A pyarrow filesystem and base path (anonymous S3 for s3:// or the mirror, else local)."""
    import pyarrow.fs as pafs

    if root.startswith(("s3://", BUCKET)):
        return pafs.S3FileSystem(anonymous=True, region=REGION), root.removeprefix("s3://")
    return pafs.LocalFileSystem(), root.removeprefix("file://")


def _box(
    west: float | None, south: float | None, east: float | None, north: float | None
) -> "tuple[float, float, float, float] | None":
    """The box, or None when no edge is given; a partial, empty or antimeridian box is an error."""
    edges = (west, south, east, north)
    if all(e is None for e in edges):
        return None
    if any(e is None for e in edges):
        raise ValueError("give all of west, south, east and north, or none of them")
    if west > east:  # type: ignore[operator]
        raise ValueError(
            f"west={west} is east of east={east}: a box across the antimeridian is two reads"
        )
    if not (west < east and south < north):  # type: ignore[operator]
        raise ValueError("need west < east and south < north")
    return edges  # type: ignore[return-value]


def _read(
    path: str,
    *,
    fs: Any,
    columns: Sequence[str],
    box: "tuple[float, float, float, float] | None",
    max_rows: int,
    retries: int,
    terms: dict[str, str],
) -> "pa.Table":
    """One GeoParquet file filtered to a box by its ``bbox`` struct, with the terms attached."""
    import pyarrow.dataset as pads

    flt = None
    if box is not None:
        west, south, east, north = box
        flt = (
            (pads.field(("bbox", "xmin")) <= east)
            & (pads.field(("bbox", "xmax")) >= west)
            & (pads.field(("bbox", "ymin")) <= north)
            & (pads.field(("bbox", "ymax")) >= south)
        )
    errors: list[BaseException] = []

    def permanent(exc: BaseException) -> bool:
        """A missing or forbidden file will not change on a retry; keep the real error."""
        if isinstance(exc, PERMANENT_ERRORS):
            errors.append(exc)
            return True
        return False

    def attempt():
        dataset = pads.dataset(path, filesystem=fs, format="parquet")
        return dataset.to_table(columns=list(columns), filter=flt)

    table = with_retries(attempt, path, retries=retries, backoff=2.0, is_permanent=permanent)
    if errors:
        raise errors[0]
    if table is None:  # pragma: no cover - permanent errors are re-raised above
        raise FileNotFoundError(path)
    if table.num_rows > max_rows:
        raise ValueError(f"{table.num_rows} rows exceed max_rows={max_rows}; use a smaller box")
    logger.debug(f"read {table.num_rows} rows of {path}")
    metadata = {k.encode(): v.encode() for k, v in terms.items()}
    return table.replace_schema_metadata({**(table.schema.metadata or {}), **metadata})


def _columns(path: str, fs: Any, columns: Sequence[str] | None, geometry: bool) -> list[str]:
    """The requested columns, or every column but the geometry unless ``geometry``."""
    import pyarrow.parquet as pq

    names = pq.ParquetFile(path, filesystem=fs).schema_arrow.names
    if columns is None:
        wanted = [n for n in names if geometry or n not in GEOMETRY_COLUMNS]
    else:
        missing = [c for c in columns if c not in names]
        if missing:
            raise ValueError(f"no such columns {missing} in {path}")
        wanted = list(columns)
    if geometry:
        wanted += [n for n in names if n in GEOMETRY_COLUMNS and n not in wanted]
    return wanted


def _sentinels_to_null(table: "pa.Table", value: float) -> "pa.Table":
    """Replace a no-data sentinel in the signed numeric columns by null, keeping the metadata.

    Unsigned columns cannot hold the sentinel and are left alone; the columns that get a null
    are marked nullable in the returned schema.
    """
    import pyarrow as pa
    import pyarrow.compute as pc

    columns, fields = [], []
    for field, column in zip(table.schema, table.columns):
        signed_or_float = pa.types.is_floating(field.type) or (
            pa.types.is_integer(field.type) and not pa.types.is_unsigned_integer(field.type)
        )
        if signed_or_float and _holds(field.type, value):
            column = pc.if_else(pc.equal(column, pa.scalar(value, field.type)), None, column)
            field = field.with_nullable(True)
        columns.append(column)
        fields.append(field)
    return pa.Table.from_arrays(columns, schema=pa.schema(fields, metadata=table.schema.metadata))


def _holds(arrow_type, value: float) -> bool:
    """Whether a numeric Arrow type can represent a value (int8 cannot hold -9999)."""
    import numpy as np

    kind = np.dtype(arrow_type.to_pandas_dtype())
    if kind.kind == "f":
        return True
    info = np.iinfo(kind)
    return info.min <= value <= info.max


def read_sword(
    region: str,
    *,
    kind: str = "reaches",
    west: float | None = None,
    south: float | None = None,
    east: float | None = None,
    north: float | None = None,
    columns: Sequence[str] | None = None,
    geometry: bool = False,
    root: str = f"{BUCKET}/portolan-mirrors/sword",
    max_rows: int = MAX_ROWS,
    retries: int = 4,
) -> "pa.Table":
    """SWORD river reaches or nodes of one region, optionally within a box.

    Args:
        region: ``af``, ``as``, ``eu``, ``na``, ``oc`` or ``sa``.
        kind: ``"reaches"`` (lines, about 10 km) or ``"nodes"`` (points, about 200 m).
        west: Box west edge, degrees; all four edges together, or none for the whole region.
        south: Box south edge.
        east: Box east edge.
        north: Box north edge.
        columns: Columns to read (default all but the geometry).
        geometry: Also read the WKB geometry.
        root: The mirror's S3 path (anonymous) or a local directory of the same layout.
        max_rows: Largest result; a larger one is refused.
        retries: Attempts for the read.

    Returns:
        The table with SWORD's no-data value -9999 turned into null in every numeric column.
        SWORD's own units: ``reach_length``, ``node_length``, ``width`` and ``wse`` in metres,
        ``slope`` (MERIT DEM) in m/km, ``facc`` and ``facc_total`` in km2, and the SWOT
        ``slope_obs_*`` percentiles in m/m. The GeoParquet already holds null for missing
        values (the NetCDF's -9999 is not in these files); the -9999 guard is defensive.

    Raises:
        ValueError: For an unknown region, kind or column, a partial or antimeridian box, or a
            result above ``max_rows``.
        FileNotFoundError: If the file is missing; other permanent errors (for example a 403
            PermissionError) are raised as themselves.
    """
    if region not in SWORD_REGIONS:
        raise ValueError(f"unknown region {region!r}; use one of {SWORD_REGIONS}")
    if kind not in ("reaches", "nodes"):
        raise ValueError("kind must be 'reaches' or 'nodes'")
    box = _box(west, south, east, north)
    fs, base = _filesystem(root)
    path = f"{base}/{kind}/{region}/{region}.parquet"
    table = _read(
        path,
        fs=fs,
        columns=_columns(path, fs, columns, geometry),
        box=box,
        max_rows=max_rows,
        retries=retries,
        terms=TERMS["sword"],
    )
    return _sentinels_to_null(table, SWORD_NO_DATA)


def hydrolakes_shapefile(cache_dir: str | None = None, *, retries: int = 4) -> str:
    """Path of the HydroLAKES v1.0 polygon shapefile in a local cache, downloading it if needed.

    The file comes from the producer, HydroSHEDS (:data:`HYDROLAKES_URL`), once: the zip (about
    820 MB) is downloaded to ``cache_dir`` and extracted there; later calls reuse it. The
    Source Cooperative mirror of HydroLAKES is deliberately not used.

    Args:
        cache_dir: Where to keep it; default ``$PLANETARY_DATASETS_CACHE/hydrolakes`` or
            ``~/.cache/planetary_datasets/hydrolakes``.
        retries: Attempts for the download.

    Raises:
        RuntimeError: If the download fails or the zip is not the expected size or content.
    """
    import os
    import pathlib
    import shutil
    import tempfile
    import zipfile

    from planetary_datasets.common.download import download_one

    root = pathlib.Path(
        cache_dir
        or os.path.join(
            os.environ.get(
                "PLANETARY_DATASETS_CACHE", os.path.expanduser("~/.cache/planetary_datasets")
            ),
            "hydrolakes",
        )
    )
    shapefile = root / HYDROLAKES_SHAPEFILE
    parts = [shapefile.with_suffix(ext) for ext in HYDROLAKES_PARTS]
    if all(part.exists() for part in parts):
        return str(shapefile)
    root.mkdir(parents=True, exist_ok=True)
    archive = root / "HydroLAKES_polys_v10_shp.zip"
    if not archive.exists() or archive.stat().st_size != HYDROLAKES_ZIP_BYTES:
        logger.info(f"downloading HydroLAKES from {HYDROLAKES_URL} to {archive}")
        got = download_one(HYDROLAKES_URL, archive, retries=retries, backoff=5.0, overwrite=True)
        size = archive.stat().st_size if archive.exists() else None
        if got is None or size != HYDROLAKES_ZIP_BYTES:
            archive.unlink(missing_ok=True)
            raise RuntimeError(
                f"could not download {HYDROLAKES_URL}: expected {HYDROLAKES_ZIP_BYTES} bytes and "
                f"got {size}. If HydroSHEDS has re-uploaded the file, HYDROLAKES_ZIP_BYTES is out "
                "of date."
            )
    staging = pathlib.Path(tempfile.mkdtemp(prefix=".extract-", dir=root))
    try:
        with zipfile.ZipFile(archive) as bundle:
            members = [m for m in bundle.namelist() if m.startswith("HydroLAKES_polys_v10_shp/")]
            if HYDROLAKES_SHAPEFILE not in members:
                raise RuntimeError(f"{archive} does not hold {HYDROLAKES_SHAPEFILE}")
            for member in members:  # ZipFile.extract refuses paths that leave the directory
                bundle.extract(member, staging)
        extracted = staging / "HydroLAKES_polys_v10_shp"
        if not all(extracted.joinpath(part.name).exists() for part in parts):
            raise RuntimeError(f"{archive} lacks one of {HYDROLAKES_PARTS}")
        target = root / "HydroLAKES_polys_v10_shp"
        if target.exists():  # an interrupted older extraction; keep it aside, never delete it
            aside = pathlib.Path(
                tempfile.mkdtemp(prefix="HydroLAKES_polys_v10_shp.incomplete-", dir=root)
            )
            aside.rmdir()  # only the unique name is wanted; rename needs it not to exist
            target.rename(aside)
        try:
            extracted.rename(target)
        except OSError as exc:  # another process put a complete copy there first
            if not all((target / part.name).exists() for part in parts):
                raise RuntimeError(f"could not put the extracted shapefile at {target}") from exc
    except zipfile.BadZipFile as exc:
        archive.unlink(missing_ok=True)
        raise RuntimeError(f"{archive} is not a valid zip; removed it, try again") from exc
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    archive.unlink(missing_ok=True)  # the 820 MB zip is not needed once extracted
    return str(shapefile)


def read_hydrolakes(
    *,
    west: float | None = None,
    south: float | None = None,
    east: float | None = None,
    north: float | None = None,
    columns: Sequence[str] | None = None,
    geometry: bool = False,
    cache_dir: str | None = None,
    max_rows: int = MAX_ROWS,
    path: str | None = None,
) -> "pa.Table":
    """HydroLAKES v1.0 lake polygons whose bounding box meets a box, from the producer's file.

    The data are read from HydroSHEDS' own shapefile, downloaded once into a local cache (see
    :func:`hydrolakes_shapefile`); nothing is read from a Source Cooperative mirror and nothing
    is republished. Columns include ``Hylak_id``, ``Lake_area`` (km2), ``Vol_total`` (million m3),
    ``Depth_avg`` (m), ``Elevation`` (m), ``Pour_long`` and ``Pour_lat``.

    Args:
        west: Box west edge, degrees; all four edges together, or none for every lake.
        south: Box south edge.
        east: Box east edge.
        north: Box north edge.
        columns: Columns to read (default all attribute columns).
        geometry: Also return the polygon as WKB in ``wkb_geometry``.
        cache_dir: The cache directory, see :func:`hydrolakes_shapefile`.
        max_rows: Largest result; a larger one is refused.
        path: A shapefile to read instead of the cached download (tests).

    Raises:
        ValueError: For an unknown column, a partial, empty or antimeridian box, or a result
            above ``max_rows``.
    """
    import pyarrow as pa
    import pyogrio

    box = _box(west, south, east, north)
    source = path if path is not None else hydrolakes_shapefile(cache_dir)
    if columns is not None:
        known = set(pyogrio.read_info(source)["fields"])
        missing = [c for c in columns if c not in known]
        if missing:
            raise ValueError(f"no such columns {missing} in HydroLAKES")
    _, table = pyogrio.raw.read_arrow(
        source,
        columns=list(columns) if columns is not None else None,
        # OGR applies the box to the geometry, which must therefore be read; drop it afterwards.
        read_geometry=geometry or box is not None,
        bbox=box,
    )
    if not geometry and "wkb_geometry" in table.column_names:
        table = table.drop_columns(["wkb_geometry"])
    if table.num_rows > max_rows:
        raise ValueError(f"{table.num_rows} rows exceed max_rows={max_rows}; use a smaller box")
    metadata = {k.encode(): v.encode() for k, v in TERMS["hydrolakes"].items()}
    metadata[b"source"] = HYDROLAKES_URL.encode()
    logger.debug(f"read {table.num_rows} HydroLAKES polygons")
    return pa.Table.from_arrays(table.columns, schema=table.schema.with_metadata(metadata))


def odbl_columns(names: Sequence[str]) -> list[str]:
    """The names that are ODbL-licensed HydroATLAS attribute columns."""
    return [n for n in names if n.startswith(ODBL_PREFIXES)]


def read_lakeatlas(
    *,
    layer: str = "polygons",
    west: float | None = None,
    south: float | None = None,
    east: float | None = None,
    north: float | None = None,
    columns: Sequence[str] | None = None,
    geometry: bool = False,
    accept_odbl: bool = False,
    root: str = f"{BUCKET}/nthh/lakeatlas",
    max_rows: int = MAX_ROWS,
    retries: int = 4,
) -> "pa.Table":
    """LakeATLAS lake attributes (hydro-environmental, 300 columns) within a box.

    Args:
        layer: ``"polygons"`` or ``"pour-points"``.
        west: Box west edge, degrees; all four edges together, or none for every lake.
        south: Box south edge.
        east: Box east edge.
        north: Box north edge.
        columns: Columns to read. With None, every column except the geometry and the ODbL
            columns unless ``accept_odbl`` is True.
        geometry: Also read the WKB geometry.
        accept_odbl: Also allow the ODbL 1.0 (share-alike) columns, see :data:`ODBL_PREFIXES`.
        root: The mirror's S3 path (anonymous) or a local directory of the same layout.
        max_rows: Largest result; a larger one is refused.
        retries: Attempts for the read.

    Raises:
        LicenceNotAccepted: If ``columns`` names an ODbL column and ``accept_odbl`` is not True.
        ValueError: For an unknown layer or column, a partial or antimeridian box, or too many
            rows.
        FileNotFoundError: If the file is missing; other permanent errors are raised as
            themselves.
    """
    if layer not in ("polygons", "pour-points"):
        raise ValueError("layer must be 'polygons' or 'pour-points'")
    if columns is not None:
        blocked = odbl_columns(columns)
        if blocked and accept_odbl is not True:
            raise LicenceNotAccepted(
                f"{blocked} are ODbL 1.0 (share-alike) HydroATLAS attributes; pass accept_odbl=True"
            )
    box = _box(west, south, east, north)
    fs, base = _filesystem(root)
    path = f"{base}/lakeatlas-{layer}-v1.0.parquet"
    wanted = _columns(path, fs, columns, geometry)
    if columns is None and accept_odbl is not True:
        blocked = set(odbl_columns(wanted))
        wanted = [name for name in wanted if name not in blocked]
    return _read(
        path,
        fs=fs,
        columns=wanted,
        box=box,
        max_rows=max_rows,
        retries=retries,
        terms=TERMS["lakeatlas"],
    )


def read_globathy_parameters(
    *,
    west: float | None = None,
    south: float | None = None,
    east: float | None = None,
    north: float | None = None,
    columns: Sequence[str] | None = None,
    geometry: bool = False,
    root: str = f"{BUCKET}/portolan-mirrors/globathy/lake-parameters",
    max_rows: int = MAX_ROWS,
    retries: int = 4,
) -> "pa.Table":
    """GLOBathy per-lake parameters (maximum and mean depth, area, volume, stage fits).

    Keyed by the HydroLAKES ``Hylak_id``; ``Dmax_use_m`` is the suggested maximum depth in
    metres and ``Dmean_m`` the mean depth. The depths are modelled, not surveyed. See
    :func:`read_sword` for the arguments.
    """
    box = _box(west, south, east, north)
    fs, base = _filesystem(root)
    path = f"{base}/globathy-lake-parameters.parquet"
    return _read(
        path,
        fs=fs,
        columns=_columns(path, fs, columns, geometry),
        box=box,
        max_rows=max_rows,
        retries=retries,
        terms=TERMS["globathy"],
    )


def globathy_tile(lon: float, lat: float) -> str:
    """Name of the 5 degree GLOBathy tile that contains a point, e.g. ``n45e005``.

    The name is the south-west corner: ``n45e005`` covers 45 to 50 N and 5 to 10 E.

    Raises:
        ValueError: For a point outside ``[-180, 180) x [-90, 90)``.
    """
    if not (-180.0 <= lon < 180.0 and -90.0 <= lat < 90.0):
        raise ValueError("need -180 <= lon < 180 and -90 <= lat < 90")
    south = math.floor(lat / 5) * 5
    west = math.floor(lon / 5) * 5
    return f"{'n' if south >= 0 else 's'}{abs(south):02d}{'e' if west >= 0 else 'w'}{abs(west):03d}"


def read_globathy_depth(
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    index: str = f"{BUCKET}/portolan-mirrors/globathy/bathymetry/items.parquet",
    max_cells: int = 64 * 2**20,
    retries: int = 4,
) -> "xr.Dataset":
    """Modelled lake depth (m, positive down) and lake id in a box inside one 5 degree tile.

    Args:
        west: West edge, degrees east.
        south: South edge.
        east: East edge.
        north: North edge; the box must lie within one tile (see :func:`globathy_tile`).
        index: The tile index (stac-geoparquet), S3 path (anonymous) or local file.
        max_cells: The largest window to read, in 1 arc-second cells.
        retries: Attempts for the read.

    Returns:
        ``depth`` (float32 m, NaN outside lakes) and ``lake_id`` (HydroLAKES ``Hylak_id``,
        0 outside lakes) on ``lat`` (descending) and ``lon`` cell centres, with the CC0 licence
        and citation in ``attrs``.

    Raises:
        ValueError: For a box that is empty, crosses a tile boundary or the antimeridian, or is
            above ``max_cells``.
        FileNotFoundError: If the tile does not exist (no lakes there); other permanent errors
            are raised as themselves.
    """
    import numpy as np
    import pyarrow.parquet as pq
    import rasterio
    import xarray as xr
    from rasterio.windows import from_bounds

    if west > east:
        raise ValueError(
            f"west={west} is east of east={east}: a box across the antimeridian is two reads"
        )
    if not (west < east and south < north):
        raise ValueError("need west < east and south < north")
    tile = globathy_tile(west, south)
    last = globathy_tile(math.nextafter(east, -math.inf), math.nextafter(north, -math.inf))
    if last != tile:
        raise ValueError(f"the box crosses a tile boundary; it must lie within tile {tile}")
    errors: list[BaseException] = []

    def permanent(exc: BaseException) -> bool:
        """A bad window, a missing file or a denial will not change on a retry."""
        if isinstance(exc, (ValueError, *PERMANENT_ERRORS)):
            errors.append(exc)
            return True
        return False

    fs, path = _filesystem(index)
    table = with_retries(
        lambda: pq.read_table(path, columns=["id", "assets"], filesystem=fs),
        path,
        retries=retries,
        backoff=2.0,
        is_permanent=permanent,
    )
    if errors:
        raise errors[0]
    assets = {row["id"]: row["assets"] for row in table.to_pylist()}
    if tile not in assets:
        raise FileNotFoundError(f"GLOBathy has no tile {tile}")
    depth_href = assets[tile]["depth"]["href"]
    id_href = (
        assets[tile]["lake_id"]["href"]
        if "lake_id" in assets[tile]
        else depth_href.replace("-depth.tif", "-lake-id.tif")
    )

    def attempt():
        with rasterio.open(depth_href) as depth_src, rasterio.open(id_href) as id_src:
            window = from_bounds(west, south, east, north, depth_src.transform)
            window = window.round_offsets().round_lengths()
            cells = window.width * window.height
            if cells > max_cells:
                raise ValueError(f"window of {cells} cells exceeds max_cells={max_cells}")
            depth = depth_src.read(1, window=window, masked=True)
            ids = id_src.read(1, window=window, masked=True)
            return (
                np.ma.filled(depth.astype("f4"), np.nan),
                np.ma.filled(ids, 0),
                depth_src.window_transform(window),
            )

    result = with_retries(attempt, depth_href, retries=retries, backoff=2.0, is_permanent=permanent)
    if errors:
        raise errors[0]
    if result is None:  # pragma: no cover - permanent errors are re-raised above
        raise FileNotFoundError(depth_href)
    depth, ids, transform = result
    lats = transform.f + transform.e * (np.arange(depth.shape[0]) + 0.5)
    lons = transform.c + transform.a * (np.arange(depth.shape[1]) + 0.5)
    return xr.Dataset(
        {"depth": (("lat", "lon"), depth), "lake_id": (("lat", "lon"), ids)},
        coords={"lat": lats, "lon": lons},
        attrs={
            **TERMS["globathy"],
            "tile": tile,
            "units": "m",
            "comment": "Modelled depth, not surveyed.",
        },
    )
