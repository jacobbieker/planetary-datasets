"""GlobalBuildingAtlas LoD1 building polygons and heights (CC BY-NC and ODbL, research opt-in).

RESEARCH OPT-IN, NOT DEFAULT, NOT FOR COMMERCIAL USE. GlobalBuildingAtlas (GBA, Zhu et al. 2025,
TUM, doi 10.14459/2025mp1782307) is assembled from several sources under different licences, and
its authors state the licence implications themselves:

* ``GBA.Polygon``, ``GBA.LoD1`` and ``GBA.Height``: CC BY-NC 4.0 (non-commercial);
* ``GBA.ODbLPolygon``: polygons derived from OpenStreetMap and Microsoft footprints, ODbL 1.0
  (share-alike).

The Source Cooperative Parquet mirror ``tge-labs/globalbuildingatlas-lod1`` combines the parts,
so its rows carry both sets of terms (its README states no licence; the terms above come from the
authors' repository https://github.com/zhu-xlab/GlobalBuildingAtlas, "License Notice", and the
authors tell users that combining the parts "may create license implications"). Treat the whole
mirror as non-commercial AND share-alike. This module is not imported by any other module, and
every read needs both ``accept_noncommercial_research=True`` and ``accept_odbl=True``.

Source: 5 degree tiles ``<west>_<north>_<east>_<south>.parquet`` (for example
``e000_n10_e005_n05``; 210 GB in all, about 2.75 billion buildings), GeoParquet 1.1.0 with a
``bbox`` struct and WKB polygons, read in place with ranged requests (nothing is copied). Columns:
``source`` (``google``, ``ms``, ``osm``, ... the origin of the polygon), ``id``, ``height`` (m;
-999 where there is none), ``var`` (height variance), ``region`` (ISO code) and ``geometry``.
Tiles exist only where there are buildings. A tile can be a gigabyte or more: pruning is by
row-group bounding boxes, so the first read of a big tile takes some seconds.

Attribution: "GlobalBuildingAtlas, Zhu et al. (2025), Technical University of Munich, doi:
10.14459/2025mp1782307 (CC BY-NC 4.0 and ODbL 1.0 parts); Parquet version hosted by Source
Cooperative." Cite Zhu, X. X., Chen, S., Zhang, F., Shi, Y., Wang, Y. (2025) GlobalBuildingAtlas: An
Open Global and Complete Dataset of Building Polygons, Heights and LoD1 3D Models, Earth System
Science Data 17, 6647, https://doi.org/10.5194/essd-17-6647-2025.

Usage::

    from planetary_datasets.providers.virtualized import globalbuildingatlas as gba

    grid = gba.aggregate_box(
        west=13.3, south=52.5, east=13.4, north=52.6, cell_deg=0.01,
        accept_noncommercial_research=True, accept_odbl=True,
    )
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Any

import numpy as np
from loguru import logger

from planetary_datasets.common.download import PERMANENT_ERRORS, with_retries
from planetary_datasets.providers.virtualized.footprint_grid import aggregate

if TYPE_CHECKING:  # pragma: no cover
    import xarray as xr

ROOT = "us-west-2.opendata.source.coop/tge-labs/globalbuildingatlas-lod1"
REGION = "us-west-2"
TILE_DEG = 5
LICENSE = "CC-BY-NC-4.0 AND ODbL-1.0"
LICENSE_NOTE = (
    "Non-commercial research use only (CC BY-NC 4.0 parts) and share-alike (ODbL 1.0 parts); the "
    "Parquet mirror combines both. Opt-in only. The ODbL part is derived from OpenStreetMap and "
    "Microsoft Global ML Building Footprints."
)
ATTRIBUTION = (
    "GlobalBuildingAtlas, Zhu et al. (2025), Technical University of Munich, "
    "doi:10.14459/2025mp1782307 (CC BY-NC 4.0 and ODbL 1.0 parts); Parquet version hosted by "
    "Source Cooperative. Contains information from (c) OpenStreetMap contributors "
    "(openstreetmap.org/copyright) and Microsoft Global ML Building Footprints, made available "
    "under the Open Database License (ODbL) v1.0."
)
CITATION = (
    "Zhu, X. X., Chen, S., Zhang, F., Shi, Y., Wang, Y. (2025). GlobalBuildingAtlas: An Open "
    "Global and Complete Dataset of Building Polygons, Heights and LoD1 3D Models. Earth System "
    "Science Data 17, 6647, https://doi.org/10.5194/essd-17-6647-2025"
)
MAX_ROWS = 10_000_000
NO_HEIGHT = -999.0
METRES_PER_DEGREE = 6371008.8 * math.pi / 180.0


class LicenceNotAccepted(PermissionError):
    """Raised when the non-commercial or the ODbL terms are not accepted."""


def tile_name(west: int, north: int) -> str:
    """Name of the 5 degree tile whose north-west corner is ``(west, north)``, without suffix.

    Longitude is ``e``/``w`` and latitude ``n``/``s`` with zero as ``e`` and ``n``:
    ``tile_name(0, 10)`` is ``e000_n10_e005_n05`` and ``tile_name(-5, 0)`` is
    ``w005_n00_e000_s05``.
    """

    def lon(value: int) -> str:
        return f"{'e' if value >= 0 else 'w'}{abs(value):03d}"

    def lat(value: int) -> str:
        return f"{'n' if value >= 0 else 's'}{abs(value):02d}"

    return f"{lon(west)}_{lat(north)}_{lon(west + TILE_DEG)}_{lat(north - TILE_DEG)}"


def tiles_for_box(west: float, south: float, east: float, north: float) -> list[str]:
    """Names of the tiles that meet a box, in west-to-east, north-to-south order.

    Raises:
        ValueError: For an empty box or one outside [-180, 180] x [-90, 90].
    """
    if not (-180.0 <= west < east <= 180.0 and -90.0 <= south < north <= 90.0):
        raise ValueError("need -180 <= west < east <= 180 and -90 <= south < north <= 90")
    west0 = math.floor(west / TILE_DEG) * TILE_DEG
    east0 = math.ceil(east / TILE_DEG) * TILE_DEG
    south0 = math.floor(south / TILE_DEG) * TILE_DEG
    north0 = min(math.ceil(north / TILE_DEG) * TILE_DEG, 90)
    return [
        tile_name(lon, lat)
        for lon in range(west0, min(east0, 180), TILE_DEG)
        for lat in range(north0, south0, -TILE_DEG)
    ]


def _filesystem(root: str) -> "tuple[Any, str, bool]":
    """A pyarrow filesystem, the base path and whether it is local."""
    import pyarrow.fs as pafs

    if root.startswith(("/", ".", "file:")):
        return pafs.LocalFileSystem(), root.removeprefix("file://"), True
    return pafs.S3FileSystem(anonymous=True, region=REGION), root.removeprefix("s3://"), False


def read_buildings(
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    accept_noncommercial_research: bool = False,
    accept_odbl: bool = False,
    root: str = ROOT,
    max_rows: int = MAX_ROWS,
    retries: int = 4,
):
    """Buildings whose bounding box meets a box, as a pyarrow table.

    Args:
        west: West edge, degrees east.
        south: South edge, degrees north.
        east: East edge.
        north: North edge.
        accept_noncommercial_research: Must be True: the data are CC BY-NC 4.0, research use only.
        accept_odbl: Must be True: parts of the data are ODbL 1.0 (share-alike).
        root: The mirror (anonymous S3 path) or a local directory of the same layout.
        max_rows: The most buildings to return; a larger box is refused.
        retries: Attempts for each tile read.

    Returns:
        A table with ``id``, ``source``, ``height``, ``bbox`` and ``geometry`` (WKB), each
        (``source``, ``id``) pair once: a building whose bounding box meets two tiles is kept from
        the first (an id is only unique within its source; a null id is never merged). Tiles that
        do not exist (no buildings there) are skipped.

    Raises:
        LicenceNotAccepted: Unless both terms are accepted with ``True``.
        ValueError: For a bad box, or more than ``max_rows`` buildings.
    """
    import pyarrow as pa
    import pyarrow.dataset as pads

    if accept_noncommercial_research is not True or accept_odbl is not True:
        raise LicenceNotAccepted(
            "GlobalBuildingAtlas is CC BY-NC 4.0 (non-commercial) and partly ODbL (share-alike); "
            "pass accept_noncommercial_research=True and accept_odbl=True to use it"
        )
    names = tiles_for_box(west, south, east, north)
    fs, base, local = _filesystem(root)
    box = (
        (pads.field(("bbox", "xmin")) <= east)
        & (pads.field(("bbox", "xmax")) >= west)
        & (pads.field(("bbox", "ymin")) <= north)
        & (pads.field(("bbox", "ymax")) >= south)
    )
    tables = []
    for name in names:
        path = f"{base}/{name}.parquet"
        if fs.get_file_info(path).type.name == "NotFound":
            logger.debug(f"no tile {name}")
            continue
        errors: list[BaseException] = []

        def permanent(exc: BaseException) -> bool:
            if isinstance(exc, PERMANENT_ERRORS):
                errors.append(exc)
                return True
            return False

        table = with_retries(
            lambda path=path: pads.dataset(path, filesystem=fs, format="parquet").to_table(
                columns=["id", "source", "height", "bbox", "geometry"], filter=box
            ),
            path,
            retries=retries,
            backoff=2.0,
            is_permanent=permanent,
        )
        if errors:
            raise errors[0]
        if table is None:  # pragma: no cover - permanent errors are re-raised above
            raise FileNotFoundError(path)
        tables.append(table)
        if sum(t.num_rows for t in tables) > max_rows:
            raise ValueError(f"more than max_rows={max_rows} buildings; use a smaller box")
    if not tables:
        logger.debug("no tile of the mirror meets the box")
        schema = pa.schema(
            [
                ("id", pa.string()),
                ("source", pa.string()),
                ("height", pa.float64()),
                ("bbox", pa.struct([(k, pa.float64()) for k in ("xmin", "ymin", "xmax", "ymax")])),
                ("geometry", pa.binary()),
            ]
        )
        return schema.empty_table()
    table = pa.concat_tables(tables)
    keys = table.select(["source", "id"]).to_pandas()
    # An id is only unique within its source, and a missing id cannot be matched: keep those.
    repeated = keys.duplicated(keep="first") & keys["id"].notna()
    if repeated.any():
        logger.debug(f"dropped {int(repeated.sum())} buildings seen in two tiles")
        table = table.filter(pa.array(~repeated.to_numpy()))
    return table


def aggregate_box(
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    cell_deg: float,
    accept_noncommercial_research: bool = False,
    accept_odbl: bool = False,
    root: str = ROOT,
    max_rows: int = MAX_ROWS,
    retries: int = 4,
) -> "xr.Dataset":
    """Building count, plan-area fraction, mean height and volume per ``cell_deg`` cell.

    Footprints are assigned to the cell holding the centre of their bounding box; the plan area
    is computed from the polygon on a sphere (planar degrees scaled by the cosine of the
    latitude, within about 0.5 %). ``height`` values of -999 are left out of the height
    statistics. See :func:`read_buildings` for the arguments and
    :func:`~planetary_datasets.providers.virtualized.footprint_grid.aggregate` for the variables.
    """
    import shapely

    table = read_buildings(
        west=west,
        south=south,
        east=east,
        north=north,
        accept_noncommercial_research=accept_noncommercial_research,
        accept_odbl=accept_odbl,
        root=root,
        max_rows=max_rows,
        retries=retries,
    )
    box = table.column("bbox").combine_chunks().field
    xmin, xmax = (box(k).to_numpy(zero_copy_only=False) for k in ("xmin", "xmax"))
    ymin, ymax = (box(k).to_numpy(zero_copy_only=False) for k in ("ymin", "ymax"))
    lon, lat = (xmin + xmax) / 2, (ymin + ymax) / 2
    # Decode one chunk at a time: a table of millions of polygons is not held as Python objects.
    degrees2 = [
        shapely.area(shapely.from_wkb(chunk.to_numpy(zero_copy_only=False)))
        for chunk in table.column("geometry").chunks
    ]
    area = (
        (np.concatenate(degrees2) if degrees2 else np.empty(0))
        * METRES_PER_DEGREE**2
        * np.cos(np.radians(lat))
    )
    height = table.column("height").to_numpy()
    height = np.where(height <= NO_HEIGHT + 1.0, np.nan, height)
    grid = aggregate(
        lon,
        lat,
        area,
        west=west,
        south=south,
        east=east,
        north=north,
        cell_deg=cell_deg,
        height_m=height,
    )
    grid.attrs.update(
        license=LICENSE,
        license_note=LICENSE_NOTE,
        attribution=ATTRIBUTION,
        citation=CITATION,
        buildings=int(table.num_rows),
        comment="Building heights are model estimates and absent for many buildings (-999).",
    )
    return grid
