"""Building footprints of VIDA's combined Google V3 and Microsoft dataset (ODbL, opt-in).

OPT-IN, NOT DEFAULT. The data are shared under the Open Data Commons Open Database License (ODbL)
v1.0, which has attribution and share-alike terms: a derived database that is made public must
be offered under the ODbL. This module is not imported by any other module and every read needs
``accept_odbl=True``, so using it is an explicit decision. Default-safe building layers are in
:mod:`planetary_datasets.providers.virtualized.wsf3d` and
:mod:`planetary_datasets.providers.virtualized.open_buildings_temporal`.

Source: ``vida/google-microsoft-open-buildings`` on Source Cooperative (v2.0, 2024-09-04),
GeoParquet 1.1.0 with a ``bbox`` struct, 2,579,035,323 footprints in 185 country files, read in
place with ranged requests (nothing is copied). Footprints are Google's Open Buildings V3 (Africa,
South and South-East Asia, Latin America and the Caribbean) and Microsoft's
GlobalMLBuildingFootprints (as of 2024-05-28), tagged ``bf_source``. There is no height and no
building type; for heights use a separate layer. Google V3 is CC BY 4.0 or ODbL; Microsoft's is
ODbL.

Attribution: "Contains information from Google Open Buildings and Microsoft Global ML Building
Footprints, combined by VIDA, made available under the Open Database License (ODbL) v1.0."

A footprint's ``area_in_meters`` and the centre of its bounding box are used; nothing else of the
polygon is read. Files are not spatially tiled, so a box read prunes by the row-group bounding
boxes only: the first read of a large country can take several seconds.

Usage::

    from planetary_datasets.providers.virtualized import vida_buildings

    grid = vida_buildings.aggregate_box(
        "RWA", west=30.0, south=-2.0, east=30.1, north=-1.9, cell_deg=0.01, accept_odbl=True
    )
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from loguru import logger

from planetary_datasets.common.download import PERMANENT_ERRORS, with_retries
from planetary_datasets.providers.virtualized.footprint_grid import aggregate

if TYPE_CHECKING:  # pragma: no cover
    import xarray as xr

ROOT = "us-west-2.opendata.source.coop/vida/google-microsoft-open-buildings/geoparquet/by_country"
REGION = "us-west-2"
LICENSE = "ODbL-1.0"
LICENSE_NOTE = (
    "Open Data Commons Open Database License v1.0: attribution and share-alike. Opt-in only; "
    "a derived database made public must be offered under the ODbL."
)
ATTRIBUTION = (
    "Contains information from Google Open Buildings and Microsoft Global ML Building "
    "Footprints, combined by VIDA, made available under the Open Database License (ODbL) v1.0."
)
CITATION = (
    "VIDA (2024). Google-Microsoft Open Buildings, version 2.0, "
    "https://source.coop/vida/google-microsoft-open-buildings"
)
MAX_ROWS = 50_000_000


class LicenceNotAccepted(PermissionError):
    """Raised when an ODbL dataset is read without ``accept_odbl=True``."""


def _dataset(country_iso: str, root: str) -> "Any":
    """The pyarrow dataset of one country file, anonymous S3 or a local directory."""
    import pyarrow.dataset as pads
    import pyarrow.fs as pafs

    path = f"{root.removeprefix('s3://')}/country_iso={country_iso}/{country_iso}.parquet"
    local = root.startswith(("/", ".", "file:"))
    fs = pafs.LocalFileSystem() if local else pafs.S3FileSystem(anonymous=True, region=REGION)
    return pads.dataset(
        path.removeprefix("file://") if local else path, filesystem=fs, format="parquet"
    )


def read_footprints(
    country_iso: str,
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    accept_odbl: bool = False,
    root: str = ROOT,
    max_rows: int = MAX_ROWS,
    retries: int = 4,
):
    """Footprints whose bounding box meets a box, as a pyarrow table.

    Args:
        country_iso: Upper-case ISO 3166 alpha-3 code of the country file to read.
        west: West edge, degrees east.
        south: South edge, degrees north.
        east: East edge.
        north: North edge.
        accept_odbl: Must be True: the data are ODbL (share-alike), see the module docstring.
        root: The ``by_country`` folder (anonymous S3 path) or a local directory of the same layout.
        max_rows: The most footprints to return; a larger box is refused.
        retries: Attempts for the read.

    Returns:
        A table with ``bf_source``, ``area_in_meters`` and the ``bbox`` struct.

    Raises:
        LicenceNotAccepted: Unless ``accept_odbl`` is True.
        ValueError: For a bad country code, a box that is empty or crosses the antimeridian
            (``west > east``), or more than ``max_rows`` footprints.
        FileNotFoundError: If the country has no file; other permanent errors (for example a
            403 PermissionError) are raised as themselves.
    """
    import pyarrow.dataset as pads

    if accept_odbl is not True:
        raise LicenceNotAccepted(
            "VIDA's building footprints are ODbL (share-alike); pass accept_odbl=True to use them"
        )
    if not (len(country_iso) == 3 and country_iso.isalpha() and country_iso.isupper()):
        raise ValueError(f"country_iso {country_iso!r} is not an upper-case ISO 3166 alpha-3 code")
    if west > east:
        raise ValueError(
            f"west={west} is east of east={east}: a box across the antimeridian is two reads"
        )
    if not (west < east and south < north):
        raise ValueError("need west < east and south < north")
    box = (
        (pads.field(("bbox", "xmin")) <= east)
        & (pads.field(("bbox", "xmax")) >= west)
        & (pads.field(("bbox", "ymin")) <= north)
        & (pads.field(("bbox", "ymax")) >= south)
    )

    errors: list[BaseException] = []

    where = f"{root}/country_iso={country_iso}"

    def read():
        try:
            return _dataset(country_iso, root).to_table(
                columns=["bf_source", "area_in_meters", "bbox"], filter=box
            )
        except OSError as exc:
            # pyarrow reports a missing S3 object as a plain OSError: it is a missing country.
            if any(text in str(exc) for text in ("does not exist", "NoSuchKey", "Not Found")):
                raise FileNotFoundError(where) from exc
            raise

    def permanent(exc: BaseException) -> bool:
        """A missing file or a denial will not change on a retry; keep the real error."""
        if isinstance(exc, PERMANENT_ERRORS):
            errors.append(exc)
            return True
        return False

    table = with_retries(read, where, retries=retries, backoff=2.0, is_permanent=permanent)
    if errors:
        raise errors[0]
    if table is None:  # pragma: no cover - only reachable with retries < 1
        raise FileNotFoundError(where)
    if table.num_rows > max_rows:
        raise ValueError(
            f"{table.num_rows} footprints exceed max_rows={max_rows}; use a smaller box"
        )
    logger.debug(f"read {table.num_rows} footprints of {country_iso}")
    return table


def aggregate_box(
    country_iso: str,
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    cell_deg: float,
    accept_odbl: bool = False,
    root: str = ROOT,
    max_rows: int = MAX_ROWS,
    retries: int = 4,
) -> "xr.Dataset":
    """Building count and plan-area fraction per ``cell_deg`` cell of a box.

    Footprints are assigned to the cell holding the centre of their bounding box. See
    :func:`read_footprints` for the arguments and :func:`~planetary_datasets.providers.virtualized.
    footprint_grid.aggregate` for the variables (``mean_height_m`` is NaN everywhere: this
    dataset has no heights).

    Returns:
        The grid, with the ODbL licence, attribution and citation in ``attrs``.
    """
    table = read_footprints(
        country_iso,
        west=west,
        south=south,
        east=east,
        north=north,
        accept_odbl=accept_odbl,
        root=root,
        max_rows=max_rows,
        retries=retries,
    )
    box = table.column("bbox").combine_chunks().field
    lon = (
        box("xmin").to_numpy(zero_copy_only=False) + box("xmax").to_numpy(zero_copy_only=False)
    ) / 2
    lat = (
        box("ymin").to_numpy(zero_copy_only=False) + box("ymax").to_numpy(zero_copy_only=False)
    ) / 2
    area = table.column("area_in_meters").to_numpy()
    grid = aggregate(
        lon, lat, area, west=west, south=south, east=east, north=north, cell_deg=cell_deg
    )
    sources = table.column("bf_source").to_pylist()
    grid.attrs.update(
        license=LICENSE,
        license_note=LICENSE_NOTE,
        attribution=ATTRIBUTION,
        citation=CITATION,
        country_iso=country_iso,
        footprints=int(table.num_rows),
        google_footprints=int(sum(1 for s in sources if s == "google")),
        microsoft_footprints=int(sum(1 for s in sources if s == "microsoft")),
        comment="Footprints only: no height and no building type.",
    )
    return grid
