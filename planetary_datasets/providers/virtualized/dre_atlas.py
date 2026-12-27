"""Reader for the DRE Atlas settlements (ESMAP, IFC and VIDA), read in place.

The Distributed Renewable Energy (DRE) Atlas, commissioned by ESMAP of the World Bank and by the
IFC and powered by VIDA, holds 1,958,783 mapped settlements in 58 countries (Sub-Saharan Africa,
Bangladesh, Cambodia, Myanmar, Pakistan, the Pacific and Haiti, Honduras and Nicaragua). Source
Cooperative ``vida/dre-atlas`` release 1.0 has one GeoParquet file per country with a ``bbox``
struct, so a box read fetches only the row groups it needs. Nothing is copied.

Licence: the collection and the README state CC BY 4.0, licensors ESMAP and IFC, so the settlement
statistics are default-safe. Some columns are copied from third-party sources with their own
terms (the data dictionary names the source of every column), and those are held back unless you
opt in:

* ``accept_odbl=True`` unlocks the columns derived from OpenStreetMap (ODbL 1.0, share-alike):
  the settlement name from reverse geocoding, road access and distance, the nearest hub and the
  education and health facilities (:data:`ODBL_COLUMNS`).
* ``accept_noncommercial_research=True`` unlocks Meta's Relative Wealth Index (CC BY-NC 4.0 on the
  Humanitarian Data Exchange) and the ACLED conflict columns (ACLED's End User Licence Agreement
  limits use and redistribution): :data:`NONCOMMERCIAL_COLUMNS`.

This is stricter than the collection's own CC BY label: it keeps a default read free of
share-alike and non-commercial terms. A read that names a held-back column without the matching
opt-in raises :class:`LicenceNotAccepted`.

Units come from the data dictionary (:data:`UNITS`): distances in km, ``hull_area`` in km2,
``demand`` and ``demand_connection`` in kWh/day, ``pv_value`` in kWh/kWp. ``num_connections`` counts
buildings of at least 15 m2, each a potential connection, not connections that exist.
``has_nightlight`` means VIIRS saw light at night over the settlement from September 2022 to
August 2023, which does not say the settlement has electricity. Columns a country does not have
(for example the grid distances, which come from different national sources) are null.

Usage::

    from planetary_datasets.providers.virtualized import dre_atlas

    table = dre_atlas.read_settlements("STP", columns=["population", "demand"])
    grid = dre_atlas.aggregate_box(
        "RWA", west=29.0, south=-3.0, east=31.0, north=-1.0, cell_deg=0.25
    )
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any, Sequence

import numpy as np
from loguru import logger

from planetary_datasets.common.download import PERMANENT_ERRORS, with_retries
from planetary_datasets.providers.virtualized.footprint_grid import aggregate

if TYPE_CHECKING:  # pragma: no cover
    import pyarrow as pa
    import xarray as xr

ROOT = "us-west-2.opendata.source.coop/vida/dre-atlas/1.0/settlements"
REGION = "us-west-2"
LICENSE = "CC-BY-4.0"
ATTRIBUTION = (
    "Distributed Renewable Energy (DRE) Atlas, commissioned by ESMAP (World Bank) and the IFC, "
    "powered by VIDA. Licensed under CC BY 4.0."
)
CITATION = (
    "VIDA, ESMAP and IFC (2025). Distributed Renewable Energy (DRE) Atlas, release 1.0: "
    "Settlements. Source Cooperative. https://source.coop/vida/dre-atlas. Interactive platform: "
    "https://dre.energydata.info"
)
MAX_ROWS = 5_000_000

#: Columns copied from OpenStreetMap (ODbL, share-alike); need ``accept_odbl=True``.
ODBL_COLUMNS = frozenset(
    {
        "village_name",
        "main_road_access",
        "dist_main_road_km",
        "nearest_hub_name",
        "dist_nearest_hub_km",
        "num_education_facilities",
        "has_education_facility",
        "num_health_facilities",
        "has_health_facility",
    }
)
#: Meta's Relative Wealth Index (CC BY-NC) and ACLED columns; need the research opt-in.
NONCOMMERCIAL_COLUMNS = frozenset(
    {
        "mean_rwi",
        "fatalities_within_10km",
        "fatalities_within_20km",
        "fatalities_within_25km",
        "fatalities_within_50km",
        "total_incidents_20km",
        "total_incidents_50km",
        "security_risk",
    }
)
GEOMETRY_COLUMNS = ("geometry", "bbox")

#: Units from the data dictionary; a column that is not listed has no unit (a count or a label).
UNITS: dict[str, str] = {
    "hull_area": "km2",
    "building_density_percent": "%",
    "closest_distance_water": "km",
    "demand": "kWh/day",
    "demand_connection": "kWh/day",
    "distance_to_existing_transmission_lines": "km",
    "distance_to_planned_transmission_lines": "km",
    "distance_to_transmission_lines": "km",
    "distance_to_existing_mv_transmission_lines": "km",
    "distance_to_existing_hv_transmission_lines": "km",
    "distance_to_planned_hv_transmission_lines": "km",
    "distance_to_existing_transmission_lines_uc": "km",
    "distance_to_existing_unidentified_transmission_lines": "km",
    "distance_to_substation": "km",
    "distance_to_transformer": "km",
    "overlap_percentage": "%",
    "distance_to_gridlight_targets": "km",
    "pv_value": "kWh/kWp",
    "dist_main_road_km": "km",
    "dist_nearest_hub_km": "km",
    "ag_area": "ha",
    "ag_value": "$/year",
    "ag_yield": "kg/ha",
    "ag_value_area": "$/ha",
}


class LicenceNotAccepted(PermissionError):
    """Raised when a held-back column is read without its opt-in flag."""


def _check_columns(
    columns: Sequence[str], *, accept_odbl: bool, accept_noncommercial_research: bool
) -> None:
    """Refuse held-back columns that were asked for without the matching opt-in."""
    if accept_odbl is not True and (named := ODBL_COLUMNS.intersection(columns)):
        raise LicenceNotAccepted(
            f"{sorted(named)} come from OpenStreetMap (ODbL 1.0, share-alike); "
            "pass accept_odbl=True to read them"
        )
    if accept_noncommercial_research is not True and (
        named := NONCOMMERCIAL_COLUMNS.intersection(columns)
    ):
        raise LicenceNotAccepted(
            f"{sorted(named)} come from Meta's Relative Wealth Index (CC BY-NC 4.0) or ACLED "
            "(restricted by its licence agreement); pass accept_noncommercial_research=True "
            "to read them for research"
        )


_STATUS = r"\bHTTP (?:status |code |response code:? ?)?"
_MISSING = re.compile(rf"does not exist|NoSuchKey|No such file|{_STATUS}404\b")
_DENIED = re.compile(rf"ACCESS_DENIED|AccessDenied|Access Denied|Forbidden|{_STATUS}403\b")


def _classify(exc: OSError, path: str) -> OSError:
    """Map pyarrow's plain OSError for a missing or refused S3 object to a permanent error.

    Anonymous S3 can answer 403 for a key that does not exist, so a refusal may also mean the
    country has no file; the message says both.
    """
    if isinstance(exc, PERMANENT_ERRORS):
        return exc
    text = str(exc)
    if _MISSING.search(text):
        return FileNotFoundError(path)
    if _DENIED.search(text):
        return PermissionError(f"access refused for {path} (or the country has no file): {text}")
    return exc


def _filesystem(root: str) -> "tuple[Any, str]":
    """A pyarrow filesystem and path: anonymous S3 for s3:// or the mirror bucket, else local."""
    import pyarrow.fs as pafs

    if root.startswith(("s3://", "us-west-2.opendata.source.coop")):
        return pafs.S3FileSystem(anonymous=True, region=REGION), root.removeprefix("s3://")
    return pafs.LocalFileSystem(), root.removeprefix("file://")


def read_settlements(
    country_iso: str,
    *,
    west: float | None = None,
    south: float | None = None,
    east: float | None = None,
    north: float | None = None,
    columns: Sequence[str] | None = None,
    geometry: bool = False,
    accept_odbl: bool = False,
    accept_noncommercial_research: bool = False,
    root: str = ROOT,
    max_rows: int = MAX_ROWS,
    retries: int = 4,
) -> "pa.Table":
    """Settlements of one country whose bounding box meets a box, as a pyarrow table.

    Args:
        country_iso: Upper-case ISO 3166 alpha-3 code of the country file.
        west: Box west edge, degrees east; all four edges together, or none for the whole country.
        south: Box south edge.
        east: Box east edge.
        north: Box north edge.
        columns: Columns to read. Default: every column except the geometry and the held-back
            ones that were not opted into.
        geometry: Also read the settlement polygon (WKB ``geometry``).
        accept_odbl: Allow the OpenStreetMap columns (ODbL, share-alike).
        accept_noncommercial_research: Allow the RWI and ACLED columns (non-commercial research).
        root: The release folder (anonymous S3 path) or a local directory of the same layout.
        max_rows: The most settlements to return; a larger result is refused.
        retries: Attempts for the read.

    A box covers only the country whose file is read: a box that spans a border returns that
    country's settlements and nothing from its neighbours. Some default columns may be partly
    OpenStreetMap-derived in a few countries, because the building counts behind them add
    OpenStreetMap and WorldPop buildings where Google and Microsoft coverage is thin.

    Returns:
        The table, with the licence, attribution, citation and the units in the schema metadata.

    Raises:
        LicenceNotAccepted: For a held-back column asked for without its flag.
        ValueError: For a bad country code or column name, a partial or antimeridian box, or
            more than ``max_rows`` settlements.
        FileNotFoundError: If the country has no file; other permanent errors (for example a 403
            PermissionError) are raised as themselves.
    """
    import pyarrow.dataset as pads

    if not (
        len(country_iso) == 3
        and country_iso.isascii()
        and country_iso.isalpha()
        and country_iso.isupper()
    ):
        raise ValueError(f"country_iso {country_iso!r} is not an upper-case ISO 3166 alpha-3 code")
    edges = (west, south, east, north)
    if any(e is None for e in edges) and any(e is not None for e in edges):
        raise ValueError("give all four of west, south, east and north, or none")
    flt = None
    if west is not None:
        if not all(np.isfinite(e) for e in edges):
            raise ValueError("box edges must be finite numbers")
        if west > east:
            raise ValueError(
                f"west={west} is east of east={east}: a box across the antimeridian is two reads"
            )
        if not (west < east and south < north):
            raise ValueError("need west < east and south < north")
        flt = (
            (pads.field(("bbox", "xmin")) <= east)
            & (pads.field(("bbox", "xmax")) >= west)
            & (pads.field(("bbox", "ymin")) <= north)
            & (pads.field(("bbox", "ymax")) >= south)
        )
    fs, base = _filesystem(root)
    path = f"{base}/country_iso3={country_iso}/{country_iso}.parquet"
    errors: list[BaseException] = []

    def permanent(exc: BaseException) -> bool:
        """A missing or forbidden file will not change on a retry; keep the real error."""
        if isinstance(exc, (ValueError, *PERMANENT_ERRORS)):
            errors.append(exc)
            return True
        return False

    def read() -> "pa.Table":
        try:
            return read_once()
        except OSError as exc:
            mapped = _classify(exc, path)
            if mapped is exc:
                raise
            raise mapped from exc

    def read_once() -> "pa.Table":
        dataset = pads.dataset(path, filesystem=fs, format="parquet")
        names = dataset.schema.names
        if columns is None:
            wanted = [
                n
                for n in names
                if n not in GEOMETRY_COLUMNS
                and (accept_odbl is True or n not in ODBL_COLUMNS)
                and (accept_noncommercial_research is True or n not in NONCOMMERCIAL_COLUMNS)
            ]
        else:
            unknown = [c for c in columns if c not in names]
            if unknown:
                raise ValueError(f"no such columns {unknown} in {path}")
            wanted = list(columns)
        if geometry:
            wanted += [n for n in GEOMETRY_COLUMNS if n not in wanted]
        return dataset.to_table(columns=wanted, filter=flt)

    if columns is not None:
        _check_columns(
            columns,
            accept_odbl=accept_odbl,
            accept_noncommercial_research=accept_noncommercial_research,
        )
    table = with_retries(read, path, retries=retries, backoff=2.0, is_permanent=permanent)
    if errors:
        raise errors[0]
    if table is None:
        raise ValueError(f"retries={retries} must be at least 1")
    if table.num_rows > max_rows:
        raise ValueError(f"{table.num_rows} rows exceed max_rows={max_rows}; use a smaller box")
    logger.debug(f"read {table.num_rows} settlements of {country_iso}")
    metadata = {
        b"license": LICENSE.encode(),
        b"attribution": ATTRIBUTION.encode(),
        b"citation": CITATION.encode(),
        b"units": repr({k: v for k, v in UNITS.items() if k in table.column_names}).encode(),
    }
    return table.replace_schema_metadata({**(table.schema.metadata or {}), **metadata})


def _weighted_mean(
    flat: np.ndarray, size: int, values: np.ndarray, weights: np.ndarray
) -> np.ndarray:
    """Weighted mean per cell over the settlements that have a value; NaN where none do."""
    ok = np.isfinite(values) & (weights > 0)
    total = np.bincount(flat[ok], weights=weights[ok], minlength=size)
    summed = np.bincount(flat[ok], weights=(values * weights)[ok], minlength=size)
    with np.errstate(invalid="ignore", divide="ignore"):
        return np.where(total > 0, summed / np.maximum(total, 1e-300), np.nan)


def aggregate_box(
    country_iso: str,
    *,
    west: float,
    south: float,
    east: float,
    north: float,
    cell_deg: float,
    root: str = ROOT,
    max_rows: int = MAX_ROWS,
    retries: int = 4,
) -> "xr.Dataset":
    """Settlement statistics per ``cell_deg`` cell of a box, from the default-safe columns only.

    A settlement belongs to the cell holding its centroid (the half-open cells of
    :func:`~planetary_datasets.providers.virtualized.footprint_grid.aggregate`).

    Returns:
        A Dataset on ``lat`` (descending) and ``lon`` cell centres with ``settlements`` (count),
        ``settled_fraction`` (settlement hull area over cell area), ``population``,
        ``connections`` (potential connections), ``demand_kwh_day`` (sums),
        ``population_with_nightlight`` and ``nightlight_share`` (population in settlements where
        VIIRS saw light, over the population of settlements that have the flag; NaN with none),
        and the population-weighted mean ``grid_distance_km`` (to the closest existing or planned
        transmission line) and ``substation_distance_km``, NaN where no settlement in the cell
        has a value, which is every cell of a country without national grid data.

    Raises:
        ValueError: As :func:`read_settlements` and
            :func:`~planetary_datasets.providers.virtualized.footprint_grid.aggregate` for a bad
            box or cell size.
    """
    import xarray as xr

    names = [
        "lon",
        "lat",
        "hull_area",
        "population",
        "num_connections",
        "demand",
        "has_nightlight",
        "distance_to_transmission_lines",
        "distance_to_substation",
    ]
    table = read_settlements(
        country_iso,
        west=west,
        south=south,
        east=east,
        north=north,
        columns=names,
        root=root,
        max_rows=max_rows,
        retries=retries,
    )

    def col(name: str) -> np.ndarray:
        """A column as float with NaN for null (a bool becomes 0 or 1)."""
        return table.column(name).cast("float64").to_numpy(zero_copy_only=False)

    lon, lat = col("lon"), col("lat")
    hull_m2 = col("hull_area") * 1e6
    base = aggregate(
        lon, lat, np.nan_to_num(hull_m2), west=west, south=south, east=east, north=north,
        cell_deg=cell_deg,
    )  # fmt: skip
    n_rows, n_cols = base["count"].shape
    size = n_rows * n_cols
    c = np.floor(np.round((lon - west) / cell_deg, 9)).astype("i8")
    r = np.floor(np.round((north - lat) / cell_deg, 9)).astype("i8")
    keep = (c >= 0) & (c < n_cols) & (r >= 0) & (r < n_rows)
    flat = (r * n_cols + c)[keep]
    population = np.nan_to_num(col("population"))[keep]
    lit_flag = col("has_nightlight")[keep]
    known = np.isfinite(lit_flag)
    nightlight = np.where(known, lit_flag, 0.0)

    def total(values: np.ndarray) -> np.ndarray:
        return np.bincount(flat, weights=values, minlength=size).reshape(n_rows, n_cols)

    pop = total(population)
    lit = total(population * nightlight)
    pop_known = total(population * known)  # settlements with no nightlight flag are left out
    with np.errstate(invalid="ignore", divide="ignore"):
        share = np.where(pop_known > 0, lit / np.maximum(pop_known, 1e-300), np.nan)

    def mean_distance(name: str) -> np.ndarray:
        values = col(name)[keep]
        return _weighted_mean(flat, size, values, population).reshape(n_rows, n_cols)

    dims = ("lat", "lon")
    out = xr.Dataset(
        {
            "settlements": (dims, base["count"].values),
            "settled_fraction": (dims, base["plan_fraction"].values),
            "population": (dims, pop),
            "connections": (dims, total(np.nan_to_num(col("num_connections"))[keep])),
            "demand_kwh_day": (dims, total(np.nan_to_num(col("demand"))[keep])),
            "population_with_nightlight": (dims, lit),
            "nightlight_share": (dims, share),
            "grid_distance_km": (dims, mean_distance("distance_to_transmission_lines")),
            "substation_distance_km": (dims, mean_distance("distance_to_substation")),
        },
        coords=base.coords,
    )
    out["settled_fraction"].attrs["units"] = "1"
    out["population"].attrs["units"] = "people"
    out["population_with_nightlight"].attrs["units"] = "people"
    out["connections"].attrs["units"] = "1"
    out["demand_kwh_day"].attrs["units"] = "kWh/day"
    out["nightlight_share"].attrs["units"] = "1"
    out["grid_distance_km"].attrs["units"] = "km"
    out["substation_distance_km"].attrs["units"] = "km"
    out.attrs.update(
        license=LICENSE,
        attribution=ATTRIBUTION,
        citation=CITATION,
        country_iso=country_iso,
        settlements_read=int(table.num_rows),
        comment=(
            "Default columns may be partly OpenStreetMap-derived in a few countries, through the "
            "building counts behind them; the opt-ins here are stricter than the CC BY label. "
            "Potential connections are buildings of at least 15 m2, not existing connections. "
            "Nightlight is VIIRS Sep 2022 to Aug 2023 and does not say a settlement has "
            "electricity. Grid distances come from national sources and are null for countries "
            "without them; public grid data can be outdated."
        ),
    )
    return out
