"""The shared layouts every wildfire verification store uses.

Fire observations come in three shapes, and every source is copied into the one that
fits it, with the same variable names, units, codes and time conventions, so any two
sources (and any model) can be compared directly. :mod:`planetary_datasets.fire.scoring`
turns all three into arrival times on a model's grid.

**Detections** (``bkr/obs/fire/detections/<source>.icechunk``), one row per fire pixel along
``detection``: satellite active-fire products (GOES ABI FDC, VIIRS, MODIS, Landsat via
FIRMS, the new fire pixels FEDS tracks). Variables, see :data:`DETECTION_VARIABLES`:

* ``time`` -- when the pixel was observed, UTC.
* ``latitude``, ``longitude`` -- the pixel centre.
* ``pixel_width_km``, ``pixel_height_km`` -- its footprint along scan and track (for a
  geostationary pixel, east-west and north-south), so a detection can be drawn as the
  area it stands for rather than a point.
* ``frp`` (MW), ``fire_temperature`` (K), ``fire_area`` (m²), ``brightness_temperature``
  (K, the ~4 µm channel) -- NaN where the product has no such value.
* ``confidence`` -- :data:`CONFIDENCE`: low, nominal or high, mapped from each
  product's own scale; ``confidence_native`` keeps the product's value (MODIS percent,
  VIIRS class, GOES mask code).
* ``platform`` -- :data:`PLATFORMS`; ``day_night`` 1 by day, 0 by night.

**Perimeters** (``bkr/obs/fire/perimeters/<source>.icechunk``), one polygon per row along
``perimeter`` as CF-1.8 geometry arrays (:mod:`planetary_datasets.fire.geometry`):
agency perimeters (WFIGS, MTBS, CAL FIRE, NBAC, EFFIS), airborne infrared (NIROPS),
satellite-derived progression (FEDS, GOFER, GlobFire). Variables, see
:data:`PERIMETER_VARIABLES`:

* ``fire_id`` -- the source's own id for the fire; with ``source`` it names one fire.
* ``time`` -- the moment the polygon describes, UTC. ``time_start`` -- when the fire
  started, if the source says (NaT otherwise).
* ``kind`` -- :data:`PERIMETER_KINDS`: ``extent`` (all burned so far at ``time``), ``final``
  (the whole fire, ``time`` its end or the date the perimeter was drawn), ``increment``
  (burned between the previous row of the fire and ``time``).
* ``method`` -- :data:`METHODS`, how it was mapped.
* ``area_km2`` -- area on the WGS 84 ellipsoid, computed here for every source alike;
  ``area_km2_reported`` -- the source's own figure (NaN if none).
* ``name`` -- the fire's name, if any.

**Firelines** (``bkr/obs/fire/firelines/<source>.icechunk``), the actively spreading part
of a perimeter at ``time``, one line per row along ``fireline`` (CF-1.8 line geometry):
``fire_id``, ``name``, ``time``, ``time_start``, ``method`` as for perimeters. These are
the fronts a spread model should reproduce, where a source maps them (FEDS, GOFER).

**Burn dates** (``bkr/obs/fire/burn_date/<source>.icechunk``): gridded products giving the
time each cell burned (MCD64A1, VNP64A1, FireCCI, CFSDS, Global Fire Atlas), each on its
own grid with ``burn_time`` (UTC, the earliest estimate; NaT where nothing burned) and,
where the product gives one, ``burn_time_uncertainty``. The grid is described by CF
``grid_mapping`` and 1-D ``x``/``y`` (or ``longitude``/``latitude``) cell centres.

A source may keep extra variables of its own, named ``src_*``; the shared variables
are always present, so code comparing sources uses only those.

Times are naive UTC ``datetime64[ns]`` everywhere. ``source`` is a store attribute and,
where stores are combined, a variable.
"""

from __future__ import annotations

from typing import Mapping, Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.fire import geometry

STORE_ROOT = "bkr/obs/fire"
#: Columns with this prefix are a source's own extras (FEDS's pixel counts, say), kept
#: alongside the shared variables; nothing that compares sources relies on them.
EXTRA_PREFIX = "src_"
SCHEMA_VERSION = 1

#: ``confidence`` codes. Each source module documents its mapping.
CONFIDENCE = {"low": 0, "nominal": 1, "high": 2}
#: ``platform`` codes, one per spacecraft (or aircraft) so detections can be told apart.
PLATFORMS = {
    "unknown": 0,
    "terra": 1,
    "aqua": 2,
    "suomi_npp": 3,
    "noaa_20": 4,
    "noaa_21": 5,
    "landsat_8": 6,
    "landsat_9": 7,
    "goes_16": 16,
    "goes_17": 17,
    "goes_18": 18,
    "goes_19": 19,
    "himawari_8": 28,
    "himawari_9": 29,
    "meteosat_8": 38,
    "meteosat_9": 39,
    "meteosat_10": 40,
    "meteosat_11": 41,
    "mtg_i1": 51,
    "sentinel_3a": 61,
    "sentinel_3b": 62,
    "aircraft": 100,
}
#: ``kind`` codes of a perimeter.
PERIMETER_KINDS = {"extent": 0, "final": 1, "increment": 2}
#: ``method`` codes: how a perimeter was mapped.
METHODS = {
    "unknown": 0,
    "satellite_active_fire": 1,  # grown from active-fire pixels (FEDS, GOFER)
    "satellite_burned_area": 2,  # traced from a burned-area product (GlobFire, FIRED)
    "satellite_imagery": 3,  # drawn from optical imagery (MTBS, NBAC, EFFIS)
    "airborne_infrared": 4,  # NIROPS and other IR flights
    "ground": 5,  # GPS walk or field mapping
    "mixed": 6,  # an agency perimeter assembled from several of the above
}

#: Detection variables: dtype and attributes. Floats are NaN where unknown.
DETECTION_VARIABLES: dict[str, tuple[str, dict]] = {
    "time": ("datetime64[ns]", {"long_name": "observation time", "standard_name": "time"}),
    "latitude": ("float64", {"units": "degrees_north", "standard_name": "latitude"}),
    "longitude": ("float64", {"units": "degrees_east", "standard_name": "longitude"}),
    "pixel_width_km": ("float32", {"units": "km", "long_name": "pixel size along scan"}),
    "pixel_height_km": ("float32", {"units": "km", "long_name": "pixel size along track"}),
    "frp": ("float32", {"units": "MW", "standard_name": "fire_radiative_power"}),
    "fire_temperature": ("float32", {"units": "K", "standard_name": "fire_temperature"}),
    "fire_area": ("float32", {"units": "m2", "standard_name": "fire_area"}),
    "brightness_temperature": (
        "float32",
        {"units": "K", "long_name": "brightness temperature of the ~4 um channel"},
    ),
    "confidence": ("int8", {"long_name": "detection confidence, common scale"}),
    "confidence_native": ("int16", {"long_name": "detection confidence, source scale"}),
    "platform": ("int8", {"long_name": "spacecraft or aircraft"}),
    "day_night": ("int8", {"long_name": "1 by day, 0 by night, -1 unknown"}),
}

#: Perimeter variables along ``perimeter`` (the geometry arrays are added by
#: :func:`perimeters_dataset`).
PERIMETER_VARIABLES: dict[str, tuple[str, dict]] = {
    "fire_id": ("str", {"long_name": "the source's id of the fire"}),
    "name": ("str", {"long_name": "fire name"}),
    "time": ("datetime64[ns]", {"long_name": "time the perimeter describes"}),
    "time_start": ("datetime64[ns]", {"long_name": "fire start, if known"}),
    "kind": ("int8", {"long_name": "extent, final or increment"}),
    "method": ("int8", {"long_name": "how the perimeter was mapped"}),
    "area_km2": ("float64", {"units": "km2", "long_name": "area on the WGS 84 ellipsoid"}),
    "area_km2_reported": ("float64", {"units": "km2", "long_name": "area the source gives"}),
}

#: Fireline variables along ``fireline`` (line geometry added by :func:`firelines_dataset`).
FIRELINE_VARIABLES: dict[str, tuple[str, dict]] = {
    name: PERIMETER_VARIABLES[name] for name in ("fire_id", "name", "time", "time_start", "method")
}


def _flag_attrs(codes: Mapping[str, int]) -> dict:
    items = sorted(codes.items(), key=lambda kv: kv[1])
    return {
        "flag_values": [v for _, v in items],
        "flag_meanings": " ".join(k for k, _ in items),
    }


_FLAGS = {
    "confidence": CONFIDENCE,
    "platform": PLATFORMS,
    "kind": PERIMETER_KINDS,
    "method": METHODS,
}


def _column(name: str, values, dtype: str) -> np.ndarray:
    if dtype == "datetime64[ns]":
        times = pd.to_datetime(pd.Series(values), utc=True)
        return times.dt.tz_localize(None).to_numpy(dtype="datetime64[ns]")
    if dtype == "str":
        return np.asarray(["" if pd.isna(v) else str(v) for v in values], dtype=object)
    return np.asarray(values, dtype=dtype)


def _defaults(name: str, dtype: str, n: int) -> np.ndarray:
    if dtype.startswith("float"):
        return np.full(n, np.nan, dtype=dtype)
    if dtype == "datetime64[ns]":
        return np.full(n, np.datetime64("NaT", "ns"), dtype=dtype)
    if dtype == "str":
        return np.full(n, "", dtype=object)
    if name == "day_night":
        return np.full(n, -1, dtype=dtype)
    return np.zeros(n, dtype=dtype)


def _table(
    frame: pd.DataFrame,
    spec: Mapping[str, tuple[str, dict]],
    dim: str,
    required: Sequence[str],
) -> xr.Dataset:
    unknown = {c for c in frame.columns if c not in spec and not c.startswith(EXTRA_PREFIX)}
    if unknown:
        raise ValueError(f"not in the {dim} schema: {sorted(unknown)}")
    missing = [c for c in required if c not in frame.columns]
    if missing:
        raise ValueError(f"{dim} rows need {missing}")
    n = len(frame)
    out = {}
    for name, (dtype, attrs) in spec.items():
        values = (
            _column(name, frame[name].to_numpy(), dtype)
            if name in frame.columns
            else _defaults(name, dtype, n)
        )
        attrs = dict(attrs)
        if name in _FLAGS:
            attrs.update(_flag_attrs(_FLAGS[name]))
        out[name] = ((dim,), values, attrs)
    for name in (c for c in frame.columns if c.startswith(EXTRA_PREFIX)):
        values = frame[name].to_numpy()
        if values.dtype == object:
            values = _column(name, values, "str")
        out[name] = ((dim,), values, {"comment": "source-specific; not in the shared schema"})
    return xr.Dataset(out)


def detections_dataset(frame: pd.DataFrame, source: str) -> xr.Dataset:
    """Detections in the common layout from a frame of :data:`DETECTION_VARIABLES` columns.

    ``time``, ``latitude``, ``longitude`` and ``platform`` are required; any other column
    may be left out and is filled as unknown. Rows are sorted by time.
    """
    frame = frame.sort_values("time", kind="stable").reset_index(drop=True)
    ds = _table(
        frame, DETECTION_VARIABLES, "detection", ("time", "latitude", "longitude", "platform")
    )
    bad = ~np.isfinite(ds["latitude"].values) | ~np.isfinite(ds["longitude"].values)
    if bad.any():
        raise ValueError(f"{int(bad.sum())} detection(s) without a position")
    ds.attrs.update(source=source, fire_schema="detections", fire_schema_version=SCHEMA_VERSION)
    return ds


def perimeters_dataset(frame: pd.DataFrame, geometries: Sequence, source: str) -> xr.Dataset:
    """Perimeters in the common layout, from columns and one polygon per row.

    ``frame`` holds :data:`PERIMETER_VARIABLES` columns; ``geometries`` are Shapely
    polygons in lon/lat degrees. ``fire_id``, ``time``, ``kind`` and ``method`` are
    required. ``area_km2`` is always computed here from the polygon; a source's own area
    goes in ``area_km2_reported``.
    """
    if len(frame) != len(geometries):
        raise ValueError(f"{len(frame)} row(s) but {len(geometries)} geometries")
    frame = frame.reset_index(drop=True).copy()
    if "area_km2" in frame.columns:
        raise ValueError("area_km2 is computed from the polygon; use area_km2_reported")
    frame["area_km2"] = geometry.geodesic_area_km2(geometries)
    ds = _table(frame, PERIMETER_VARIABLES, "perimeter", ("fire_id", "time", "kind", "method"))
    ds = ds.merge(geometry.encode(list(geometries), "polygon", "perimeter"))
    ds["geometry_container"] = ((), np.int8(0), geometry.container_attrs("polygon"))
    ds.attrs.update(source=source, fire_schema="perimeters", fire_schema_version=SCHEMA_VERSION)
    return ds


def firelines_dataset(frame: pd.DataFrame, geometries: Sequence, source: str) -> xr.Dataset:
    """Active fire fronts in the common layout, one line (or multi-line) per row.

    ``frame`` holds :data:`FIRELINE_VARIABLES` columns (``fire_id``, ``time`` and
    ``method`` required); ``geometries`` are Shapely lines in lon/lat degrees.
    """
    if len(frame) != len(geometries):
        raise ValueError(f"{len(frame)} row(s) but {len(geometries)} geometries")
    ds = _table(
        frame.reset_index(drop=True), FIRELINE_VARIABLES, "fireline", ("fire_id", "time", "method")
    )
    ds = ds.merge(geometry.encode(list(geometries), "line", "fireline"))
    ds["geometry_container"] = ((), np.int8(0), geometry.container_attrs("line"))
    ds.attrs.update(source=source, fire_schema="firelines", fire_schema_version=SCHEMA_VERSION)
    return ds


def smoke_dataset(frame: pd.DataFrame, geometries: Sequence, source: str) -> xr.Dataset:
    """Smoke extents in the perimeter layout, one analyst-drawn polygon per row.

    As :func:`perimeters_dataset`, but for the ``smoke`` layer: ``fire_id`` is the
    source's id of the polygon, ``time`` the start of the window it describes.
    """
    ds = perimeters_dataset(frame, geometries, source)
    ds.attrs["fire_schema"] = "smoke"
    return ds


LAYERS = ("detections", "perimeters", "firelines", "burn_date", "smoke")


def store_prefix(layer: str, source: str) -> str:
    """Where a source's store of one layer (see :data:`LAYERS`) lives."""
    if layer not in LAYERS:
        raise ValueError(f"unknown layer {layer!r}")
    return f"{STORE_ROOT}/{layer}/{source}.icechunk"


def confidence_from_percent(percent: np.ndarray) -> np.ndarray:
    """MODIS-style 0-100 confidence on the common scale (below 30 low, from 80 high).

    The thresholds are the MODIS Collection 6 user guide's.
    """
    percent = np.asarray(percent, dtype="float64")
    out = np.full(percent.shape, CONFIDENCE["nominal"], dtype="int8")
    out[percent < 30] = CONFIDENCE["low"]
    out[percent >= 80] = CONFIDENCE["high"]
    return out
