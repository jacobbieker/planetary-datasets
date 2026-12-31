"""Materialised per-resolution full-disk stores for the geostationary imagers.

The same layout as the virtual per-resolution stores (:mod:`..virtualized.geo_res`), but
holding the calibrated values themselves::

    bkr/geo/materialized/goes19_abi_radf_2km.icechunk    C04, C06..C16 (+ <band>_DQF)
    bkr/geo/materialized/goes19_abi_radf_1km.icechunk    C01, C03, C05
    bkr/geo/materialized/goes19_abi_radf_500m.icechunk   C02

* Dimensions ``t, y, x``; ``t`` is the nominal scan slot (seconds since 1970), shared by
  every band of a scan. Each band is a float32 variable with one chunk per band per scan,
  ``(1, ny, nx)``: a whole disk. Blosc zstd (level ``PLANETARY_DATASETS_ZSTD_CLEVEL``,
  else 7) with bitshuffle, after bit-rounding each band to the mantissa bits in
  :mod:`.keepbits` (recorded as ``bitround_keepbits`` on the variable).
* **One store per satellite, resolution and instrument mode, for the whole archive.** A
  change of the source's chunking or codec does not matter here, and neither does a move of
  the satellite, a change of the grid's size or offset, a change of the band set or of the
  calibration's units: every scan carries what is needed to place it.

  - Per-scan navigation along ``t`` (:data:`NAV_ATTRS`): the projection origin and
    perspective height, the ellipsoid, the sweep axis, the sub-satellite point and the
    satellite's actual position where the source gives it, the grid definition
    (CFAC/LFAC/COFF/LOFF, or ABI's x/y scale factor and offset) and the scan's valid
    shape and offset inside the stored arrays (``valid_ny``/``valid_nx``/``valid_y0``/
    ``valid_x0``).
  - Per-scan coordinates ``x_scan(t, x)`` and ``y_scan(t, y)``: the scan angles of that
    scan's own grid (NaN outside its valid region). The 1-D ``x``/``y`` are the nominal
    grid; **where they differ, ``x_scan``/``y_scan`` are right.** :func:`scan_coordinates`
    and :func:`scan_projection` give one scan's coordinates and CF grid mapping.
  - The stored y/x extent is the largest the satellite ever used (:attr:`MatMission.grid`);
    a smaller scan is padded with NaN.
  - A band missing from a scan (absent, late, or not in that era's band set) is NaN there.

* Timing: ``t`` stays the nominal slot. Every band has ``<band>_time_start`` and
  ``<band>_time_end`` (seconds since 1970, from the source; NaN where the band is
  missing), and the scan has ``time_start``/``time_end`` over its bands. Instruments that
  give line times have ``<band>_line_time(t, y)``: float32 seconds after
  ``<band>_time_start``. :func:`pixel_times` gives a scan's per-line (or, lazily,
  per-pixel) times; the root attribute ``line_time_method`` says how exact they are.

Writes go through Icechunk's fork/merge: the coordinator reserves the scans' rows in one
commit, worker processes decode, bit-round and write each band's chunk into a forked
session, and the coordinator merges the forks and writes the per-scan arrays in a second
commit. A row whose bands all failed is a hole, refilled in place by a later pass.

Run one lane per satellite (and mode); it is the only writer of its stores::

    python -m planetary_datasets.providers.geo.materialized --mission goes19 --live --backfill
    python -m planetary_datasets.providers.geo.materialized --mission goes16 --backfill
"""

from __future__ import annotations

import argparse
import concurrent.futures as cf
import dataclasses
import datetime as dt
import io
import multiprocessing
import os
import resource
import sys
import tempfile
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Iterator
from pathlib import Path
from typing import Any

import numpy as np
from loguru import logger

from planetary_datasets.providers.geo import keepbits as kb
from planetary_datasets.providers.virtualized.geo_res import (
    DAY,
    EPOCH,
    FileInfo,
    Generation,
    from_seconds,
    to_seconds,
    utcnow,
)

__all__ = [
    "STORE_ROOT",
    "BandData",
    "Lane",
    "MatMission",
    "MatStore",
    "get_mission",
    "main",
    "pixel_times",
    "scan_coordinates",
    "scan_projection",
]

STORE_ROOT = "bkr/geo/materialized"
#: Rows per chunk of the 1-D arrays along ``t`` (a month of 10-minute scans).
T_CHUNK = 144 * 30
#: Rows per chunk of the per-scan 2-D arrays (``x_scan``, ``y_scan``, line times): a day.
ROW_CHUNK = 144
#: A day with at least this many scans in every store is taken as done, without a listing.
DAY_DONE_SLOTS = 90
#: Default zstd level when ``PLANETARY_DATASETS_ZSTD_CLEVEL`` is unset: the archive's.
DEFAULT_CLEVEL = 7
#: Rows bit-rounded at a time, to bound the temporaries of a 22000-column disk.
_ROUND_ROWS = 512
#: Seconds from 1970-01-01 to 2000-01-01 12:00:00 (the J2000 epoch the L1b files use).
J2000_UNIX = 946728000.0


# =============================================================================
# Per-scan navigation
# =============================================================================
def _nav(units: str, long_name: str, comment: str = "") -> dict[str, Any]:
    out = {"units": units, "long_name": long_name}
    if comment:
        out["comment"] = comment
    return out


#: Per-scan float64 navigation arrays along ``t``. NaN where the source gives no value.
NAV_ATTRS: dict[str, dict[str, Any]] = {
    "longitude_of_projection_origin": _nav(
        "degrees_east", "longitude of the projection origin of the scan's fixed grid"
    ),
    "latitude_of_projection_origin": _nav(
        "degrees_north", "latitude of the projection origin of the scan's fixed grid"
    ),
    "perspective_point_height": _nav(
        "m", "satellite height above the ellipsoid for the scan's fixed grid"
    ),
    "semi_major_axis": _nav("m", "ellipsoid semi-major axis of the scan's fixed grid"),
    "semi_minor_axis": _nav("m", "ellipsoid semi-minor axis of the scan's fixed grid"),
    "subsatellite_lon": _nav("degrees_east", "sub-satellite point longitude"),
    "subsatellite_lat": _nav("degrees_north", "sub-satellite point latitude"),
    "satellite_actual_lon": _nav(
        "degrees_east", "longitude of the satellite's actual position during the scan"
    ),
    "satellite_actual_lat": _nav(
        "degrees_north", "latitude of the satellite's actual position during the scan"
    ),
    "satellite_actual_distance": _nav(
        "m", "distance of the satellite from the Earth's centre during the scan"
    ),
    "nominal_satellite_distance": _nav(
        "m", "nominal distance of the satellite from the Earth's centre"
    ),
    "cfac": _nav("1", "CGMS column scaling factor (CFAC), as the source gives it"),
    "lfac": _nav("1", "CGMS line scaling factor (LFAC), as the source gives it"),
    "coff": _nav("1", "CGMS column offset (COFF), as the source gives it"),
    "loff": _nav("1", "CGMS line offset (LOFF), as the source gives it"),
    "x_scale_factor": _nav("rad", "fixed-grid x scale factor (x = x_add_offset + i * this)"),
    "x_add_offset": _nav("rad", "fixed-grid x of the first column"),
    "y_scale_factor": _nav("rad", "fixed-grid y scale factor (y = y_add_offset + j * this)"),
    "y_add_offset": _nav("rad", "fixed-grid y of the first row"),
}
#: Per-scan int32 arrays: where the scan's grid sits in the stored arrays.
VALID_ATTRS: dict[str, dict[str, Any]] = {
    "valid_ny": _nav("1", "rows of the scan's own grid"),
    "valid_nx": _nav("1", "columns of the scan's own grid"),
    "valid_y0": _nav("1", "stored row of the scan's first row"),
    "valid_x0": _nav("1", "stored column of the scan's first column"),
    "sweep_angle_axis": {
        "long_name": "sweep angle axis of the scan's fixed grid",
        "flag_values": [0, 1],
        "flag_meanings": "x y",
    },
}
#: The navigation every band of one scan must share to be stored on one grid.
GRID_KEYS = (
    "cfac",
    "lfac",
    "coff",
    "loff",
    "x_scale_factor",
    "x_add_offset",
    "y_scale_factor",
    "y_add_offset",
    "valid_ny",
    "valid_nx",
    "valid_y0",
    "valid_x0",
    "sweep_angle_axis",
)
#: Navigation copied into the grid mapping attributes of a scan.
GRID_MAPPING_KEYS = (
    "longitude_of_projection_origin",
    "latitude_of_projection_origin",
    "perspective_point_height",
    "semi_major_axis",
    "semi_minor_axis",
)
_TIME_UNITS = "seconds since 1970-01-01 00:00:00"


def _same(a: Any, b: Any) -> bool:
    fa, fb = float(a) if a is not None else np.nan, float(b) if b is not None else np.nan
    if np.isnan(fa) and np.isnan(fb):
        return True
    return bool(np.isclose(fa, fb, rtol=1e-9, atol=0))


def grids_match(a: dict[str, Any], b: dict[str, Any]) -> bool:
    """Whether two bands' navigation put them on the same grid."""
    return all(_same(a.get(k), b.get(k)) for k in GRID_KEYS)


def cgms_angles(n: int, off: float, fac: float, first: int = 1) -> np.ndarray:
    """CGMS scan angles in radians: ``(i - OFF) * 2**16 / FAC`` degrees, ``i`` from ``first``."""
    index = np.arange(first, first + n, dtype="f8")
    return np.deg2rad((index - off) * 2.0**16 / fac)


# =============================================================================
# What a worker hands back
# =============================================================================
@dataclasses.dataclass
class BandData:
    """One band of one scan, decoded.

    ``arrays`` maps a variable name (the band, and e.g. ``<band>_DQF``) to its 2-D values
    on the scan's own grid; ``nav`` holds :data:`NAV_ATTRS`/:data:`VALID_ATTRS` values;
    ``x``/``y`` are the scan's scan angles (length ``valid_nx``/``valid_ny``).
    """

    arrays: dict[str, np.ndarray]
    nav: dict[str, float]
    x: np.ndarray
    y: np.ndarray
    time_start: float
    time_end: float
    #: Seconds after ``time_start`` per row of the scan's grid, if the source gives them.
    line_time: np.ndarray | None = None
    scalars: dict[str, float] = dataclasses.field(default_factory=dict)
    #: Rounding facts per variable, for the attrs and the validation.
    notes: dict[str, Any] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass
class BandResult:
    """What the coordinator keeps of one band of one scan after a worker wrote it."""

    band: str
    slot: int
    row: int
    url: str
    error: str | None = None
    nav: dict[str, float] = dataclasses.field(default_factory=dict)
    x: np.ndarray | None = None
    y: np.ndarray | None = None
    time_start: float = float("nan")
    time_end: float = float("nan")
    line_time: np.ndarray | None = None
    scalars: dict[str, float] = dataclasses.field(default_factory=dict)
    seconds: float = 0.0
    cpu_seconds: float = 0.0
    max_rss: int = 0
    fork: Any = None


# =============================================================================
# Missions
# =============================================================================
@dataclasses.dataclass(frozen=True)
class ExtraVar:
    """A per-band companion array on the same grid, e.g. ABI's data quality flags."""

    suffix: str
    dtype: str
    fill: Any
    attrs: dict[str, Any]


class MatMission:
    """One satellite (and instrument mode): listing, decoding and store layout.

    Subclasses set the attributes and implement the listing and :meth:`read`.
    """

    name: str
    store_name: str
    title: str
    platform: str
    instrument: str
    resolutions: dict[str, tuple[str, ...]]
    #: Stored ``(ny, nx)`` per resolution: the largest extent the satellite ever used.
    grid: dict[str, tuple[int, int]]
    #: Where the archive is listed, by scan time. These never split a store.
    spans: tuple[Generation, ...]
    projection_name: str = "imager_projection"
    grace = dt.timedelta(hours=2)
    #: Files per band and scan once complete (Himawari: ten segments).
    files_per_band = 1
    #: Per-band per-scan scalars: name -> attrs; stored as ``<band>_<name>``.
    band_scalars: dict[str, dict[str, Any]] = {}
    #: Whether the source gives line times (``<band>_line_time``).
    line_times = False
    #: How :func:`pixel_times` works out a line's time, for the root attrs.
    line_time_method = "linear in the row between the band's time_start and time_end"
    #: Row order of the scan in time.
    scan_direction = "north_to_south"
    region = "us-east-1"
    bucket = ""

    # -- naming
    def bands(self) -> list[str]:
        """Every band, over all resolutions."""
        return [b for bands in self.resolutions.values() for b in bands]

    def res_of(self, band: str) -> str:
        """The resolution a band belongs to."""
        for res, bands in self.resolutions.items():
            if band in bands:
                return res
        raise KeyError(band)

    def store_prefix(self, res: str, root: str = STORE_ROOT) -> str:
        """The store of a resolution, e.g. ``bkr/geo/materialized/goes19_abi_radf_2km.icechunk``."""
        return f"{root}/{self.store_name}_{res}.icechunk"

    def extra_vars(self, band: str) -> list[ExtraVar]:
        """Companion arrays of a band on its grid (none by default)."""
        return []

    def band_attrs(self, band: str) -> dict[str, Any]:
        """CF attributes of a band variable."""
        raise NotImplementedError

    def keepbits(self, band: str) -> tuple[int, bool]:
        """Bits kept for a band, and whether that is the provisional default."""
        return kb.keepbits_for(self.name, band)

    @property
    def live(self) -> Generation:
        """The newest listing span (open-ended while the satellite is operational)."""
        return self.spans[-1]

    def span_index(self, slot: int) -> int:
        """The listing span a slot falls in, or -1."""
        for i, span in enumerate(self.spans):
            if span.contains_slot(slot):
                return i
        return -1

    # -- the nominal grid (1-D x/y and the grid mapping of a new store)
    def nominal_nav(self, res: str) -> dict[str, float]:
        """The nominal navigation: the 1-D x/y and the grid mapping of a new store."""
        raise NotImplementedError

    def coordinates(self, res: str, nav: dict[str, float]) -> tuple[np.ndarray, np.ndarray]:
        """Scan angles ``(x, y)`` in radians for a scan's own grid."""
        raise NotImplementedError

    def projection_attrs(self, nav: dict[str, float]) -> dict[str, Any]:
        """The CF grid mapping for a scan's navigation."""
        out: dict[str, Any] = {"grid_mapping_name": "geostationary"}
        for key in GRID_MAPPING_KEYS:
            value = nav.get(key)
            if value is not None and np.isfinite(value):
                out[key] = float(value)
        out.setdefault("latitude_of_projection_origin", 0.0)
        out["sweep_angle_axis"] = "xy"[int(nav.get("sweep_angle_axis", 1))]
        return out

    # -- listing
    def source_store(self) -> Any:
        """The (anonymous) object store the archive is listed and read from."""
        from obstore.store import S3Store

        return S3Store(self.bucket, region=self.region, skip_signature=True)

    def url(self, path: str) -> str:
        """A source path as a URL, for the ledger."""
        return f"s3://{self.bucket}/{path}"

    def day_prefixes(self, day: dt.date, span: Generation) -> list[str]:
        """Listing prefixes for one day of a span."""
        raise NotImplementedError

    def hour_prefixes(self, start: dt.datetime, end: dt.datetime, span: Generation) -> list[str]:
        """Listing prefixes for the hours from ``start`` to ``end``."""
        raise NotImplementedError

    def list_files(self, store: Any, prefixes: Iterable[str]) -> list[FileInfo]:
        """Every wanted source file under ``prefixes``, one copy each."""
        raise NotImplementedError

    # -- decoding (in a worker)
    def read(self, store: Any, band: str, files: list[FileInfo], scratch: str) -> BandData:
        """Decode one band of one scan from its files (in a worker process)."""
        raise NotImplementedError


def newest_copies(files: Iterable[FileInfo]) -> list[FileInfo]:
    """One file per ``(band, slot, segment)``: the newest copy of a re-published file."""
    best: dict[tuple[str, int, int], FileInfo] = {}
    for f in files:
        key = (f.band, f.slot, f.segment)
        old = best.get(key)
        if old is None or (f.modified or dt.datetime.min) > (old.modified or dt.datetime.min):
            best[key] = f
    return list(best.values())


# -----------------------------------------------------------------------------
# GOES ABI L1b RadF
# -----------------------------------------------------------------------------
#: The ABI fixed grid per resolution (every GOES-R satellite uses the same).
ABI_GRID = {"500m": 21696, "1km": 10848, "2km": 5424}
ABI_STEP = {"500m": 1.4e-05, "1km": 2.8e-05, "2km": 5.6e-05}
ABI_FIRST = {"500m": -0.151865, "1km": -0.151858, "2km": -0.151844}
#: Per-band calibration scalars from each L1b file, as in the virtual stores.
GOES_BAND_SCALARS = {
    "time": {
        "units": "seconds since 2000-01-01 12:00:00",
        "long_name": "the L1b file's t: mid-point of the band's observation",
    },
    "band_wavelength": {"units": "um", "long_name": "ABI band central wavelength"},
    "kappa0": {"units": "(W m-2 um-1)-1", "long_name": "radiance to reflectance factor"},
    "esun": {"units": "W m-2 um-1", "long_name": "bandpass-weighted solar irradiance"},
    "earth_sun_distance_anomaly_in_AU": {"units": "ua", "long_name": "Earth-Sun distance"},
    "planck_fk1": {"units": "W m-1 sr-1", "long_name": "Planck coefficient fk1"},
    "planck_fk2": {"units": "K", "long_name": "Planck coefficient fk2"},
    "planck_bc1": {"units": "K", "long_name": "Planck band correction offset bc1"},
    "planck_bc2": {"units": "1", "long_name": "Planck band correction scale bc2"},
}


def _h5_scalar(f: Any, name: str) -> float:
    if name not in f or f[name].shape != ():
        return float("nan")
    value = float(f[name][()])
    fill = f[name].attrs.get("_FillValue")
    if fill is not None and value == float(np.ravel(fill)[0]):
        return float("nan")
    return value


def _attr(obj: Any, key: str, default: Any = None) -> Any:
    value = obj.attrs.get(key, default)
    if isinstance(value, bytes | np.bytes_):
        return value.decode()
    if isinstance(value, np.ndarray) and value.size == 1:
        return value.ravel()[0].item()
    return value


class GoesMat(MatMission):
    """GOES-16..19 ABI full disk (ABI-L1b-RadF): spectral radiance and DQF per band."""

    projection_name = "goes_imager_projection"
    grace = dt.timedelta(hours=1)
    band_scalars = GOES_BAND_SCALARS
    line_time_method = (
        "interpolated: ABI gives only each band's start and end (time_bounds). A full disk "
        "is scanned in east-west swaths from north to south, with space and star looks "
        "between them, so a line's time is taken linear in the row between time_start and "
        "time_end; expect errors of up to about a swath's duration (tens of seconds)."
    )

    def __init__(self, sat: int, spans: tuple[Generation, ...]) -> None:
        from planetary_datasets.providers.virtualized import geo_res

        self.sat = sat
        self.name = f"goes{sat}"
        self.bucket = f"noaa-goes{sat}"
        self.store_name = f"goes{sat}_abi_radf"
        self.title = f"GOES-{sat} ABI L1b full-disk radiances (ABI-L1b-RadF), materialised"
        self.platform = f"GOES-{sat}"
        self.instrument = "ABI"
        self.spans = spans
        self.src = geo_res.GoesMission(sat, spans)
        self.resolutions = dict(self.src.resolutions)
        self.grid = {res: (n, n) for res, n in ABI_GRID.items()}

    def extra_vars(self, band: str) -> list[ExtraVar]:
        return [
            ExtraVar(
                "DQF",
                "int8",
                -1,
                {
                    "long_name": f"ABI band {int(band[1:])} data quality flags",
                    "flag_values": [0, 1, 2, 3, 4],
                    "flag_meanings": "good_pixel_qf conditionally_usable_pixel_qf "
                    "out_of_range_pixel_qf no_value_pixel_qf focal_plane_temperature_"
                    "threshold_exceeded_qf",
                    "comment": "as in the L1b file; -1 where the band is missing",
                },
            )
        ]

    def band_attrs(self, band: str) -> dict[str, Any]:
        return {
            "long_name": f"ABI band {int(band[1:])} radiance",
            "standard_name": "toa_outgoing_radiance_per_unit_wavelength",
            "units": "mW m-2 sr-1 (cm-1)-1" if int(band[1:]) >= 7 else "W m-2 sr-1 um-1",
            "comment": "Rad * scale_factor + add_offset from the L1b file, float32; fill "
            "counts are NaN. Brightness temperature and reflectance follow from the "
            "per-scan <band>_planck_* and <band>_kappa0.",
        }

    def nominal_nav(self, res: str) -> dict[str, float]:
        n = ABI_GRID[res]
        return {
            "longitude_of_projection_origin": -75.0 if self.sat in (16, 19) else -137.0,
            "latitude_of_projection_origin": 0.0,
            "perspective_point_height": 35786023.0,
            "semi_major_axis": 6378137.0,
            "semi_minor_axis": 6356752.31414,
            "sweep_angle_axis": 0,
            "x_scale_factor": ABI_STEP[res],
            "x_add_offset": ABI_FIRST[res],
            "y_scale_factor": -ABI_STEP[res],
            "y_add_offset": -ABI_FIRST[res],
            "valid_ny": n,
            "valid_nx": n,
            "valid_y0": 0,
            "valid_x0": 0,
        }

    def coordinates(self, res: str, nav: dict[str, float]) -> tuple[np.ndarray, np.ndarray]:
        # As the L1b file's x/y: int16 index times a float32 scale plus a float32 offset.
        x = np.arange(int(nav["valid_nx"]), dtype="f8") * np.float32(nav["x_scale_factor"])
        y = np.arange(int(nav["valid_ny"]), dtype="f8") * np.float32(nav["y_scale_factor"])
        return x + np.float32(nav["x_add_offset"]), y + np.float32(nav["y_add_offset"])

    def day_prefixes(self, day: dt.date, span: Generation) -> list[str]:
        return self.src.day_prefixes(day, span)

    def hour_prefixes(self, start: dt.datetime, end: dt.datetime, span: Generation) -> list[str]:
        return self.src.hour_prefixes(start, end, span)

    def list_files(self, store: Any, prefixes: Iterable[str]) -> list[FileInfo]:
        return newest_copies(self.src.list_files(store, prefixes))

    def read(self, store: Any, band: str, files: list[FileInfo], scratch: str) -> BandData:
        import h5py

        (info,) = files
        raw = fetch(store, info.path, info.size)
        with h5py.File(io.BytesIO(raw), "r") as f:
            del raw
            rad = f["Rad"]
            fill = int(np.ravel(rad.attrs["_FillValue"])[0])
            scale = np.float32(np.ravel(rad.attrs["scale_factor"])[0])
            offset = np.float32(np.ravel(rad.attrs["add_offset"])[0])
            counts = rad[()]
            values = counts.astype(np.float32)
            values *= scale
            values += offset
            values[counts == fill] = np.nan
            del counts
            dqf = f["DQF"][()].astype("int8", copy=False)
            proj = f["goes_imager_projection"]
            nav: dict[str, float] = {
                k: float(np.ravel(proj.attrs[k])[0])
                for k in (
                    "longitude_of_projection_origin",
                    "latitude_of_projection_origin",
                    "perspective_point_height",
                    "semi_major_axis",
                    "semi_minor_axis",
                )
                if k in proj.attrs
            }
            nav["sweep_angle_axis"] = 0 if _attr(proj, "sweep_angle_axis", "x") == "x" else 1
            for axis in ("x", "y"):
                nav[f"{axis}_scale_factor"] = float(np.ravel(f[axis].attrs["scale_factor"])[0])
                nav[f"{axis}_add_offset"] = float(np.ravel(f[axis].attrs["add_offset"])[0])
            nav["valid_ny"], nav["valid_nx"] = values.shape
            nav["valid_y0"] = nav["valid_x0"] = 0
            nav["subsatellite_lon"] = _h5_scalar(f, "nominal_satellite_subpoint_lon")
            nav["subsatellite_lat"] = _h5_scalar(f, "nominal_satellite_subpoint_lat")
            # GOES L1b gives only the nominal position (no actual one): the nominal
            # height, in km above the ellipsoid, as a distance from the Earth's centre.
            height_km = _h5_scalar(f, "nominal_satellite_height")
            if np.isfinite(height_km) and "semi_major_axis" in nav:
                nav["nominal_satellite_distance"] = height_km * 1000.0 + nav["semi_major_axis"]
            bounds = f["time_bounds"][()]
            scalars = {}
            for name in GOES_BAND_SCALARS:
                scalars[name] = _h5_scalar(f, "t" if name == "time" else name)
        res = self.res_of(band)
        x, y = self.coordinates(res, nav)
        return BandData(
            {band: values, f"{band}_DQF": dqf},
            nav,
            x,
            y,
            float(bounds[0]) + J2000_UNIX,
            float(bounds[1]) + J2000_UNIX,
            scalars=scalars,
        )


#: Large objects are fetched in parts of this size, several at once.
FETCH_PART = 16 << 20
FETCH_THREADS = 8


def fetch(store: Any, path: str, size: int = 0) -> bytes | bytearray:
    """An object's bytes; above two parts, in concurrent ranged GETs.

    One stream from us-east-1 runs at a fraction of the link.
    """
    import obstore

    if size <= 2 * FETCH_PART:
        return bytes(obstore.get(store, path).bytes())
    bounds = [(a, min(size, a + FETCH_PART)) for a in range(0, size, FETCH_PART)]
    out = bytearray(size)

    def part(b: tuple[int, int]) -> None:
        out[b[0] : b[1]] = bytes(obstore.get_range(store, path, start=b[0], end=b[1]))

    with cf.ThreadPoolExecutor(FETCH_THREADS) as pool:
        list(pool.map(part, bounds))
    return out


def _goes(sat: int) -> Callable[[], MatMission]:
    def make() -> MatMission:
        from planetary_datasets.providers.virtualized import geo_res

        # The virtual generations, as listing spans: Reproc vs operational archive.
        return GoesMat(sat, tuple(geo_res.MISSIONS[f"goes{sat}"]().generations))

    return make


#: Mission name -> factory. Later modules add theirs through :data:`_MISSION_MODULES`.
MISSIONS: dict[str, Callable[[], MatMission]] = {f"goes{s}": _goes(s) for s in (16, 17, 18, 19)}
#: Modules whose ``MISSIONS`` are merged in on first use.
_MISSION_MODULES: tuple[str, ...] = ("planetary_datasets.providers.geo.fci",)
_LOADED = False


def missions() -> dict[str, Callable[[], MatMission]]:
    """Every mission, by name."""
    global _LOADED
    if not _LOADED:
        import importlib

        for module in _MISSION_MODULES:
            MISSIONS.update(importlib.import_module(module).MISSIONS)
        _LOADED = True
    return MISSIONS


def get_mission(name: str) -> MatMission:
    """The mission called ``name``."""
    return missions()[name]()


# =============================================================================
# Bit-rounding and placing
# =============================================================================
def bitround_rows(values: np.ndarray, keepbits: int) -> np.ndarray:
    """Bit-round a 2-D float32 array in place, a block of rows at a time.

    Uses :func:`planetary_datasets.common.store.bitround`, whose temporaries are a few
    times its input: in blocks they stay small for a 22000 x 22000 disk.
    """
    from planetary_datasets.common.store import bitround

    for r in range(0, values.shape[0], _ROUND_ROWS):
        values[r : r + _ROUND_ROWS] = bitround(values[r : r + _ROUND_ROWS], keepbits)
    return values


def place(values: np.ndarray, shape: tuple[int, int], y0: int, x0: int, fill: Any) -> np.ndarray:
    """``values`` inside a ``shape`` array of ``fill`` at ``(y0, x0)`` (itself if it fits)."""
    if values.shape == tuple(shape) and y0 == 0 and x0 == 0:
        return values
    ny, nx = values.shape
    if y0 < 0 or x0 < 0 or y0 + ny > shape[0] or x0 + nx > shape[1]:
        raise ValueError(f"a {values.shape} scan at ({y0}, {x0}) does not fit in {shape}")
    out = np.full(shape, fill, dtype=values.dtype)
    out[y0 : y0 + ny, x0 : x0 + nx] = values
    return out


def mask_space(values: np.ndarray, x: np.ndarray, y: np.ndarray, nav: dict[str, float]) -> None:
    """Set the pixels whose line of sight misses the Earth to NaN, in place.

    The same ellipse test as satpy's ``get_geostationary_mask`` (the limb angles of the
    scan's ellipsoid seen from its perspective height), on the scan's own scan angles.
    """
    req = float(nav["semi_major_axis"]) / 1000.0
    rp = float(nav["semi_minor_axis"]) / 1000.0
    h = float(nav["perspective_point_height"]) / 1000.0 + req
    xmax = np.arccos(np.sqrt(1.0 - req**2 / h**2))
    ymax = np.arccos(np.sqrt(1.0 - rp**2 / h**2))
    xr2 = (np.asarray(x, dtype="f8") / xmax) ** 2
    for r in range(0, values.shape[0], _ROUND_ROWS):
        yr2 = (np.asarray(y[r : r + _ROUND_ROWS], dtype="f8") / ymax) ** 2
        off = (xr2[None, :] + yr2[:, None]) > 1.0
        values[r : r + _ROUND_ROWS][off] = np.nan


# =============================================================================
# Workers
# =============================================================================
_W: dict[str, Any] = {}


def _worker_init(mission_name: str, scratch: str) -> None:
    _W["mission"] = get_mission(mission_name)
    _W["store"] = _W["mission"].source_store()
    _W["scratch"] = scratch


def _cpu() -> float:
    r = resource.getrusage(resource.RUSAGE_SELF)
    return r.ru_utime + r.ru_stime


def _max_rss() -> int:
    """Peak resident set of this process, in bytes."""
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(rss if sys.platform == "darwin" else rss * 1024)


def write_band(
    mission: MatMission,
    source: Any,
    fork: Any,
    res: str,
    band: str,
    row: int,
    slot: int,
    files: list[FileInfo],
    scratch: str,
) -> BandResult:
    """Decode one band of one scan, round it and write its chunks into ``fork``."""
    import zarr

    t0 = time.perf_counter()
    c0 = _cpu()
    out = BandResult(band, slot, row, mission.url(files[0].path))
    last: Exception | None = None
    data = None
    for attempt in range(3):
        try:
            data = mission.read(source, band, files, scratch)
            break
        except (KeyError, ValueError, OSError) as exc:
            last = exc
            if not isinstance(exc, OSError):
                break  # a bad or unexpected file: retrying does not help
            time.sleep(2 * (attempt + 1))
        except Exception as exc:  # noqa: BLE001 - network errors are retried
            last = exc
            time.sleep(2 * (attempt + 1))
    if data is None:
        out.error = f"{type(last).__name__}: {last}"
        out.fork = fork
        return out
    shape = mission.grid[res]
    y0, x0 = int(data.nav["valid_y0"]), int(data.nav["valid_x0"])
    root = zarr.open_group(fork.store, mode="r+")
    try:
        for name, values in data.arrays.items():
            if name == band and values.dtype.kind == "f":
                bits, _ = mission.keepbits(band)
                values = bitround_rows(values.astype(np.float32, copy=False), bits)
                fill = np.float32(np.nan)
            else:
                fill = next(e.fill for e in mission.extra_vars(band) if name.endswith(e.suffix))
            arr = root[name]
            arr[row] = place(values, shape, y0, x0, fill)
            data.arrays[name] = None  # type: ignore[assignment]
            del values
    except ValueError as exc:
        out.error = f"{type(exc).__name__}: {exc}"
        out.fork = fork
        return out
    out.nav = data.nav
    out.x, out.y = data.x, data.y
    out.time_start, out.time_end = data.time_start, data.time_end
    out.line_time = data.line_time
    out.scalars = data.scalars
    out.fork = fork
    out.seconds = time.perf_counter() - t0
    out.cpu_seconds = _cpu() - c0
    out.max_rss = _max_rss()
    return out


def _worker_task(fork: Any, res: str, band: str, row: int, slot: int, files: list) -> BandResult:
    return write_band(_W["mission"], _W["store"], fork, res, band, row, slot, files, _W["scratch"])


class Pool:
    """Worker processes (spawned), or this process when ``processes <= 1``."""

    def __init__(self, mission: MatMission, processes: int, scratch: str) -> None:
        self.mission = mission
        self.processes = processes
        self.scratch = scratch
        self._pool: cf.ProcessPoolExecutor | None = None
        self._source = None

    def run(self, tasks: list[tuple]) -> list[BandResult]:
        if self.processes <= 1:
            if self._source is None:
                self._source = self.mission.source_store()
            return [
                write_band(self.mission, self._source, *t[:6], self.scratch)  # type: ignore[misc]
                for t in tasks
            ]
        if self._pool is None:
            self._pool = cf.ProcessPoolExecutor(
                self.processes,
                mp_context=multiprocessing.get_context("spawn"),
                initializer=_worker_init,
                initargs=(self.mission.name, self.scratch),
                max_tasks_per_child=64,
            )
        try:
            futures = [self._pool.submit(_worker_task, *t) for t in tasks]
            return [f.result() for f in futures]
        except cf.process.BrokenProcessPool:
            self.close()
            raise

    def close(self) -> None:
        if self._pool is not None:
            self._pool.shutdown(cancel_futures=True)
            self._pool = None


# =============================================================================
# Stores
# =============================================================================
def _compressor(clevel: int) -> Any:
    from zarr.codecs import BloscCodec

    return BloscCodec(cname="zstd", clevel=clevel, shuffle="bitshuffle")


def open_repo(prefix: str, storage: Any = None) -> Any:
    """Open or create a materialised store (manifests split a day of scans at a time)."""
    import icechunk

    from planetary_datasets.common.store import split_manifests_along
    from planetary_datasets.config import get_config

    storage = storage if storage is not None else get_config().icechunk_storage(prefix)
    config = split_manifests_along("t", 144)
    if icechunk.Repository.exists(storage):
        return icechunk.Repository.open(storage, config=config)
    return icechunk.Repository.create(storage, config=config)


class MatStore:
    """One per-resolution store: reserves rows, merges the workers' forks, commits."""

    def __init__(
        self,
        mission: MatMission,
        res: str,
        repo: Any,
        prefix: str,
        ledger: Path | None = None,
        clevel: int | None = None,
    ) -> None:
        from planetary_datasets.common.codec_level import create_clevel

        self.mission, self.res, self.repo, self.prefix = mission, res, repo, prefix
        self.ledger = ledger
        self.bands = mission.resolutions[res]
        self.clevel = clevel if clevel is not None else create_clevel(DEFAULT_CLEVEL)
        self._rows: dict[int, int] | None = None
        self._present: dict[int, set[str]] = {}

    @property
    def name(self) -> str:
        """The store's name, e.g. ``goes19_abi_radf_2km.icechunk``."""
        return self.prefix.rsplit("/", 1)[-1]

    # -- reading
    def _load(self) -> None:
        import zarr

        self._rows, self._present = {}, {}
        try:
            root = zarr.open_group(self.repo.readonly_session("main").store, mode="r")
            t = root["t"][:]
        except (KeyError, FileNotFoundError, ValueError, zarr.errors.GroupNotFoundError):
            return
        present = np.zeros((len(t), len(self.bands)), bool)
        keys = set(root.array_keys())
        for j, band in enumerate(self.bands):
            if f"{band}_time_start" in keys:
                present[:, j] = np.isfinite(root[f"{band}_time_start"][:])
        for i, s in enumerate(t):
            self._rows.setdefault(int(s), i)
            have = {b for j, b in enumerate(self.bands) if present[i, j]}
            if have:
                self._present.setdefault(int(s), set()).update(have)

    def rows(self) -> dict[int, int]:
        """Slot -> row of every row in the store (holes included)."""
        if self._rows is None:
            self._load()
        return self._rows  # type: ignore[return-value]

    def slots(self) -> set[int]:
        """Slots with at least one band written."""
        self.rows()
        return set(self._present)

    def last_slot(self) -> int | None:
        """The newest slot written."""
        s = self.slots()
        return max(s) if s else None

    def day_count(self, day: dt.date) -> int:
        """Slots of ``day`` with at least one band written."""
        lo = to_seconds(dt.datetime.combine(day, dt.time()))
        return sum(1 for s in self.slots() if lo <= s < lo + 86400)

    # -- creating
    def _create(self, root: Any) -> None:
        m = self.mission
        nav = m.nominal_nav(self.res)
        x, y = m.coordinates(self.res, nav)
        ny, nx = m.grid[self.res]
        if (len(y), len(x)) != (ny, nx):
            x = np.pad(x, (0, nx - len(x)), constant_values=np.nan)
            y = np.pad(y, (0, ny - len(y)), constant_values=np.nan)
        root.attrs.update(
            {
                "title": f"{m.title}, {self.res} bands",
                "satellite": m.name,
                "platform": m.platform,
                "instrument": m.instrument,
                "resolution": self.res,
                "bands": list(self.bands),
                "source": [m.url(s.product) for s in m.spans],
                "source_spans": [
                    {
                        "start": s.start.isoformat(),
                        "end": s.end.isoformat() if s.end else None,
                        "product": s.product,
                    }
                    for s in m.spans
                ],
                "layout": "one variable per band on shared (t, y, x), one chunk per band per "
                "scan (a whole disk); a band missing from a scan is NaN there",
                "navigation": "per scan along t (see the variables' long names); x_scan(t, x) "
                "and y_scan(t, y) are each scan's own scan angles and win over the nominal "
                "x/y where they differ. materialized.scan_coordinates(ds, i) and "
                "materialized.scan_projection(ds, i) give one scan's.",
                "timing": "t is the nominal slot; <band>_time_start/_time_end are the band's "
                "observation start/end; materialized.pixel_times(ds, i, band) gives line times",
                "line_time_method": m.line_time_method,
                "scan_direction": m.scan_direction,
                "compression": f"blosc zstd clevel {self.clevel} bitshuffle; float32 bands "
                "bit-rounded per band (bitround_keepbits)",
                "t_sorted": "appends are not ordered along t; sort before relying on it",
            }
        )
        t = root.create_array(
            "t", shape=(0,), chunks=(T_CHUNK,), dtype="int64", dimension_names=("t",), fill_value=0
        )
        t.attrs.update(
            {
                "units": _TIME_UNITS,
                "calendar": "proleptic_gregorian",
                "standard_name": "time",
                "long_name": "nominal scan start, shared by every band of the scan",
            }
        )
        for name, values in (("x", x), ("y", y)):
            arr = root.create_array(
                name, shape=values.shape, dtype="float64", dimension_names=(name,)
            )
            arr[:] = values
            arr.attrs.update(
                {
                    "units": "rad",
                    "standard_name": f"projection_{name}_coordinate",
                    "axis": name.upper(),
                    "long_name": f"nominal scan angle ({name})",
                    "comment": f"the nominal grid; each scan's own is {name}_scan(t, {name}), "
                    "which wins where they differ",
                }
            )
        proj = root.create_array(m.projection_name, shape=(), dtype="int32", fill_value=0)
        proj.attrs.update(m.projection_attrs(nav) | {"comment": "the nominal grid mapping"})
        comp = _compressor(self.clevel)

        def series(name: str, dtype: str, fill: Any, attrs: dict[str, Any]) -> None:
            arr = root.create_array(
                name,
                shape=(0,),
                chunks=(T_CHUNK,),
                dtype=dtype,
                dimension_names=("t",),
                fill_value=fill,
                compressors=comp,
            )
            arr.attrs.update(attrs)

        def rows2d(name: str, dim: str, n: int, dtype: str, attrs: dict[str, Any]) -> None:
            arr = root.create_array(
                name,
                shape=(0, n),
                chunks=(ROW_CHUNK, n),
                dtype=dtype,
                dimension_names=("t", dim),
                fill_value=np.nan,
                compressors=comp,
            )
            arr.attrs.update(attrs)

        for name, attrs in NAV_ATTRS.items():
            series(name, "float64", np.nan, attrs | {"comment": "per scan"})
        for name, attrs in VALID_ATTRS.items():
            series(name, "int32", -1, attrs | {"comment": "per scan; -1 where unknown"})
        series("source_span", "int16", -1, {"long_name": "index into source_spans"})
        for name, long in (("time_start", "earliest"), ("time_end", "latest")):
            series(
                name,
                "float64",
                np.nan,
                {"units": _TIME_UNITS, "long_name": f"{long} observation {name[5:]} of any band"},
            )
        rows2d(
            "x_scan", "x", nx, "float64", {"units": "rad", "long_name": "the scan's own x angles"}
        )
        rows2d(
            "y_scan", "y", ny, "float64", {"units": "rad", "long_name": "the scan's own y angles"}
        )
        for band in self.bands:
            self._create_band(root, band)

    def _create_band(self, root: Any, band: str) -> None:
        m = self.mission
        ny, nx = m.grid[self.res]
        comp = _compressor(self.clevel)
        bits, provisional = m.keepbits(band)
        arr = root.create_array(
            band,
            shape=(0, ny, nx),
            chunks=(1, ny, nx),
            dtype="float32",
            fill_value=np.nan,
            compressors=comp,
            dimension_names=("t", "y", "x"),
        )
        arr.attrs.update(
            m.band_attrs(band)
            | {
                "grid_mapping": m.projection_name,
                "bitround_keepbits": bits,
                "bitround_provisional": provisional,
            }
        )
        for extra in m.extra_vars(band):
            e = root.create_array(
                f"{band}_{extra.suffix}",
                shape=(0, ny, nx),
                chunks=(1, ny, nx),
                dtype=extra.dtype,
                fill_value=extra.fill,
                compressors=comp,
                dimension_names=("t", "y", "x"),
            )
            e.attrs.update(
                extra.attrs | {"_FillValue": extra.fill, "grid_mapping": m.projection_name}
            )
        for name, long in (("time_start", "start"), ("time_end", "end")):
            s = root.create_array(
                f"{band}_{name}",
                shape=(0,),
                chunks=(T_CHUNK,),
                dtype="float64",
                dimension_names=("t",),
                fill_value=np.nan,
                compressors=comp,
            )
            s.attrs.update(
                {"units": _TIME_UNITS, "long_name": f"{band} observation {long} (from the source)"}
            )
        for key, attrs in m.band_scalars.items():
            s = root.create_array(
                f"{band}_{key}",
                shape=(0,),
                chunks=(T_CHUNK,),
                dtype="float64",
                dimension_names=("t",),
                fill_value=np.nan,
                compressors=comp,
            )
            s.attrs.update(attrs)
        if m.line_times:
            lt = root.create_array(
                f"{band}_line_time",
                shape=(0, ny),
                chunks=(ROW_CHUNK, ny),
                dtype="float32",
                dimension_names=("t", "y"),
                fill_value=np.nan,
                compressors=comp,
            )
            lt.attrs.update(
                {
                    "units": "s",
                    "long_name": f"{band} observation time of each row, after {band}_time_start",
                    "comment": m.line_time_method,
                }
            )

    # -- writing
    def reserve(self, slots: list[int]) -> dict[int, int]:
        """Rows for ``slots`` (new rows appended, holes reused), committed. Slot -> row."""
        import zarr

        rows = self.rows()
        todo = [s for s in slots if s not in rows]
        out = {s: rows[s] for s in slots if s in rows}
        session = self.repo.writable_session("main")
        try:
            root = zarr.open_group(session.store, mode="r+")
            root["t"]
        except (KeyError, FileNotFoundError, zarr.errors.GroupNotFoundError):
            root = zarr.open_group(session.store, mode="a")
            self._create(root)
        members = set(root.array_keys())
        for band in self.bands:  # a band new to this resolution's band set
            if band not in members:
                self._create_band(root, band)
        n0 = root["t"].shape[0]
        n = n0 + len(todo)
        for name in root.array_keys():
            arr = root[name]
            dims = arr.metadata.dimension_names or ()
            if dims and dims[0] == "t" and arr.shape[0] != n:
                arr.resize((n, *arr.shape[1:]))
        if todo:
            root["t"][n0:] = np.asarray(todo, dtype="int64")
        if session.has_uncommitted_changes:
            session.commit(f"{self.name}: reserve {len(todo)} row(s)")
        for i, s in enumerate(todo):
            rows[s] = n0 + i
            out[s] = n0 + i
        return out

    def finish(self, results: list[BandResult]) -> int:
        """Merge the workers' forks and write the per-scan arrays. Returns scans written."""
        import zarr

        by_slot: dict[int, list[BandResult]] = defaultdict(list)
        for r in results:
            by_slot[r.slot].append(r)
        keep: list[BandResult] = []
        for slot, rs in by_slot.items():
            ok = [r for r in rs if r.error is None]
            for r in rs:
                if r.error is not None:
                    self._log(slot, r.band, r.url, r.error)
            if not ok:
                continue
            # The grid most of the scan's bands share is the scan's.
            ref = Counter(
                tuple(float(r.nav.get(k, np.nan)) for k in GRID_KEYS) for r in ok
            ).most_common(1)[0][0]
            ref_nav = dict(zip(GRID_KEYS, ref))
            for r in ok:
                if grids_match(r.nav, ref_nav):
                    keep.append(r)
                else:
                    self._log(slot, r.band, r.url, f"grid {r.nav} differs from the scan's")
        session = self.repo.writable_session("main")
        if keep:
            session.merge(*[r.fork for r in keep])
        root = zarr.open_group(session.store, mode="r+")
        scans: dict[int, list[BandResult]] = defaultdict(list)
        for r in keep:
            scans[r.row].append(r)
        if scans:
            self._write_rows(root, scans)
            session.commit(
                f"{self.name}: {len(scans)} scan(s), {len(keep)} band(s), "
                f"{from_seconds(min(r.slot for r in keep))} .. "
                f"{from_seconds(max(r.slot for r in keep))}"
            )
        for r in keep:
            self._present.setdefault(r.slot, set()).add(r.band)
        return len(scans)

    def _write_rows(self, root: Any, scans: dict[int, list[BandResult]]) -> None:
        rows = sorted(scans)
        m = self.mission
        ny, nx = m.grid[self.res]

        def put(name: str, values: list[Any], dtype: str = "float64") -> None:
            arr = root[name]
            arr.set_orthogonal_selection((rows,), np.asarray(values, dtype=dtype))

        def current(name: str) -> np.ndarray:
            return root[name].get_orthogonal_selection((rows,))

        first = {row: scans[row][0] for row in rows}
        for name in NAV_ATTRS:
            put(name, [first[r].nav.get(name, np.nan) for r in rows])
        for name in VALID_ATTRS:
            put(name, [int(first[r].nav.get(name, -1)) for r in rows], "int32")
        put("source_span", [m.span_index(first[r].slot) for r in rows], "int16")
        xs = np.full((len(rows), nx), np.nan)
        ys = np.full((len(rows), ny), np.nan)
        for i, r in enumerate(rows):
            b = first[r]
            y0, x0 = int(b.nav["valid_y0"]), int(b.nav["valid_x0"])
            xs[i, x0 : x0 + len(b.x)] = b.x
            ys[i, y0 : y0 + len(b.y)] = b.y
        root["x_scan"].set_orthogonal_selection((rows, slice(None)), xs)
        root["y_scan"].set_orthogonal_selection((rows, slice(None)), ys)
        # Bands: fill the ones written now, keep the others (a refilled hole keeps none).
        starts, ends = current("time_start"), current("time_end")
        for band in self.bands:
            got = {r: b for r in rows for b in scans[r] if b.band == band}
            if not got:
                continue
            sub = [r for r in rows if r in got]
            idx = (sub,)
            root[f"{band}_time_start"].set_orthogonal_selection(
                idx, np.asarray([got[r].time_start for r in sub])
            )
            root[f"{band}_time_end"].set_orthogonal_selection(
                idx, np.asarray([got[r].time_end for r in sub])
            )
            for key in m.band_scalars:
                root[f"{band}_{key}"].set_orthogonal_selection(
                    idx, np.asarray([got[r].scalars.get(key, np.nan) for r in sub])
                )
            if m.line_times:
                lt = np.full((len(sub), ny), np.nan, dtype="float32")
                for i, r in enumerate(sub):
                    b = got[r]
                    if b.line_time is not None:
                        y0 = int(b.nav["valid_y0"])
                        lt[i, y0 : y0 + len(b.line_time)] = b.line_time
                root[f"{band}_line_time"].set_orthogonal_selection((sub, slice(None)), lt)
        for i, r in enumerate(rows):
            ts = [b.time_start for b in scans[r]] + [starts[i]]
            te = [b.time_end for b in scans[r]] + [ends[i]]
            starts[i] = np.nanmin(ts) if np.isfinite(ts).any() else np.nan
            ends[i] = np.nanmax(te) if np.isfinite(te).any() else np.nan
        put("time_start", list(starts))
        put("time_end", list(ends))
        # The grid mapping holds the newest scan's position.
        newest = max(rows, key=lambda r: first[r].slot)
        proj = root[m.projection_name]
        current_slot = proj.attrs.get("position_slot")
        if current_slot is None or int(current_slot) <= first[newest].slot:
            proj.attrs.update(
                m.projection_attrs(first[newest].nav)
                | {
                    "position_slot": int(first[newest].slot),
                    "position_of_scan": from_seconds(first[newest].slot).isoformat(),
                    "comment": "the newest scan's grid mapping; every scan's own is "
                    "materialized.scan_projection(ds, i)",
                }
            )

    def _log(self, slot: int, band: str, url: str, reason: str) -> None:
        logger.warning(f"{self.name}: {from_seconds(slot)} {band} skipped: {reason}")
        if self.ledger is not None:
            self.ledger.parent.mkdir(parents=True, exist_ok=True)
            with self.ledger.open("a") as fh:
                fh.write(f"{from_seconds(slot).isoformat()}\t{band}\t{url}\t{reason}\n")


# =============================================================================
# The lane
# =============================================================================
class Lane:
    """The single writer of a mission's per-resolution stores: live head and history."""

    def __init__(
        self,
        mission: MatMission,
        *,
        processes: int,
        scratch: str,
        root: str = STORE_ROOT,
        storage_for: Callable[[str], Any] | None = None,
        ledger_dir: Path | None = None,
        batch_scans: int = 6,
        resolutions: Iterable[str] | None = None,
        max_scans_per_day: int | None = None,
    ) -> None:
        self.mission = mission
        self.source = mission.source_store()
        self.pool = Pool(mission, processes, scratch)
        self.root = root
        self.storage_for = storage_for
        self.ledger_dir = ledger_dir
        self.batch_scans = max(1, batch_scans)
        self.resolutions = list(resolutions or mission.resolutions)
        self.max_scans_per_day = max_scans_per_day
        self._stores: dict[str, MatStore] = {}
        self.stats: list[BandResult] = []

    def store(self, res: str) -> MatStore:
        """The store of a resolution, opened (or created) once."""
        if res not in self._stores:
            prefix = self.mission.store_prefix(res, self.root)
            storage = self.storage_for(prefix) if self.storage_for else None
            ledger = None
            if self.ledger_dir is not None:
                ledger = self.ledger_dir / f"{prefix.rsplit('/', 1)[-1]}.skipped.tsv"
            self._stores[res] = MatStore(
                self.mission, res, open_repo(prefix, storage), prefix, ledger
            )
        return self._stores[res]

    def write(self, files: list[FileInfo], *, ready_before: int | None = None) -> dict[str, int]:
        """Write the scans in ``files`` (a batch of slots at a time). Returns scans per res."""
        groups: dict[str, dict[int, dict[str, list[FileInfo]]]] = defaultdict(
            lambda: defaultdict(lambda: defaultdict(list))
        )
        for f in files:
            res = self.mission.res_of(f.band)
            if res in self.resolutions:
                groups[res][f.slot][f.band].append(f)
        todo: dict[str, dict[int, dict[str, list[FileInfo]]]] = {}
        for res, scans in groups.items():
            st = self.store(res)
            have = st.slots()
            scans = {s: b for s, b in scans.items() if s not in have}
            if ready_before is not None:
                scans = self._ready(scans, res, ready_before)
            if scans:
                todo[res] = scans
        out: dict[str, int] = defaultdict(int)
        slots = sorted({s for scans in todo.values() for s in scans})
        if self.max_scans_per_day is not None:
            slots = slots[: self.max_scans_per_day]
        for k in range(0, len(slots), self.batch_scans):
            batch = slots[k : k + self.batch_scans]
            for res, n in self._write_batch(todo, batch).items():
                out[res] += n
        return dict(out)

    def _write_batch(
        self, todo: dict[str, dict[int, dict[str, list[FileInfo]]]], batch: list[int]
    ) -> dict[str, int]:
        t0 = time.perf_counter()
        tasks: list[tuple] = []
        owners: list[str] = []
        sessions = {}
        for res, scans in todo.items():
            mine = [s for s in batch if s in scans]
            if not mine:
                continue
            st = self.store(res)
            rows = st.reserve(mine)
            session = st.repo.writable_session("main")
            sessions[res] = session
            # Band-major, so workers running at once take different scans (and their
            # downloads, where a scan is one product shared by its bands).
            for band in self.mission.resolutions[res]:
                for s in mine:
                    fs = sorted(scans[s].get(band, []), key=lambda f: f.segment)
                    if fs:
                        tasks.append((session.fork(), res, band, rows[s], s, fs))
                        owners.append(res)
        if not tasks:
            return {}
        results = self.pool.run(tasks)
        self.stats.extend(results)
        out = {}
        for res in sessions:
            mine = [r for r, o in zip(results, owners) if o == res]
            out[res] = self.store(res).finish(mine)
        n_ok = sum(r.error is None for r in results)
        dt_s = time.perf_counter() - t0
        logger.info(
            f"{self.mission.store_name}: {out} scan(s), {n_ok}/{len(results)} band(s) "
            f"{from_seconds(batch[0])} .. {from_seconds(batch[-1])} in {dt_s:.0f}s "
            f"({dt_s / max(1, len(batch)):.1f}s/scan)"
        )
        return out

    def _ready(
        self, scans: dict[int, dict[str, list[FileInfo]]], res: str, now_s: int
    ) -> dict[int, dict[str, list[FileInfo]]]:
        """Live: the scans ready to write.

        A scan is ready once every band (every file) is listed, or once it is ``grace``
        old; nothing after the first scan still arriving is written.
        """
        need = len(self.mission.resolutions[res]) * self.mission.files_per_band
        grace = int(self.mission.grace.total_seconds())
        out = {}
        for s in sorted(scans):
            n = sum(len(v) for v in scans[s].values())
            if n < need and now_s - s < grace:
                break
            out[s] = scans[s]
        return out

    def _list(self, span: Generation, prefixes: list[str]) -> list[FileInfo]:
        return [
            f for f in self.mission.list_files(self.source, prefixes) if span.contains_slot(f.slot)
        ]

    # -- live head
    def live_pass(self, now: dt.datetime, head_days: float, lookback_hours: float) -> int:
        """List and write the live head up to ``now``. Returns the scans written."""
        span = self.mission.live
        if span.end is not None:
            return 0
        lasts = [self.store(res).last_slot() for res in self.resolutions]
        known = [s for s in lasts if s is not None]
        floor = now - dt.timedelta(hours=lookback_hours)
        if len(known) < len(lasts):
            start = now - dt.timedelta(days=head_days)
        else:
            start = max(from_seconds(min(known)), floor)
        start = max(start, span.start)
        total = 0
        while start <= now:
            end = min(start + DAY, now)
            files = self._list(span, self.mission.hour_prefixes(start, end, span))
            total += sum(self.write(files, ready_before=to_seconds(now)).values())
            start = end + dt.timedelta(seconds=1)
        return total

    # -- history
    def backfill_days(
        self,
        newest_first: bool,
        head_start: dt.datetime | None,
        days: list[dt.date] | None = None,
    ) -> Iterator[tuple[Generation, dt.date]]:
        """Every ``(span, day)`` of the history, optionally only ``days``."""
        today = utcnow().date() + DAY
        for span in self.mission.spans:
            until = today
            if span is self.mission.live and span.end is None and head_start is not None:
                until = head_start.date() + DAY
            span_days = span.days(until)
            if days is not None:
                span_days = [d for d in span_days if d in set(days)]
            if newest_first:
                span_days.reverse()
            for d in span_days:
                yield span, d

    def backfill_day(self, span: Generation, day: dt.date) -> int:
        """Write one day of history, unless every store has it. Returns scans written."""
        stores = [self.store(res) for res in self.resolutions]
        if all(s.day_count(day) >= DAY_DONE_SLOTS for s in stores):
            return 0
        files = self._list(span, self.mission.day_prefixes(day, span))
        lo = to_seconds(dt.datetime.combine(day, dt.time()))
        files = [f for f in files if lo <= f.slot < lo + 86400]
        return sum(self.write(files).values())

    def head_start(self) -> dt.datetime | None:
        """Where the live head began: the history does not pass it."""
        firsts = []
        live = self.mission.live
        for res in self.resolutions:
            s = [x for x in self.store(res).slots() if live.contains_slot(x)]
            if s:
                firsts.append(from_seconds(min(s)))
        return min(firsts) if firsts else None

    def close(self) -> None:
        """Stop the worker processes."""
        self.pool.close()


# =============================================================================
# Reading helpers
# =============================================================================
def _row(ds: Any, name: str, index: int) -> Any:
    return ds[name].isel(t=index).values


def scan_projection(ds: Any, index: int) -> dict[str, Any]:
    """The CF grid mapping of scan ``index`` of an opened materialised store.

    For ``pyproj.CRS.from_cf(scan_projection(ds, i))`` or a pyresample area. The grid
    mapping variable holds the newest scan's; this returns scan ``index``'s own.
    """
    name = next(v for v in ds.variables if "grid_mapping_name" in ds[v].attrs)
    attrs = {
        k: v
        for k, v in ds[name].attrs.items()
        if k not in ("comment", "position_slot", "position_of_scan")
    }
    for key in GRID_MAPPING_KEYS:
        if key in ds.variables:
            value = float(_row(ds, key, index))
            if np.isfinite(value):
                attrs[key] = value
    if "sweep_angle_axis" in ds.variables:
        code = int(_row(ds, "sweep_angle_axis", index))
        if code in (0, 1):
            attrs["sweep_angle_axis"] = "xy"[code]
    return attrs


def scan_coordinates(ds: Any, index: int) -> dict[str, Any]:
    """Scan ``index``'s own coordinates and grid mapping.

    Returns:
        ``{"x": DataArray(x), "y": DataArray(y), "projection": CF attrs, "valid":
        (y0, x0, ny, nx)}``. ``x``/``y`` are scan angles in radians on the stored grid
        (NaN outside the scan's valid region); multiply by ``perspective_point_height``
        for the geostationary projection's metres.
    """
    import xarray as xr

    x = xr.DataArray(_row(ds, "x_scan", index), dims=("x",), attrs={"units": "rad"})
    y = xr.DataArray(_row(ds, "y_scan", index), dims=("y",), attrs={"units": "rad"})
    if not np.isfinite(x.values).any():  # a scan written without them: the nominal grid
        x, y = ds["x"].reset_coords(drop=True), ds["y"].reset_coords(drop=True)
    valid = tuple(int(_row(ds, k, index)) for k in ("valid_y0", "valid_x0", "valid_ny", "valid_nx"))
    return {"x": x, "y": y, "projection": scan_projection(ds, index), "valid": valid}


def pixel_times(ds: Any, index: int, band: str, per_pixel: bool = False) -> Any:
    """Observation times of scan ``index``'s rows for ``band``.

    Accuracy depends on the instrument (the store's ``line_time_method`` attribute):

    * SEVIRI and Himawari HSD: from the source's own line times (exact per line, or
      interpolated between the HSD observation-time table's entries).
    * FCI: from the per-swath/chunk times of the L1c files.
    * ABI and AMI: linear in the row between the band's start and end; ABI scans
      east-west swaths north to south, so a line's time is good to about one swath.

    Args:
        ds: The store opened with xarray (``decode_times=False`` not needed).
        index: Position along ``t``.
        band: Band variable name.
        per_pixel: Broadcast lazily (dask) to ``(y, x)``.

    Returns:
        A ``datetime64[ns]`` DataArray over ``y`` (or ``(y, x)``), NaT outside the scan.
    """
    import xarray as xr

    def seconds(name: str) -> float:
        v = ds[name].isel(t=index).values
        if np.issubdtype(np.asarray(v).dtype, np.datetime64):
            return float((v - np.datetime64("1970-01-01T00:00:00", "ns")) / np.timedelta64(1, "s"))
        return float(v)

    start = seconds(f"{band}_time_start")
    end = seconds(f"{band}_time_end")
    ny = ds.sizes["y"]
    line = None
    if f"{band}_line_time" in ds.variables:
        line = np.asarray(ds[f"{band}_line_time"].isel(t=index).values, dtype="f8")
        if not np.isfinite(line).any():
            line = None
    if line is None:
        y0, n = int(_row(ds, "valid_y0", index)), int(_row(ds, "valid_ny", index))
        line = np.full(ny, np.nan)
        if n > 0 and np.isfinite(start) and np.isfinite(end):
            frac = (np.arange(n) + 0.5) / n
            if ds.attrs.get("scan_direction") == "south_to_north":
                frac = frac[::-1]
            line[y0 : y0 + n] = frac * (end - start)
    secs = start + line
    ok = np.isfinite(secs)
    times = np.full(ny, np.datetime64("NaT", "ns"))
    times[ok] = (EPOCH + (secs[ok] * 1e9).astype("int64").astype("timedelta64[ns]")).astype(
        "datetime64[ns]"
    )
    out = xr.DataArray(times, dims=("y",), name=f"{band}_pixel_time")
    if per_pixel:
        import dask.array as da

        out = xr.DataArray(
            da.broadcast_to(da.from_array(times[:, None]), (ny, ds.sizes["x"])),
            dims=("y", "x"),
            name=f"{band}_pixel_time",
        )
    return out


# =============================================================================
# CLI
# =============================================================================
def run(args: argparse.Namespace) -> int:
    """Run a lane: live passes and/or history, until done (exit 3) or forever."""
    mission = get_mission(args.mission)
    storage_for = None
    if args.local_root:
        import icechunk

        def storage_for(prefix: str) -> Any:
            return icechunk.local_filesystem_storage(
                str(Path(args.local_root) / prefix.rsplit("/", 1)[-1])
            )

    days = [dt.date.fromisoformat(d) for d in args.days] if args.days else None
    lane = Lane(
        mission,
        processes=args.processes,
        scratch=args.scratch,
        root=args.root,
        storage_for=storage_for,
        ledger_dir=Path(args.ledger_dir),
        batch_scans=args.batch_scans,
        resolutions=args.resolutions,
        max_scans_per_day=args.max_scans_per_day,
    )
    try:
        while True:
            did = 0
            if args.live:
                did += lane.live_pass(utcnow(), args.head_days, args.lookback_hours)
            if args.backfill:
                deadline = time.monotonic() + args.backfill_minutes * 60
                hs = lane.head_start() if args.live else None
                for span, day in lane.backfill_days(args.live, hs, days):
                    if time.monotonic() > deadline:
                        break
                    n = lane.backfill_day(span, day)
                    if n:
                        logger.info(f"{mission.name} {day}: {n} scan(s)")
                        did += n
                else:
                    if not args.live:
                        logger.info(f"{mission.name}: history complete")
                        return 3
            if args.once:
                return 0
            if not did:
                time.sleep(args.poll_seconds)
    finally:
        lane.close()
        if lane.stats:
            ok = [r for r in lane.stats if r.error is None]
            if ok:
                logger.info(
                    f"{len(ok)} band(s): {np.mean([r.seconds for r in ok]):.1f}s mean wall, "
                    f"{np.mean([r.cpu_seconds for r in ok]):.1f}s mean CPU, worker peak RSS "
                    f"{max(r.max_rss for r in ok) / 2**30:.2f} GiB"
                )


def main(argv: list[str] | None = None) -> int:
    """The lane's command line; see the module docstring."""
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--mission", required=True, choices=sorted(missions()))
    p.add_argument("--live", action="store_true", help="keep the live head current")
    p.add_argument("--backfill", action="store_true", help="fill the history")
    p.add_argument("--days", nargs="*", help="only these days (YYYY-MM-DD) of the history")
    p.add_argument("--resolutions", nargs="*", help="only these resolutions, e.g. 2km")
    p.add_argument("--max-scans-per-day", type=int, help="validation: stop after N scans a day")
    p.add_argument("--head-days", type=float, default=1.0)
    p.add_argument("--lookback-hours", type=float, default=48.0)
    p.add_argument("--backfill-minutes", type=float, default=20.0)
    p.add_argument("--poll-seconds", type=float, default=120.0)
    p.add_argument("--processes", type=int, default=int(os.environ.get("GEO_MAT_PROCESSES", 4)))
    p.add_argument("--batch-scans", type=int, default=6, help="scans per commit")
    p.add_argument(
        "--scratch",
        default=os.environ.get("GEO_MAT_SCRATCH", str(Path(tempfile.gettempdir()) / "geo_mat")),
    )
    p.add_argument("--root", default=STORE_ROOT)
    p.add_argument("--local-root", help="write the stores under this local directory")
    p.add_argument("--ledger-dir", default=str(Path.home() / "backfill-logs" / "geo_materialized"))
    p.add_argument("--once", action="store_true", help="one pass, then exit")
    args = p.parse_args(argv)
    if not (args.live or args.backfill):
        p.error("give --live and/or --backfill")
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
