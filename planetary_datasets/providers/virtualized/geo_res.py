"""Per-resolution virtual stores for geostationary full-disk scans.

One Icechunk store per satellite, per resolution and per generation, with every band of
that resolution a variable on the shared ``(t, y, x)`` dimensions::

    bkr/geo/virtualized/goes19_abi_radf_2km.icechunk     C04, C06..C16 (+ <band>_DQF)
    bkr/geo/virtualized/goes19_abi_radf_1km.icechunk     C01, C03, C05
    bkr/geo/virtualized/goes19_abi_radf_500m.icechunk    C02
    bkr/geo/virtualized/gk2a_ami_fd_2km.icechunk         nr013 ... wv073
    bkr/geo/virtualized/himawari9_ahi_fldk_hsd_2km.icechunk   B05 ... B16
    bkr/geo/virtualized/himawari8_ahi_fldk_hsd_2km_2019-12-09.icechunk   (retired)

``t`` is the scan's nominal start (the slot), shared by every band of a scan. A band
missing from a scan has no reference there and reads as its fill value (NaN once decoded).
Each band keeps its own calibration attributes, and its own observation time and
per-scan calibration scalars as ``<band>_<name>`` variables along ``t``.

The references come from the source files' own chunk indexes (:mod:`h5_refs`), with no
VirtualiZarr in the loop: one file costs one head read and one batch of concurrent reads
per index level. A file whose layout cannot be referenced by the band's array (an
uncompressed GK-2A file, a GOES file with the other codec) is read and written as native
chunks instead (``materialise``), so no scan is dropped for its encoding.

Each scan's own position and projection (projection origin, perspective height, the
satellite's sub-point and distance as the files give them) are 1-D arrays along ``t``
(``Mission.orbit_attrs``), so a satellite move stays in one store. The grid mapping
variable holds the newest scan's position; :func:`scan_projection` gives any scan's own.

A change that the shared arrays cannot absorb -- a different grid, chunk shape or codec
chain, or the reprocessed against the operational archive -- belongs in a new generation:
each mission lists its generations by date, and each is its own set of stores
(``<name>_<res>_<generation>.icechunk``). A file that does not match its generation's
grid is not written; it is logged to the lane's ledger.

Appends are not ordered: the live head is written first, history after it, so a live
generation's stores are not sorted along ``t`` (sorting is a separate, manual step).

Run one lane per satellite; it is the only writer of its stores::

    python -m planetary_datasets.providers.virtualized.geo_res --mission goes19 --live --backfill
    python -m planetary_datasets.providers.virtualized.geo_res --mission goes16 --backfill
    python -m planetary_datasets.providers.virtualized.geo_res --mission himawari8 --backfill
"""

from __future__ import annotations

import argparse
import concurrent.futures as cf
import dataclasses
import datetime as dt
import json
import multiprocessing
import os
import re
import sys
import tempfile
import time
from collections import defaultdict
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import Any

import numpy as np
from loguru import logger

STORE_ROOT = "bkr/geo/virtualized"
EPOCH = np.datetime64("1970-01-01T00:00:00", "s")
DAY = dt.timedelta(days=1)
#: Rows per chunk of the 1-D arrays along ``t`` (a month of 10-minute scans).
T_CHUNK = 144 * 30
#: A day with at least this many slots in the store is taken as done, without a listing.
DAY_DONE_SLOTS = 90
#: Files in one commit whose codec differs from their array's are written natively; more
#: than this means the generation table is wrong, and the batch is refused instead.
MAX_RECODED = 4
#: Files a worker opens at once; the index reads are latency-bound.
DEFAULT_THREADS = 6


def utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


def to_seconds(when: dt.datetime) -> int:
    return int((np.datetime64(when, "s") - EPOCH).astype("int64"))


def from_seconds(seconds: int) -> dt.datetime:
    return (EPOCH + np.timedelta64(int(seconds), "s")).astype(dt.datetime)


# =============================================================================
# What the workers hand back
# =============================================================================
@dataclasses.dataclass(frozen=True)
class FileInfo:
    """One listed source file: one band of one scan (one segment, for Himawari)."""

    band: str
    slot: int  # nominal scan start, seconds since 1970
    path: str
    size: int
    modified: dt.datetime | None = None
    segment: int = 0


@dataclasses.dataclass
class VirtualVar:
    """References for one 2-D variable of one scan, in C order of its chunk grid."""

    layout: dict[str, Any]  # dtype, shape, chunks, filters (see h5_refs.signature)
    attrs: dict[str, Any]
    locations: list[str]
    offsets: np.ndarray
    lengths: np.ndarray
    fill: Any = None
    #: A .npy written by the worker: the variable is written as native chunks instead.
    materialised: str | None = None
    #: The variable's name in the source file (for reading it whole).
    source: str = ""


@dataclasses.dataclass
class Parsed:
    """One band of one scan, ready to write."""

    band: str
    slot: int
    url: str
    modified: dt.datetime | None
    virtual: dict[str, VirtualVar] = dataclasses.field(default_factory=dict)
    scalars: dict[str, float] = dataclasses.field(default_factory=dict)
    scalar_attrs: dict[str, dict[str, Any]] = dataclasses.field(default_factory=dict)
    #: The file's navigation; ``Mission.grid_of`` of it must match the store's.
    navigation: dict[str, Any] = dataclasses.field(default_factory=dict)
    #: The scan's position and projection (``Mission.orbit_attrs``), one value per name.
    orbit: dict[str, float] = dataclasses.field(default_factory=dict)
    error: str | None = None


class GenerationMismatch(Exception):
    """A file does not belong in the generation's stores (grid, scaling or navigation)."""


def _clean(value: Any) -> Any:
    if isinstance(value, bytes):
        return value.decode(errors="replace")
    if isinstance(value, np.ndarray):
        value = value.tolist()
        if isinstance(value, list) and len(value) == 1:
            return _clean(value[0])
        return [_clean(v) for v in value]
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, float) and not np.isfinite(value):
        return None
    return value


_DROP_ATTRS = {
    "_FillValue",
    "DIMENSION_LIST",
    "REFERENCE_LIST",
    "_Netcdf4Dimid",
    "_Netcdf4Coordinates",
    "CLASS",
    "NAME",
    "coordinates",
    "grid_mapping",
    "_nc3_strict",
    "ancillary_variables",
    "resolution",
    "cell_methods",
}


def dataset_attrs(ds: Any) -> dict[str, Any]:
    """An HDF5 dataset's attributes as JSON-safe values, without the netCDF plumbing."""
    out = {}
    for k, v in ds.attrs.items():
        if k in _DROP_ATTRS:
            continue
        try:
            out[k] = _clean(v)
        except Exception:  # noqa: BLE001 - an exotic attribute is not worth a scan
            continue
    return out


def virtual_var(raw: Any, ds: Any, url: str, attrs: dict[str, Any]) -> VirtualVar:
    from planetary_datasets.providers.virtualized import h5_refs

    layout = h5_refs.signature(ds)
    fill = layout.pop("fill")
    refs = h5_refs.chunk_refs(raw, ds)
    locations = [url if n else "" for n in refs.lengths]
    if int(refs.filter_masks.max(initial=0)):
        raise ValueError(f"{url}: chunks stored with filters skipped; not referenceable")
    return VirtualVar(
        layout, attrs, locations, refs.offsets, refs.lengths, fill, source=ds.name.lstrip("/")
    )


def materialise(path: str, store: Any, name: str, scratch: str) -> str:
    """Read ``name`` from the whole file and save it as a .npy; returns the .npy path."""
    import io

    import h5py
    import obstore

    data = bytes(obstore.get(store, path).bytes())
    with h5py.File(io.BytesIO(data), "r") as f:
        arr = f[name][()]
    del data
    Path(scratch).mkdir(parents=True, exist_ok=True)
    fd, out = tempfile.mkstemp(suffix=".npy", dir=scratch)
    os.close(fd)
    np.save(out, arr)
    return out


# =============================================================================
# Missions
# =============================================================================
@dataclasses.dataclass(frozen=True)
class Generation:
    """A span of a satellite's archive that shares grid, codecs, scaling and navigation.

    ``start``/``end`` are scan times (``end`` exclusive, None while open): the GOES format
    changes fell mid-day. ``suffix`` is empty for the live generation, whose stores carry
    no date, and ``_<first day>`` for every other one.
    """

    start: dt.datetime
    end: dt.datetime | None = None
    suffix: str = ""
    product: str = ""

    def contains_slot(self, slot: int) -> bool:
        return slot >= to_seconds(self.start) and (self.end is None or slot < to_seconds(self.end))

    def days(self, until: dt.date) -> list[dt.date]:
        """Every day with a scan in the generation, up to ``until`` (exclusive)."""
        last = (
            until
            if self.end is None
            else min(until, (self.end - dt.timedelta(seconds=1)).date() + DAY)
        )
        out, d = [], self.start.date()
        while d < last:
            out.append(d)
            d += DAY
        return out


class Mission:
    """One satellite's full-disk archive: listing, parsing and store layout."""

    name: str
    bucket: str  # without s3://
    store_name: str  # e.g. goes19_abi_radf
    title: str
    resolutions: dict[str, tuple[str, ...]]
    generations: tuple[Generation, ...]
    projection_name: str
    #: How long after its nominal time a scan missing bands is written anyway.
    grace = dt.timedelta(hours=2)
    #: Native per-scan scalars, by variable name in the source file.
    scalar_names: tuple[str, ...] = ()
    #: Per-scan position and projection arrays along ``t``: name -> CF attributes.
    orbit_attrs: dict[str, dict[str, Any]] = {}
    region = "us-east-1"

    # -- naming
    def res_of(self, band: str) -> str:
        for res, bands in self.resolutions.items():
            if band in bands:
                return res
        raise KeyError(band)

    def bands(self) -> list[str]:
        return [b for bands in self.resolutions.values() for b in bands]

    def store_prefix(self, res: str, gen: Generation, root: str = STORE_ROOT) -> str:
        return f"{root}/{self.store_name}_{res}{gen.suffix}.icechunk"

    @property
    def live(self) -> Generation:
        return self.generations[-1]

    #: Overridden by tests, which serve a local directory as the bucket.
    _url_prefix: str | None = None

    @property
    def url_prefix(self) -> str:
        return self._url_prefix or f"s3://{self.bucket}/"

    def url(self, path: str) -> str:
        return f"{self.url_prefix}{path}"

    def path_of(self, url: str) -> str:
        return url[len(self.url_prefix) :] if url.startswith(self.url_prefix) else url

    def source_store(self) -> Any:
        from obstore.store import S3Store

        return S3Store(self.bucket, region=self.region, skip_signature=True)

    # -- listing
    def day_prefixes(self, day: dt.date, gen: Generation) -> list[str]:
        raise NotImplementedError

    def hour_prefixes(self, start: dt.datetime, end: dt.datetime, gen: Generation) -> list[str]:
        raise NotImplementedError

    def parse_name(self, path: str) -> tuple[str, int, int] | None:
        """``(band, slot seconds, segment)`` from a key, or None for other products."""
        raise NotImplementedError

    def list_files(self, store: Any, prefixes: Iterable[str]) -> list[FileInfo]:
        import obstore

        best: dict[tuple[str, int, int], FileInfo] = {}
        dupes: list[FileInfo] = []
        wanted = set(self.bands())
        for prefix in prefixes:
            for page in obstore.list(store, prefix=prefix, chunk_size=1000):
                for meta in page:
                    parsed = self.parse_name(meta["path"])
                    if parsed is None or parsed[0] not in wanted:
                        continue
                    band, slot, seg = parsed
                    info = FileInfo(
                        band, slot, meta["path"], int(meta["size"]), meta.get("last_modified"), seg
                    )
                    key = (band, slot, seg)
                    old = best.get(key)
                    # A re-published file: the newest copy first. Parsed missions keep the
                    # others too, since the copies can differ in layout (GOES-19's
                    # 2026-07-09 17:00 scan exists in both the old and the new chunking)
                    # and the writer takes the one its arrays can reference.
                    newer = old is None or (info.modified or dt.datetime.min) > (
                        old.modified or dt.datetime.min
                    )
                    if newer:
                        if old is not None:
                            dupes.append(old)
                        best[key] = info
                    else:
                        dupes.append(info)
        files = list(best.values())
        if self.needs_worker():
            files += dupes
        return self.filter_files(files)

    def filter_files(self, files: list[FileInfo]) -> list[FileInfo]:
        return files

    # -- parsing (in a worker process)
    def needs_worker(self) -> bool:
        return True

    def parse(self, store: Any, info: FileInfo, scratch: str) -> Parsed:
        raise NotImplementedError

    def parse_group(self, infos: list[FileInfo]) -> Parsed:
        """Parse one band of one scan from its listing alone (no worker)."""
        raise NotImplementedError

    # -- store layout
    def coords(self, res: str, parsed: Parsed, store: Any) -> dict[str, Any]:
        """``{"x": (values, attrs), "y": ..., "projection": attrs}`` for a new store."""
        raise NotImplementedError

    def band_long_name(self, band: str) -> str:
        return band

    # -- navigation and position
    def grid_of(self, navigation: dict[str, Any] | None) -> dict[str, Any]:
        """The part of a file's navigation every scan of a store must share (its grid).

        The satellite's position is not part of it: that is kept per scan.
        """
        return dict(navigation or {})

    def read_orbit(self, store: Any, info: FileInfo) -> dict[str, float]:
        """The scan's position and projection from one of its files' metadata."""
        raise NotImplementedError


#: Grid-mapping parameters kept per scan; the grid mapping variable has the newest scan's.
GRID_MAPPING_KEYS = (
    "longitude_of_projection_origin",
    "latitude_of_projection_origin",
    "perspective_point_height",
    "semi_major_axis",
    "semi_minor_axis",
)
_PER_SCAN = "per scan; the grid mapping variable holds the newest scan's value"
_PROJECTION_ORBIT = {
    "longitude_of_projection_origin": {
        "units": "degrees_east",
        "long_name": "longitude of the projection origin of the scan's fixed grid",
        "comment": _PER_SCAN,
    },
    "perspective_point_height": {
        "units": "m",
        "long_name": "satellite height above the ellipsoid for the scan's fixed grid",
        "comment": _PER_SCAN,
    },
    "semi_major_axis": {
        "units": "m",
        "long_name": "ellipsoid semi-major axis of the scan's fixed grid",
        "comment": _PER_SCAN,
    },
    "semi_minor_axis": {
        "units": "m",
        "long_name": "ellipsoid semi-minor axis of the scan's fixed grid",
        "comment": _PER_SCAN,
    },
}


def scan_projection(ds: Any, index: int, grid_mapping: str | None = None) -> dict[str, Any]:
    """The CF grid mapping of one scan of an opened store.

    The store's grid mapping variable has the newest scan's position; this returns its
    attributes with scan ``index``'s own per-scan values, e.g. for
    ``pyproj.CRS.from_cf(scan_projection(ds, i))`` or a satpy/pyresample area.

    Args:
        ds: The store opened with xarray.
        index: Position along ``t``.
        grid_mapping: The grid mapping variable; by default the one the bands name.

    Returns:
        The grid mapping attributes for that scan.
    """
    if grid_mapping is None:
        named = [ds[v].attrs.get("grid_mapping") for v in ds.data_vars]
        named = [n for n in named if n and n in ds.variables]
        grid_mapping = named[0] if named else None
    name = grid_mapping or next(v for v in ds.variables if "grid_mapping_name" in ds[v].attrs)
    attrs = {
        k: v
        for k, v in ds[name].attrs.items()
        if k not in ("comment", "usage", "position_of_scan", "position_slot")
    }
    for key in GRID_MAPPING_KEYS:
        if key in ds.variables:
            value = float(ds[key].values[index])
            if np.isfinite(value):
                attrs[key] = value
    return attrs


def _scalar(f: Any, name: str) -> float | None:
    if name not in f or f[name].shape != ():
        return None
    value = float(f[name][()])
    fill = f[name].attrs.get("_FillValue")
    if fill is not None and value == float(np.ravel(fill)[0]):
        return float("nan")
    return value


# -----------------------------------------------------------------------------
# GOES ABI L1b RadF
# -----------------------------------------------------------------------------
#: Operational files are OR_..., the reprocessed archive's RP_...
_GOES_NAME = re.compile(
    r"(?:OR|RP)_ABI-L1b-RadF-M(?P<mode>\d)C(?P<ch>\d\d)_G(?P<sat>\d\d)_s(?P<s>\d{13})\d"
    r"_e(?P<e>\d{13})\d"
)
GOES_SCALARS = (
    "t",
    "band_wavelength",
    "kappa0",
    "esun",
    "earth_sun_distance_anomaly_in_AU",
    "planck_fk1",
    "planck_fk2",
    "planck_bc1",
    "planck_bc2",
    "nominal_satellite_subpoint_lon",
)


_GOES_POSITION = {
    "nominal_satellite_subpoint_lon": {
        "units": "degrees_east",
        "long_name": "nominal satellite sub-point longitude",
        "comment": "per scan, from the L1b file",
    },
    "nominal_satellite_subpoint_lat": {
        "units": "degrees_north",
        "long_name": "nominal satellite sub-point latitude",
        "comment": "per scan, from the L1b file",
    },
    "nominal_satellite_height": {
        "units": "km",
        "long_name": "nominal satellite height above the GRS80 ellipsoid",
        "comment": "per scan, from the L1b file",
    },
}


def _goes_orbit(f: Any) -> dict[str, float]:
    out: dict[str, float] = {}
    proj = f["goes_imager_projection"].attrs
    for key in _PROJECTION_ORBIT:
        if key in proj:
            out[key] = float(np.ravel(proj[key])[0])
    for key in _GOES_POSITION:
        value = _scalar(f, key)
        if value is not None:
            out[key] = value
    return out


class GoesMission(Mission):
    projection_name = "goes_imager_projection"
    grace = dt.timedelta(hours=1)
    scalar_names = GOES_SCALARS
    orbit_attrs = {**_PROJECTION_ORBIT, **_GOES_POSITION}

    def __init__(self, sat: int, generations: tuple[Generation, ...]) -> None:
        self.sat = sat
        self.name = f"goes{sat}"
        self.bucket = f"noaa-goes{sat}"
        self.store_name = f"goes{sat}_abi_radf"
        self.title = f"GOES-{sat} ABI L1b full-disk radiances (ABI-L1b-RadF)"
        self.resolutions = {
            "500m": ("C02",),
            "1km": ("C01", "C03", "C05"),
            "2km": tuple(f"C{c:02d}" for c in (4, *range(6, 17))),
        }
        self.generations = generations

    def day_prefixes(self, day: dt.date, gen: Generation) -> list[str]:
        doy = day.timetuple().tm_yday
        return [f"{gen.product}{day:%Y}/{doy:03d}/{h:02d}/" for h in range(24)]

    def hour_prefixes(self, start: dt.datetime, end: dt.datetime, gen: Generation) -> list[str]:
        out, h = [], start.replace(minute=0, second=0, microsecond=0)
        while h <= end:
            out.append(f"{gen.product}{h:%Y}/{h.timetuple().tm_yday:03d}/{h:%H}/")
            h += dt.timedelta(hours=1)
        return out

    def parse_name(self, path: str) -> tuple[str, int, int] | None:
        m = _GOES_NAME.search(path.rsplit("/", 1)[-1])
        if m is None or int(m["sat"]) != self.sat or m["s"] == m["e"]:
            return None  # another satellite, or an aborted scan (start == end)
        start = dt.datetime.strptime(m["s"], "%Y%j%H%M%S")
        # The slot is the minute the scan started: every channel of a scan shares it.
        return f"C{m['ch']}", to_seconds(start.replace(second=0)), 0

    def filter_files(self, files: list[FileInfo]) -> list[FileInfo]:
        # Metadata-only files (no Rad) are ~1% of a real file; see goes_radf_common.
        sizes = defaultdict(list)
        for f in files:
            sizes[f.band].append(f.size)
        medians = {b: float(np.median(v)) for b, v in sizes.items()}
        return [f for f in files if f.size >= 0.05 * medians[f.band]]

    def parse(self, store: Any, info: FileInfo, scratch: str) -> Parsed:
        from planetary_datasets.providers.virtualized import h5_refs

        url = self.url(info.path)
        out = Parsed(info.band, info.slot, url, info.modified)
        raw, f = h5_refs.open_remote(store, info.path, info.size)
        try:
            for var, name in (("Rad", info.band), ("DQF", f"{info.band}_DQF")):
                ds = f[var]
                attrs = dataset_attrs(ds)
                if ds.chunks is None:
                    vv = VirtualVar(
                        h5_refs.signature(ds), attrs, [], np.zeros(0, "u8"), np.zeros(0, "u8")
                    )
                    vv.fill = vv.layout.pop("fill")
                    vv.materialised = materialise(info.path, store, var, scratch)
                    vv.source = var
                else:
                    vv = virtual_var(raw, ds, url, attrs)
                out.virtual[name] = vv
            for s in self.scalar_names:
                value = _scalar(f, s)  # NaN for a fill, e.g. kappa0 on the infrared bands
                if value is not None:
                    key = "time" if s == "t" else s
                    out.scalars[key] = value
                    out.scalar_attrs[key] = dataset_attrs(f[s])
            out.orbit = _goes_orbit(f)
            proj = dataset_attrs(f["goes_imager_projection"])
            out.navigation = {
                "projection": {
                    k: proj.get(k)
                    for k in (
                        "longitude_of_projection_origin",
                        "perspective_point_height",
                        "semi_major_axis",
                        "semi_minor_axis",
                        "sweep_angle_axis",
                    )
                },
                "x": {k: _clean(f["x"].attrs.get(k)) for k in ("scale_factor", "add_offset")}
                | {"n": int(f["x"].shape[0])},
                "y": {k: _clean(f["y"].attrs.get(k)) for k in ("scale_factor", "add_offset")}
                | {"n": int(f["y"].shape[0])},
            }
        finally:
            f.close()
        return out

    def grid_of(self, navigation: dict[str, Any] | None) -> dict[str, Any]:
        nav = navigation or {}
        return {
            "x": nav.get("x"),
            "y": nav.get("y"),
            "sweep_angle_axis": (nav.get("projection") or {}).get("sweep_angle_axis"),
        }

    def read_orbit(self, store: Any, info: FileInfo) -> dict[str, float]:
        from planetary_datasets.providers.virtualized import h5_refs

        _raw, f = h5_refs.open_remote(store, info.path, info.size)
        with f:
            return _goes_orbit(f)

    def coords(self, res: str, parsed: Parsed, store: Any) -> dict[str, Any]:
        import obstore

        from planetary_datasets.providers.virtualized import h5_refs

        path = self.path_of(parsed.url)
        size = obstore.head(store, path)["size"]
        _raw, f = h5_refs.open_remote(store, path, size)
        with f:
            out = {}
            for name in ("x", "y"):
                d = f[name]
                values = d[()].astype("f8") * float(np.ravel(d.attrs["scale_factor"])[0]) + (
                    float(np.ravel(d.attrs["add_offset"])[0])
                )
                attrs = {
                    k: v
                    for k, v in dataset_attrs(d).items()
                    if k not in ("scale_factor", "add_offset", "valid_range")
                }
                out[name] = (values, attrs | {"units": "rad"})
            out["projection"] = dataset_attrs(f["goes_imager_projection"])
        return out

    def band_long_name(self, band: str) -> str:
        return f"ABI band {int(band[1:])} radiance"


# -----------------------------------------------------------------------------
# GK-2A AMI L1B full disk
# -----------------------------------------------------------------------------
_GK2A_NAME = re.compile(
    r"gk2a_ami_le1b_(?P<band>[a-z]{2}\d{3})_fd(?P<res>\d{3})ge_(?P<ts>\d{12})\.nc$"
)
_GK2A_NAV = ("cfac", "coff", "lfac", "loff")
_GK2A_POSITION = {
    "nominal_satellite_height": {
        "units": "m",
        "long_name": "nominal satellite distance from the Earth's centre",
        "comment": "per scan, the file's nominal_satellite_height attribute",
    },
}


def _gk2a_orbit(g: dict[str, Any]) -> dict[str, float]:
    def one(key: str) -> float | None:
        return float(np.ravel(g[key])[0]) if key in g else None

    lon, height = one("sub_longitude"), one("nominal_satellite_height")
    a, b = one("earth_equatorial_radius"), one("earth_polar_radius")
    out: dict[str, float] = {}
    if lon is not None:
        out["longitude_of_projection_origin"] = float(np.degrees(lon))
    if height is not None:
        out["nominal_satellite_height"] = height
        if a is not None:
            out["perspective_point_height"] = height - a
    if a is not None:
        out["semi_major_axis"] = a
    if b is not None:
        out["semi_minor_axis"] = b
    return out


class Gk2aMission(Mission):
    name = "gk2a"
    bucket = "noaa-gk2a-pds"
    store_name = "gk2a_ami_fd"
    title = "GK-2A AMI L1B full disk"
    projection_name = "gk2a_imager_projection"
    orbit_attrs = {**_PROJECTION_ORBIT, **_GK2A_POSITION}
    resolutions = {
        "500m": ("vi006",),
        "1km": ("vi004", "vi005", "vi008"),
        "2km": (
            "nr013",
            "nr016",
            "sw038",
            "wv063",
            "wv069",
            "wv073",
            "ir087",
            "ir096",
            "ir105",
            "ir112",
            "ir123",
            "ir133",
        ),
    }
    generations = (Generation(dt.datetime(2023, 2, 16)),)  # one layout throughout

    def day_prefixes(self, day: dt.date, gen: Generation) -> list[str]:
        return [f"AMI/L1B/FD/{day:%Y%m}/{day:%d}/{h:02d}/" for h in range(24)]

    def hour_prefixes(self, start: dt.datetime, end: dt.datetime, gen: Generation) -> list[str]:
        out, h = [], start.replace(minute=0, second=0, microsecond=0)
        while h <= end:
            out.append(f"AMI/L1B/FD/{h:%Y%m}/{h:%d}/{h:%H}/")
            h += dt.timedelta(hours=1)
        return out

    def parse_name(self, path: str) -> tuple[str, int, int] | None:
        m = _GK2A_NAME.search(path.rsplit("/", 1)[-1])
        if m is None:
            return None
        return m["band"], to_seconds(dt.datetime.strptime(m["ts"], "%Y%m%d%H%M")), 0

    def parse(self, store: Any, info: FileInfo, scratch: str) -> Parsed:
        from planetary_datasets.providers.virtualized import gk2a_ami_fd as gk
        from planetary_datasets.providers.virtualized import h5_refs

        url = self.url(info.path)
        out = Parsed(info.band, info.slot, url, info.modified)
        raw, f = h5_refs.open_remote(store, info.path, info.size)
        try:
            g = {k: _clean(v) for k, v in f.attrs.items()}
            ds = f["image_pixel_values"]
            attrs = calibration_attrs_gk2a(info.band, g)
            if ds.chunks is None:
                vv = VirtualVar(
                    h5_refs.signature(ds), attrs, [], np.zeros(0, "u8"), np.zeros(0, "u8")
                )
                vv.fill = vv.layout.pop("fill")
                vv.source = "image_pixel_values"
                if gk.materialise_uncompressed():
                    vv.materialised = materialise(info.path, store, "image_pixel_values", scratch)
                else:
                    out.error = "uncompressed file and GK2A_MATERIALISE_UNCOMPRESSED=0"
            else:
                vv = virtual_var(raw, ds, url, attrs)
            out.virtual[info.band] = vv
            if "observation_start_time" in g:
                out.scalars["time"] = float(g["observation_start_time"])
                out.scalar_attrs["time"] = {
                    "units": "seconds since 2000-01-01 12:00:00",
                    "long_name": "observation start time",
                    "standard_name": "time",
                }
            for k in _GK2A_NAV:
                if k in g:
                    out.scalars[f"nav_{k}"] = float(g[k])
                    out.scalar_attrs[f"nav_{k}"] = {"source_attribute": k}
            out.navigation = {
                k: g.get(k)
                for k in (
                    "sub_longitude",
                    "nominal_satellite_height",
                    "earth_equatorial_radius",
                    "earth_polar_radius",
                )
            } | {"n": int(ds.shape[0])}
            out.orbit = _gk2a_orbit(g)
        finally:
            f.close()
        return out

    def grid_of(self, navigation: dict[str, Any] | None) -> dict[str, Any]:
        return {"n": (navigation or {}).get("n")}

    def read_orbit(self, store: Any, info: FileInfo) -> dict[str, float]:
        from planetary_datasets.providers.virtualized import h5_refs

        _raw, f = h5_refs.open_remote(store, info.path, info.size)
        with f:
            return _gk2a_orbit({k: _clean(v) for k, v in f.attrs.items()})

    def coords(self, res: str, parsed: Parsed, store: Any) -> dict[str, Any]:
        s = parsed.scalars
        n = parsed.navigation["n"]
        idx = np.arange(n, dtype="f8")
        # CGMS scan angles: columns and lines count from 1, so the grid is symmetric about
        # COFF/LOFF. GK-2A's LFAC is negative, which already makes line 1 (the northern
        # edge) a positive y; no extra sign flip.
        x = np.deg2rad((idx + 1 - s["nav_coff"]) * 2.0**16 / s["nav_cfac"])
        y = np.deg2rad((idx + 1 - s["nav_loff"]) * 2.0**16 / s["nav_lfac"])
        nav = parsed.navigation
        a = float(nav["earth_equatorial_radius"])
        proj = {
            "grid_mapping_name": "geostationary",
            "perspective_point_height": float(nav["nominal_satellite_height"]) - a,
            "semi_major_axis": a,
            "semi_minor_axis": float(nav["earth_polar_radius"]),
            "longitude_of_projection_origin": float(nav["sub_longitude"]) * 180.0 / np.pi,
            "latitude_of_projection_origin": 0.0,
            "sweep_angle_axis": "y",
        }
        attrs = {
            "units": "rad",
            "comment": "from the first scan's CFAC/COFF (LFAC/LOFF); "
            "each band's per-scan values are in <band>_nav_*",
        }
        return {
            "x": (x, attrs | {"standard_name": "projection_x_coordinate", "axis": "X"}),
            "y": (y, attrs | {"standard_name": "projection_y_coordinate", "axis": "Y"}),
            "projection": proj,
        }

    def band_long_name(self, band: str) -> str:
        return f"AMI {band} spectral radiance"


def calibration_attrs_gk2a(band: str, file_attrs: dict[str, Any]) -> dict[str, Any]:
    """CF attributes that decode a band's counts to radiance; raises on a changed gain."""
    from planetary_datasets.providers.virtualized import gk2a_ami_fd as gk

    gain = float(np.ravel(file_attrs["DN_to_Radiance_Gain"])[0])
    offset = float(np.ravel(file_attrs["DN_to_Radiance_Offset"])[0])
    expected = gk.BAND_CALIBRATION.get(band)
    if expected is not None and not np.allclose((gain, offset), expected, rtol=1e-9, atol=0):
        raise gk.CalibrationChanged(
            f"{band}: DN_to_Radiance gain/offset {gain}/{offset} differ from {expected}"
        )
    attrs = {
        "scale_factor": gain,
        "add_offset": offset,
        "missing_value": list(gk._FLAGGED_COUNTS),
        "units": "mW m-2 sr-1 (cm-1)-1",
        "long_name": f"AMI {band} spectral radiance",
        "comment": "Raw counts: open with mask_and_scale=False. Top two bits are the "
        "data-quality flag; only 32768 (outside the viewing area) occurs in the archive.",
    }
    if band in gk.CENTRAL_WAVELENGTH_UM:
        attrs["central_wavelength_um"] = gk.CENTRAL_WAVELENGTH_UM[band]
    for key in gk._CALIBRATION_ATTRS:
        if key in file_attrs:
            v = file_attrs[key]
            attrs[key] = float(np.ravel(v)[0]) if np.ndim(v) else v
    return attrs


# -----------------------------------------------------------------------------
# Himawari AHI HSD full disk (no worker: the references are whole segment files)
# -----------------------------------------------------------------------------
_HSD_POSITION = {
    "satellite_subpoint_lon": {
        "units": "degrees_east",
        "long_name": "satellite sub-point longitude at the scan's navigation time",
        "comment": "per scan, HSD block 4 (navigation information)",
    },
    "satellite_subpoint_lat": {
        "units": "degrees_north",
        "long_name": "satellite sub-point latitude at the scan's navigation time",
        "comment": "per scan, HSD block 4 (navigation information)",
    },
    "satellite_distance_from_earth_center": {
        "units": "m",
        "long_name": "satellite distance from the Earth's centre at the navigation time",
        "comment": "per scan, HSD block 4 (navigation information)",
    },
    "nadir_lon": {
        "units": "degrees_east",
        "long_name": "longitude of the scan's nadir",
        "comment": "per scan, HSD block 4 (navigation information)",
    },
    "nadir_lat": {
        "units": "degrees_north",
        "long_name": "latitude of the scan's nadir",
        "comment": "per scan, HSD block 4 (navigation information)",
    },
}
#: Bytes fetched at a time while decompressing an HSD file's header.
_HSD_HEADER_STEP = 1 << 20


def hsd_orbit(raw: bytes) -> dict[str, float]:
    """Position and projection from an HSD header (blocks 3 and 4), in metres/degrees."""
    import struct

    from planetary_datasets.providers.virtualized import himawari_hsd as hh

    _blocks = hh._codec()._blocks
    endian = ">" if raw[5] == 1 else "<"
    blocks = _blocks(raw, endian)
    out: dict[str, float] = {}
    if 3 in blocks:
        b3 = blocks[3][0]
        (sub_lon,) = struct.unpack_from(endian + "d", raw, b3 + 3)
        dist, req, rpol = struct.unpack_from(endian + "ddd", raw, b3 + 27)
        out["longitude_of_projection_origin"] = sub_lon
        if dist > 0 and req > 0:
            out["perspective_point_height"] = (dist - req) * 1000.0
        if req > 0 and rpol > 0:
            out["semi_major_axis"] = req * 1000.0
            out["semi_minor_axis"] = rpol * 1000.0
    if 4 in blocks:
        b4 = blocks[4][0]
        ssp_lon, ssp_lat, dist, nadir_lon, nadir_lat = struct.unpack_from(
            endian + "ddddd", raw, b4 + 11
        )
        if dist > 0:  # an all-zero block is no navigation, not a position
            out["satellite_subpoint_lon"] = ssp_lon
            out["satellite_subpoint_lat"] = ssp_lat
            out["satellite_distance_from_earth_center"] = dist * 1000.0
            out["nadir_lon"] = nadir_lon
            out["nadir_lat"] = nadir_lat
    return out


def hsd_header(store: Any, path: str, size: int) -> bytes:
    """The (decompressed) header of an HSD segment file, read in ranges from its start."""
    import bz2
    import struct

    import obstore

    dec = bz2.BZ2Decompressor() if path.endswith(".bz2") else None
    out, pos = b"", 0
    while pos < size:
        end = min(size, pos + _HSD_HEADER_STEP)
        chunk = bytes(obstore.get_range(store, path, start=pos, end=end))
        pos = end
        out += dec.decompress(chunk) if dec is not None else chunk
        if len(out) >= 74:
            endian = ">" if out[5] == 1 else "<"
            if len(out) >= struct.unpack_from(endian + "I", out, 70)[0]:
                return out
        if dec is not None and dec.eof:
            break
    return out


class HimawariMission(Mission):
    projection_name = "himawari_imager_projection"
    orbit_attrs = {**_PROJECTION_ORBIT, **_HSD_POSITION}

    def read_orbit(self, store: Any, info: FileInfo) -> dict[str, float]:
        return hsd_orbit(hsd_header(store, info.path, info.size))

    def __init__(self, satellite: str, generations: tuple[Generation, ...]) -> None:
        from planetary_datasets.providers.virtualized import himawari_hsd as hh

        self.hh = hh
        self.name = satellite
        self.satellite = satellite
        self.bucket = hh.SATELLITE_BUCKET[satellite].split("://", 1)[1]
        self.store_name = f"{satellite}_ahi_fldk_hsd"
        self.title = f"{hh.SATELLITE_NAME[satellite]} AHI full disk L1b (HSD)"
        self.resolutions = {
            "500m": ("B03",),
            "1km": ("B01", "B02", "B04"),
            "2km": tuple(f"B{b:02d}" for b in range(5, 17)),
        }
        self.generations = generations

    def needs_worker(self) -> bool:
        return False

    def day_prefixes(self, day: dt.date, gen: Generation) -> list[str]:
        return [f"{self.hh.PRODUCT}{day:%Y/%m/%d}/"]

    def hour_prefixes(self, start: dt.datetime, end: dt.datetime, gen: Generation) -> list[str]:
        out = []
        s = start.replace(minute=start.minute - start.minute % 10, second=0, microsecond=0)
        while s <= end:
            out.append(f"{self.hh.PRODUCT}{s:%Y/%m/%d/%H%M}/")
            s += dt.timedelta(minutes=10)
        return out

    def parse_name(self, path: str) -> tuple[str, int, int] | None:
        parsed = self.hh.parse_name(path)
        if parsed is None or parsed[3] != self.hh.SATELLITE_TOKEN[self.satellite]:
            return None
        t, band, seg, _ = parsed
        return f"B{band:02d}", int(np.datetime64(t, "s").astype("int64")), seg

    def parse_group(self, infos: list[FileInfo]) -> Parsed:
        hh = self.hh
        band = infos[0].band
        b = int(band[1:])
        grid = hh.BAND_GRID[b]
        lines = grid // hh.SEGMENTS
        locations = [""] * hh.SEGMENTS
        lengths = np.zeros(hh.SEGMENTS, "u8")
        modified = None
        for i in infos:
            locations[i.segment - 1] = self.url(i.path)
            lengths[i.segment - 1] = i.size
            if i.modified is not None and (modified is None or i.modified > modified):
                modified = i.modified
        vis = b <= 6
        attrs = {
            "long_name": f"AHI band {b} "
            + ("reflectance factor" if vis else "brightness temperature"),
            "units": "%" if vis else "K",
            "comment": "calibrated on read from each segment file's block 5 (satpy-equivalent;"
            " visible bands use the updated coefficients); off-disk pixels with a valid count"
            " are not masked. Needs the himawari-hsd-codec package.",
        }
        layout = {
            "dtype": "<f4",
            "shape": [grid, grid],
            "chunks": [lines, grid],
            "filters": [["himawari_hsd", ["calibrated", "update"]]],
        }
        out = Parsed(band, infos[0].slot, locations[0] or "", modified)
        out.virtual[band] = VirtualVar(
            layout, attrs, locations, np.zeros(hh.SEGMENTS, "u8"), lengths, float("nan")
        )
        out.navigation = {"grid": grid}
        return out

    def coords(self, res: str, parsed: Parsed, store: Any) -> dict[str, Any]:
        hh = self.hh
        grid = parsed.navigation["grid"]
        angles = hh.scan_angles(grid)
        return {
            "x": (
                angles,
                {"units": "rad", "standard_name": "projection_x_coordinate", "axis": "X"},
            ),
            "y": (
                -angles,
                {"units": "rad", "standard_name": "projection_y_coordinate", "axis": "Y"},
            ),
            "projection": {
                "grid_mapping_name": "geostationary",
                "perspective_point_height": hh._PERSPECTIVE_HEIGHT,
                "semi_major_axis": 6378137.0,
                "semi_minor_axis": 6356752.3,
                "longitude_of_projection_origin": hh._SUB_LON,
                "latitude_of_projection_origin": 0.0,
                "sweep_angle_axis": "y",
            },
        }


# =============================================================================
# Workers
# =============================================================================
_WORKER: dict[str, Any] = {}


def _worker_init(mission_name: str, scratch: str, threads: int) -> None:
    _set_context(MISSIONS[mission_name](), scratch, threads)


def _set_context(mission: Mission, scratch: str, threads: int) -> None:
    _WORKER["mission"] = mission
    _WORKER["store"] = mission.source_store()
    _WORKER["scratch"] = scratch
    _WORKER["pool"] = cf.ThreadPoolExecutor(threads)


def _parse_one(info: FileInfo) -> Parsed:
    mission, store = _WORKER["mission"], _WORKER["store"]
    last: Exception | None = None
    for attempt in range(3):
        try:
            return mission.parse(store, info, _WORKER["scratch"])
        except (KeyError, GenerationMismatch) as exc:
            # Not transient: a file without Rad (metadata-only), a changed calibration.
            return Parsed(
                info.band, info.slot, info.path, info.modified, error=f"{type(exc).__name__}: {exc}"
            )
        except Exception as exc:  # noqa: BLE001 - network errors are retried
            last = exc
            time.sleep(2 * (attempt + 1))
    return Parsed(
        info.band, info.slot, info.path, info.modified, error=f"{type(last).__name__}: {last}"
    )


def _worker_parse(infos: list[FileInfo]) -> list[Parsed]:
    return list(_WORKER["pool"].map(_parse_one, infos))


class Parser:
    """Parses files in a spawn process pool, each worker opening several at once."""

    def __init__(self, mission: Mission, processes: int, threads: int, scratch: str) -> None:
        self.mission = mission
        self.processes = max(0, processes)
        self.threads = max(1, threads)
        self.scratch = scratch
        self._pool: cf.ProcessPoolExecutor | None = None

    def _get_pool(self) -> cf.ProcessPoolExecutor:
        if self._pool is None:
            self._pool = cf.ProcessPoolExecutor(
                self.processes,
                mp_context=multiprocessing.get_context("spawn"),
                initializer=_worker_init,
                initargs=(self.mission.name, self.scratch, self.threads),
            )
        return self._pool

    def parse(self, files: list[FileInfo]) -> list[Parsed]:
        if not self.mission.needs_worker():
            groups: dict[tuple[str, int], list[FileInfo]] = defaultdict(list)
            for f in files:
                groups[(f.band, f.slot)].append(f)
            return [self.mission.parse_group(v) for v in groups.values()]
        if self.processes <= 1:
            # In this process: for tests and for a mission built outside MISSIONS.
            if _WORKER.get("mission") is not self.mission:
                _set_context(self.mission, self.scratch, self.threads)
            return _worker_parse(files)
        batch = self.threads * 2
        chunks = [files[i : i + batch] for i in range(0, len(files), batch)]
        out: list[Parsed] = []
        try:
            for result in self._get_pool().map(_worker_parse, chunks):
                out.extend(result)
        except cf.process.BrokenProcessPool:
            self.close()
            raise
        return out

    def close(self) -> None:
        if self._pool is not None:
            self._pool.shutdown(cancel_futures=True)
            self._pool = None


# =============================================================================
# Stores
# =============================================================================
def _codecs(layout: dict[str, Any]) -> tuple[Any, list[Any]]:
    """Zarr v3 serializer and bytes-to-bytes codecs for an HDF5 filter pipeline."""
    from zarr.codecs import BytesCodec

    dtype = np.dtype(layout["dtype"])
    endian = None if dtype.itemsize == 1 else ("big" if dtype.byteorder == ">" else "little")
    serializer = BytesCodec(endian=endian)
    compressors = []
    for code, values in layout["filters"]:
        if code == "himawari_hsd":
            from planetary_datasets.providers.virtualized.himawari_hsd import _codec

            compressors.append(_codec().HimawariHsdCodec(output=values[0], calibration=values[1]))
        elif code == 1:
            from zarr.codecs.numcodecs import Zlib

            compressors.append(Zlib(level=int(values[0]) if values else 1))
        elif code == 2:
            from zarr.codecs.numcodecs import Shuffle

            compressors.append(Shuffle(elementsize=int(values[0]) if values else dtype.itemsize))
        else:
            raise ValueError(f"HDF5 filter {code} has no Zarr codec here")
    return serializer, compressors


_NATIVE_LAYOUT = {"filters": [[1, [1]]]}  # how a materialised variable is written


def _layout_key(layout: dict[str, Any]) -> str:
    return json.dumps(
        {k: layout[k] for k in ("dtype", "shape", "chunks", "filters")}, sort_keys=True
    )


class ResStore:
    """One per-resolution store: creates arrays as bands appear, appends scans."""

    def __init__(
        self,
        mission: Mission,
        res: str,
        gen: Generation,
        repo: Any,
        prefix: str,
        ledger: Path | None = None,
    ) -> None:
        self.mission, self.res, self.gen, self.repo = mission, res, gen, repo
        self.prefix = prefix
        self.ledger = ledger
        self.bands = mission.resolutions[res]
        self._slots: set[int] | None = None

    # -- reading
    def slots(self) -> set[int]:
        if self._slots is None:
            import zarr

            try:
                root = zarr.open_group(self.repo.readonly_session("main").store, mode="r")
                self._slots = set(int(v) for v in root["t"][:])
            except (KeyError, FileNotFoundError, ValueError, zarr.errors.GroupNotFoundError):
                self._slots = set()
        return self._slots

    def last_slot(self) -> int | None:
        s = self.slots()
        return max(s) if s else None

    def day_count(self, day: dt.date) -> int:
        lo = to_seconds(dt.datetime.combine(day, dt.time()))
        hi = lo + 86400
        return sum(1 for s in self.slots() if lo <= s < hi)

    # -- writing
    def _create_root(self, root: Any, first: Parsed, source: Any) -> None:
        c = self.mission.coords(self.res, first, source)
        root.attrs.update(
            {
                "title": f"{self.mission.title}, {self.res} bands",
                "satellite": self.mission.name,
                "resolution": self.res,
                "bands": list(self.bands),
                "source": self.mission.url(self.gen.product),
                "generation_start": self.gen.start.isoformat(),
                "generation_suffix": self.gen.suffix,
                "generation_end": self.gen.end.isoformat() if self.gen.end else None,
                "navigation": first.navigation,
                "layout": "one variable per band on shared (t, y, x); a band missing from a "
                "scan has no reference there and reads as its fill value",
                "t_sorted": "appends are not ordered along t; sort before relying on it",
            }
        )
        t = root.create_array(
            "t", shape=(0,), chunks=(T_CHUNK,), dtype="int64", dimension_names=("t",), fill_value=0
        )
        t.attrs.update(
            {
                "units": "seconds since 1970-01-01 00:00:00",
                "calendar": "proleptic_gregorian",
                "standard_name": "time",
                "long_name": "nominal scan start, shared by every band of the scan",
            }
        )
        for name in ("x", "y"):
            values, attrs = c[name]
            arr = root.create_array(
                name, shape=values.shape, dtype="float64", dimension_names=(name,)
            )
            arr[:] = values
            arr.attrs.update(attrs)
        proj = root.create_array(
            self.mission.projection_name, shape=(), dtype="int32", fill_value=0
        )
        proj.attrs.update(c["projection"])
        if self.mission.orbit_attrs:
            proj.attrs.update(self._projection_note(None))

    def _projection_note(self, slot: int | None) -> dict[str, Any]:
        when = from_seconds(slot).isoformat() if slot is not None else "the first scan"
        names = ", ".join(k for k in self.mission.orbit_attrs)
        return {
            "position_of_scan": when,
            "comment": f"projection parameters of the newest scan written ({when}). Every "
            f"scan's own position and projection are the 1-D arrays along t: {names}.",
            "usage": "geo_res.scan_projection(ds, i) gives scan i's grid mapping, e.g. "
            "pyproj.CRS.from_cf(geo_res.scan_projection(ds, i))",
        }

    def _write_projection(self, root: Any, slot: int, orbit: dict[str, float]) -> None:
        """Point the grid mapping at ``slot``'s position if it is the newest so far."""
        if not self.mission.orbit_attrs or not orbit:
            return
        proj = root[self.mission.projection_name]
        current = proj.attrs.get("position_slot")
        if current is not None and int(current) > slot:
            return
        values = {
            k: float(orbit[k]) for k in GRID_MAPPING_KEYS if k in orbit and np.isfinite(orbit[k])
        }
        proj.attrs.update(values | self._projection_note(slot) | {"position_slot": int(slot)})

    def _create_var(self, root: Any, name: str, vv: VirtualVar, n_t: int) -> Any:
        layout = vv.layout
        if layout.get("chunks") is None:  # contiguous in the file: written natively
            layout = {**layout, "chunks": _native_chunks(layout["shape"]), **_NATIVE_LAYOUT}
        serializer, compressors = _codecs(layout)
        fill = vv.fill
        if fill is None:
            fill = 0
        arr = root.create_array(
            name,
            shape=(n_t, *layout["shape"]),
            chunks=(1, *layout["chunks"]),
            dtype=np.dtype(layout["dtype"]),
            fill_value=fill,
            serializer=serializer,
            compressors=compressors,
            dimension_names=("t", "y", "x"),
        )
        attrs = dict(vv.attrs)
        # xarray masks a Zarr v3 array by its _FillValue attribute, not its fill_value.
        if not (isinstance(fill, float) and np.isnan(fill)):
            attrs["_FillValue"] = _clean(np.asarray(fill, dtype=layout["dtype"]).item())
        attrs["grid_mapping"] = self.mission.projection_name
        attrs["source_layout"] = json.loads(_layout_key(layout))
        arr.attrs.update(attrs)
        return arr

    def _create_scalar(self, root: Any, name: str, attrs: dict[str, Any], n_t: int) -> Any:
        arr = root.create_array(
            name,
            shape=(n_t,),
            chunks=(T_CHUNK,),
            dtype="float64",
            dimension_names=("t",),
            fill_value=np.nan,
        )
        arr.attrs.update(attrs)
        return arr

    @staticmethod
    def _choose(root: Any, members: set[str], ps: list[Parsed]) -> Parsed:
        """The copy whose every variable matches its array's layout, else the newest."""
        ok = [p for p in ps if p.error is None]
        for p in ok:
            if all(
                name not in members
                or vv.materialised is not None
                or json.loads(_layout_key(vv.layout)) == root[name].attrs.get("source_layout")
                for name, vv in p.virtual.items()
            ):
                return p
        return ok[0] if ok else ps[0]

    # -- per-scan position of rows written before it was kept
    def missing_orbits(self) -> set[int]:
        """Slots whose position is not in the store yet (all of them in an older store)."""
        import zarr

        names = list(self.mission.orbit_attrs)
        if not names:
            return set()
        try:
            root = zarr.open_group(self.repo.readonly_session("main").store, mode="r")
            t = root["t"][:]
        except (KeyError, FileNotFoundError, ValueError, zarr.errors.GroupNotFoundError):
            return set()
        keys = set(root.array_keys())
        have = np.zeros(len(t), bool)
        for name in names:
            if name in keys:
                have |= np.isfinite(root[name][:])
        return {int(s) for s in t[~have]}

    def write_orbits(self, orbits: dict[int, dict[str, float]]) -> int:
        """Fill the position arrays of rows already written, in one commit."""
        import zarr

        if not orbits:
            return 0
        session = self.repo.writable_session("main")
        root = zarr.open_group(session.store, mode="r+")
        t = root["t"][:]
        index = {int(s): i for i, s in enumerate(t)}
        rows = {index[s]: o for s, o in orbits.items() if s in index}
        if not rows:
            return 0
        keys = set(root.array_keys())
        for name, attrs in self.mission.orbit_attrs.items():
            if name in keys:
                arr = root[name]
                values = arr[:]
            else:
                arr = self._create_scalar(root, name, attrs, len(t))
                values = np.full(len(t), np.nan)
            for i, orbit in rows.items():
                if name in orbit:
                    values[i] = orbit[name]
            arr[:] = values
        newest = max(rows, key=lambda i: int(t[i]))
        self._write_projection(root, int(t[newest]), rows[newest])
        session.commit(f"{self.prefix.rsplit('/', 1)[-1]}: position of {len(rows)} scan(s)")
        return len(rows)

    def _log(self, slot: int, band: str, url: str, reason: str) -> None:
        logger.warning(f"{self.prefix}: {from_seconds(slot)} {band} skipped: {reason}")
        if self.ledger is not None:
            self.ledger.parent.mkdir(parents=True, exist_ok=True)
            with self.ledger.open("a") as fh:
                fh.write(f"{from_seconds(slot).isoformat()}\t{band}\t{url}\t{reason}\n")

    def append(self, scans: dict[int, dict[str, Any]], source: Any) -> int:
        """Write ``scans`` in one commit. Returns the slots written.

        ``scans`` maps slot -> band -> a Parsed, or a list of them (copies of one file,
        newest first): the first whose layout the band's arrays share is written.
        """
        import zarr

        scans = {
            s: {b: (v if isinstance(v, list) else [v]) for b, v in bands.items()}
            for s, bands in scans.items()
        }
        todo = []
        for s in sorted(scans):
            if s in self.slots():
                continue
            if all(p.error is not None for ps in scans[s].values() for p in ps):
                for band, ps in scans[s].items():
                    self._log(s, band, ps[0].url, ps[0].error or "")
                continue
            todo.append(s)
        if not todo:
            return 0
        session = self.repo.writable_session("main")
        store = session.store
        try:
            root = zarr.open_group(store, mode="r+")
            root["t"]
        except (KeyError, FileNotFoundError, zarr.errors.GroupNotFoundError):
            root = zarr.open_group(store, mode="a")
            first = next(p for s in todo for ps in scans[s].values() for p in ps if p.error is None)
            self._create_root(root, first, source)
        nav = root.attrs.get("navigation")
        store_grid = self.mission.grid_of(nav)
        end = self.gen.end.isoformat() if self.gen.end else None
        if root.attrs.get("generation_end") != end:  # a generation since merged with the next
            root.attrs["generation_end"] = end
        n0 = root["t"].shape[0]
        n = n0 + len(todo)
        root["t"].resize((n,))
        root["t"][n0:] = np.asarray(todo, dtype="int64")
        members = set(root.array_keys())
        scalars: dict[str, np.ndarray] = {}
        scalar_attrs: dict[str, dict[str, Any]] = {}
        orbits: dict[int, dict[str, float]] = {}
        written = 0
        recoded = 0
        mismatched = 0
        for i, slot in enumerate(todo):
            for band, ps in scans[slot].items():
                p = self._choose(root, members, ps)
                if p.error is not None:
                    self._log(slot, band, p.url, p.error)
                    continue
                if self.mission.grid_of(p.navigation) != store_grid:
                    self._log(slot, band, p.url, f"navigation {p.navigation} != store {nav}")
                    mismatched += 1
                    continue
                ok = True
                for name, vv in p.virtual.items():
                    if name not in members:
                        self._create_var(root, name, vv, n)
                        members.add(name)
                    arr = root[name]
                    if arr.shape[0] != n:
                        arr.resize((n, *arr.shape[1:]))
                    src = arr.attrs.get("source_layout")
                    if vv.materialised is None and json.loads(_layout_key(vv.layout)) != src:
                        # Same grid, another codec: read it whole and write it natively.
                        recoded += 1
                        if recoded > MAX_RECODED:
                            raise GenerationMismatch(
                                f"{self.prefix}: more than {MAX_RECODED} files at "
                                f"{from_seconds(slot)} have another layout than the store's "
                                f"({vv.layout} vs {src}); is the generation table right?"
                            )
                        if [vv.layout["dtype"], vv.layout["shape"]] == [src["dtype"], src["shape"]]:
                            path = self.mission.path_of(p.url)
                            logger.info(
                                f"{name} {from_seconds(slot)}: layout differs from "
                                "the array's; writing it natively"
                            )
                            vv.materialised = materialise(
                                path, source, vv.source, tempfile.gettempdir()
                            )
                        else:
                            self._log(slot, band, p.url, f"{name} layout {vv.layout} != {src}")
                            ok = False
                            continue
                    if vv.materialised is not None:
                        data = np.load(vv.materialised, mmap_mode="r")
                        step = arr.chunks[1]
                        for r in range(0, data.shape[0], step):
                            arr[n0 + i, r : r + step] = data[r : r + step]
                        del data
                        os.unlink(vv.materialised)
                        continue
                    grid = tuple(-(-s // c) for s, c in zip(arr.shape[1:], arr.chunks[1:]))
                    failed = store.set_virtual_refs_arr(
                        name,
                        (1, *grid),
                        vv.locations,
                        vv.offsets.astype("u8"),
                        vv.lengths.astype("u8"),
                        validate_containers=True,
                        arr_offset=(n0 + i, 0, 0),
                        checksum=_checksum(p.modified),
                    )
                    if failed:
                        raise RuntimeError(
                            f"{name}: {len(failed)} references refused "
                            f"(is {self.mission.url_prefix} a container?)"
                        )
                if not ok:
                    continue
                for key, value in p.scalars.items():
                    name = f"{band}_{key}"
                    if name not in scalars:
                        scalars[name] = np.full(len(todo), np.nan)
                        scalar_attrs[name] = p.scalar_attrs.get(key, {})
                    scalars[name][i] = value
                if p.orbit and slot not in orbits:
                    orbits[slot] = p.orbit
                written += 1
        if mismatched and not written:
            raise GenerationMismatch(
                f"{self.prefix}: no file at {from_seconds(todo[0])} .. {from_seconds(todo[-1])} "
                f"matches the store's navigation; is the generation table right?"
            )
        for slot, orbit in orbits.items():
            i = todo.index(slot)
            for key, value in orbit.items():
                if key not in self.mission.orbit_attrs:
                    continue
                if key not in scalars:
                    scalars[key] = np.full(len(todo), np.nan)
                    scalar_attrs[key] = self.mission.orbit_attrs[key]
                scalars[key][i] = value
        for name in self.mission.orbit_attrs:  # every store has them, even all-NaN
            if name not in scalars and name not in members:
                scalars[name] = np.full(len(todo), np.nan)
                scalar_attrs[name] = self.mission.orbit_attrs[name]
        if orbits:
            newest = max(orbits)
            self._write_projection(root, newest, orbits[newest])
        for name in sorted(members | set(scalars)):
            if name in ("t", "x", "y", self.mission.projection_name):
                continue
            if name not in members:
                self._create_scalar(root, name, scalar_attrs[name], n)
                members.add(name)
            arr = root[name]
            if arr.ndim == 1:
                if arr.shape[0] != n:
                    arr.resize((n,))
                if name in scalars:
                    arr[n0:] = scalars[name]
            elif arr.shape[0] != n:
                arr.resize((n, *arr.shape[1:]))
        session.commit(
            f"{self.prefix.rsplit('/', 1)[-1]}: {len(todo)} scan(s) "
            f"{from_seconds(todo[0])} .. {from_seconds(todo[-1])}, {written} band file(s)"
        )
        self.slots().update(todo)
        # Copies not chosen may have been read whole by a worker.
        for bands in scans.values():
            for ps in bands.values():
                for p in ps:
                    for vv in p.virtual.values():
                        if vv.materialised and os.path.exists(vv.materialised):
                            os.unlink(vv.materialised)
        return len(todo)


def _native_chunks(shape: list[int]) -> list[int]:
    return [min(s, 1375) for s in shape]


def _checksum(modified: dt.datetime | None) -> Any:
    if modified is None:
        return None
    from planetary_datasets.common.ref_checksums import checksum_time

    return checksum_time(modified)


# =============================================================================
# The lane
# =============================================================================
def open_repo(mission: Mission, prefix: str, storage: Any = None) -> Any:
    from planetary_datasets.config import get_config
    from planetary_datasets.providers.virtualized import goes_radf_common as common

    storage = storage if storage is not None else get_config().icechunk_storage(prefix)
    return common.open_virtual_repository(
        storage,
        virtual_buckets=[mission.bucket],
        manifest_split_size=144,
        region=mission.region,
    )


class Lane:
    """The single writer of a mission's per-resolution stores: live head and history."""

    def __init__(
        self,
        mission: Mission,
        *,
        processes: int,
        threads: int,
        scratch: str,
        root: str = STORE_ROOT,
        storage_for=None,
        ledger_dir: Path | None = None,
        generations: list[Generation] | None = None,
        repo_opener=None,
        orbit_threads: int = 8,
    ) -> None:
        self.mission = mission
        self.source = mission.source_store()
        self.parser = Parser(mission, processes, threads, scratch)
        self.root = root
        self.storage_for = storage_for
        self.repo_opener = repo_opener
        self.ledger_dir = ledger_dir
        self.generations = generations or list(mission.generations)
        self.orbit_threads = orbit_threads
        self._stores: dict[tuple[str, str], ResStore] = {}

    def has_stores(self, gen: Generation) -> bool:
        """Whether any of the generation's stores exists (opening one would create it)."""
        if any(key[1] == gen.suffix for key in self._stores) or self.repo_opener is not None:
            return True
        import icechunk

        from planetary_datasets.config import get_config

        for res in self.mission.resolutions:
            prefix = self.mission.store_prefix(res, gen, self.root)
            storage = (
                self.storage_for(prefix)
                if self.storage_for
                else get_config().icechunk_storage(prefix)
            )
            if icechunk.Repository.exists(storage):
                return True
        return False

    def store(self, res: str, gen: Generation) -> ResStore:
        key = (res, gen.suffix)
        if key not in self._stores:
            prefix = self.mission.store_prefix(res, gen, self.root)
            if self.repo_opener is not None:
                repo = self.repo_opener(prefix)
            else:
                storage = self.storage_for(prefix) if self.storage_for else None
                repo = open_repo(self.mission, prefix, storage)
            ledger = None
            if self.ledger_dir is not None:
                ledger = self.ledger_dir / f"{prefix.rsplit('/', 1)[-1]}.skipped.tsv"
            self._stores[key] = ResStore(self.mission, res, gen, repo, prefix, ledger)
        return self._stores[key]

    def write(
        self, gen: Generation, files: list[FileInfo], *, ready_before: int | None = None
    ) -> dict[str, int]:
        """Parse ``files`` and append their scans to the generation's stores.

        Every resolution's files are parsed in one go (the pool stays full), then each
        store gets one commit.
        """
        by_res: dict[str, list[FileInfo]] = defaultdict(list)
        for f in files:
            by_res[self.mission.res_of(f.band)].append(f)
        todo: dict[str, list[FileInfo]] = {}
        for res, group in by_res.items():
            have = self.store(res, gen).slots()
            group = [f for f in group if f.slot not in have]
            if ready_before is not None:
                group = self._ready(group, res, ready_before)
            if group:
                todo[res] = group
        if not todo:
            return {}
        t0 = time.perf_counter()
        everything = [f for group in todo.values() for f in group]
        parsed = self.parser.parse(everything)
        self._add_orbits(parsed, everything)
        t_parse = time.perf_counter() - t0
        by_res_parsed: dict[str, list[Parsed]] = defaultdict(list)
        for p in parsed:
            by_res_parsed[self.mission.res_of(p.band)].append(p)
        out = {}
        for res, plist in by_res_parsed.items():
            rs = self.store(res, gen)
            scans: dict[int, dict[str, list[Parsed]]] = defaultdict(lambda: defaultdict(list))
            for p in sorted(plist, key=lambda p: p.modified or dt.datetime.min, reverse=True):
                scans[p.slot][p.band].append(p)
            out[res] = rs.append(scans, self.source)
        n_files = len({(f.band, f.slot) for f in everything})
        dt_s = time.perf_counter() - t0
        logger.info(
            f"{self.mission.store_name}{gen.suffix}: {out} scan(s), {n_files} band file(s) in "
            f"{dt_s:.0f}s (parse {t_parse:.0f}s, {n_files / max(dt_s, 1e-9):.1f} files/s)"
        )
        return out

    def _read_orbits(self, files: Iterable[FileInfo]) -> dict[int, dict[str, float]]:
        """One file's position per slot (the smallest file listed for it), read in threads."""
        best: dict[int, FileInfo] = {}
        for f in files:
            if f.slot not in best or f.size < best[f.slot].size:
                best[f.slot] = f

        def one(info: FileInfo) -> dict[str, float]:
            try:
                return self.mission.read_orbit(self.source, info)
            except Exception as exc:  # noqa: BLE001 - a missing position is NaN, not a stop
                logger.warning(f"{info.path}: no position read: {type(exc).__name__}: {exc}")
                return {}

        with cf.ThreadPoolExecutor(max(1, self.orbit_threads)) as pool:
            return dict(zip(best, pool.map(one, best.values())))

    def _add_orbits(self, parsed: list[Parsed], files: list[FileInfo]) -> None:
        """Give every scan a position: from its parsed files, else read from one file."""
        if not self.mission.orbit_attrs:
            return
        have = {p.slot for p in parsed if p.orbit and p.error is None}
        need = {p.slot for p in parsed} - have
        if not need:
            return
        orbits = self._read_orbits(f for f in files if f.slot in need)
        for p in parsed:
            if not p.orbit and orbits.get(p.slot):
                p.orbit = orbits[p.slot]

    def fill_orbits(self, gen: Generation, batch_days: int = 30) -> int:
        """Fill the position arrays of the generation's rows written without them."""
        if not self.mission.orbit_attrs:
            return 0
        stores = [self.store(res, gen) for res in self.mission.resolutions]
        missing = {rs.res: rs.missing_orbits() for rs in stores}
        slots = sorted(set().union(*missing.values()))
        if not slots:
            return 0
        logger.info(
            f"{self.mission.store_name}{gen.suffix}: reading the position of {len(slots)} scan(s)"
        )
        by_day: dict[dt.date, set[int]] = defaultdict(set)
        for s in slots:
            by_day[from_seconds(s).date()].add(s)
        days = sorted(by_day)
        done = 0
        for k in range(0, len(days), batch_days):
            orbits: dict[int, dict[str, float]] = {}
            for day in days[k : k + batch_days]:
                files = self.mission.list_files(self.source, self.mission.day_prefixes(day, gen))
                orbits.update(self._read_orbits(f for f in files if f.slot in by_day[day]))
            orbits = {s: o for s, o in orbits.items() if o}
            for rs in stores:
                done += rs.write_orbits({s: o for s, o in orbits.items() if s in missing[rs.res]})
            logger.info(
                f"{self.mission.store_name}{gen.suffix}: position of {len(orbits)} "
                f"scan(s) up to {days[min(k + batch_days, len(days)) - 1]}"
            )
        return done

    def _ready(self, group: list[FileInfo], res: str, now_s: int) -> list[FileInfo]:
        """Live: a scan is written once every band of the resolution is listed (every
        segment, for Himawari), or once it is ``grace`` old."""
        need = len(self.mission.resolutions[res])
        per_slot: dict[int, set] = defaultdict(set)
        for f in group:
            per_slot[f.slot].add((f.band, f.segment))
        if not self.mission.needs_worker():
            need *= self.mission.hh.SEGMENTS  # type: ignore[attr-defined]
        grace = int(self.mission.grace.total_seconds())
        ok = {s for s, v in per_slot.items() if len(v) >= need or now_s - s >= grace}
        # Stop at the first scan still arriving: anything after it would be written ahead
        # of it, and it would then land out of order.
        out_slots, blocked = set(), False
        for s in sorted(per_slot):
            if s not in ok:
                blocked = True
            if not blocked:
                out_slots.add(s)
        return [f for f in group if f.slot in out_slots]

    # -- live head
    def live_pass(self, now: dt.datetime, head_days: float, lookback_hours: float) -> int:
        gen = self.mission.live
        lasts = [self.store(res, gen).last_slot() for res in self.mission.resolutions]
        known = [s for s in lasts if s is not None]
        floor = now - dt.timedelta(hours=lookback_hours)
        if len(known) < len(lasts):
            start = now - dt.timedelta(days=head_days)
        else:
            start = max(from_seconds(min(known)), floor)
        start = max(start, gen.start)
        total = 0
        # A day at a time, so the head is committed as it goes.
        while start <= now:
            end = min(start + DAY, now)
            prefixes = self.mission.hour_prefixes(start, end, gen)
            files = [
                f
                for f in self.mission.list_files(self.source, prefixes)
                if gen.contains_slot(f.slot)
            ]
            written = self.write(gen, files, ready_before=to_seconds(now))
            total += sum(written.values())
            start = end + dt.timedelta(seconds=1)
            if end >= now:
                break
        return total

    # -- history
    def backfill_days(
        self, newest_first: bool, head_start: dt.datetime | None
    ) -> Iterator[tuple[Generation, dt.date]]:
        today = utcnow().date() + DAY
        for gen in self.generations:
            until = today
            if gen is self.mission.live and head_start is not None:
                until = head_start.date() + DAY
            days = gen.days(until)
            if newest_first:
                days.reverse()
            for d in days:
                yield gen, d

    def backfill_day(self, gen: Generation, day: dt.date) -> int:
        stores = [self.store(res, gen) for res in self.mission.resolutions]
        if all(s.day_count(day) >= DAY_DONE_SLOTS for s in stores):
            return 0
        files = self.mission.list_files(self.source, self.mission.day_prefixes(day, gen))
        lo = to_seconds(dt.datetime.combine(day, dt.time()))
        files = [f for f in files if lo <= f.slot < lo + 86400 and gen.contains_slot(f.slot)]
        return sum(self.write(gen, files).values())

    def close(self) -> None:
        self.parser.close()


def head_start(lane: Lane) -> dt.datetime | None:
    """Where the live head began: the newest day the history must not pass."""
    gen = lane.mission.live
    firsts = []
    for res in lane.mission.resolutions:
        s = lane.store(res, gen).slots()
        if s:
            firsts.append(from_seconds(min(s)))
    return min(firsts) if firsts else None


def run(args: argparse.Namespace) -> int:
    mission = MISSIONS[args.mission]()
    gens = list(mission.generations)
    if args.generations:
        wanted = set(args.generations)
        gens = [g for g in gens if (g.suffix or "live") in wanted]
    storage_for = None
    if args.local_root:
        import icechunk

        def storage_for(prefix: str) -> Any:
            return icechunk.local_filesystem_storage(
                str(Path(args.local_root) / prefix.rsplit("/", 1)[-1])
            )

    lane = Lane(
        mission,
        processes=args.processes,
        threads=args.threads,
        scratch=args.scratch,
        root=args.root,
        storage_for=storage_for,
        ledger_dir=Path(args.ledger_dir),
        generations=gens,
    )
    live = args.live and mission.live in gens
    try:
        if not args.no_fill_orbits:
            for gen in gens:
                if lane.has_stores(gen):
                    n = lane.fill_orbits(gen)
                    if n:
                        logger.info(
                            f"{mission.name} {gen.suffix or 'live'}: position of {n} row(s)"
                        )
        if args.fill_orbits_only:
            return 0
        while True:
            did = 0
            if live:
                did += lane.live_pass(utcnow(), args.head_days, args.lookback_hours)
            if args.backfill:
                deadline = time.monotonic() + args.backfill_minutes * 60
                hs = head_start(lane) if live else None
                newest_first = live
                for gen, day in lane.backfill_days(newest_first, hs):
                    if time.monotonic() > deadline:
                        break
                    n = lane.backfill_day(gen, day)
                    if n:
                        logger.info(f"{mission.name} {gen.suffix or 'live'} {day}: {n} scan(s)")
                        did += n
                else:
                    if not live:
                        # Exit 3 so a box lane waits a day rather than relisting the archive.
                        logger.info(f"{mission.name}: history complete")
                        return 3
            if args.once:
                return 0
            if not did:
                time.sleep(args.poll_seconds)
    finally:
        lane.close()


# =============================================================================
# The archives
# =============================================================================
def _goes(sat: int, *gens: Generation) -> Any:
    return lambda: GoesMission(sat, gens)


def _gen(
    start: str, end: str | None = None, product: str = "ABI-L1b-RadF/", live: bool = False
) -> Generation:
    s = dt.datetime.fromisoformat(start)
    return Generation(
        s,
        dt.datetime.fromisoformat(end) if end else None,
        "" if live else f"_{s:%Y-%m-%d}",
        product,
    )


#: Generations, from the era probe of 2026-12-30: each boundary is the first scan with
#: another chunk shape or codec chain, or the switch between the reprocessed and the
#: operational archive. A move of the satellite is not one: the position is kept per scan
#: (the GOES-16/17/19 89.5 W checkouts share their stores with the first operational slot).
REPROC = "ABI-L1b-RadF-Reproc/"

MISSIONS: dict[str, Any] = {
    "goes16": _goes(
        16,
        # Operational files (226 x 226, deflate 1): the 89.5 W checkout, the drift (no
        # files 2017-12-01 .. 12-13), then 75.2 W until the reprocessed archive starts.
        _gen("2017-02-28", "2017-12-17"),
        # The reprocessed archive (RP_ files, 250 x 250 chunks), 2017-12-17 .. 2024-12-31.
        _gen("2017-12-17", "2025-01-01", REPROC),
        # Operational files again until GOES-16 stopped (2025-04-07).
        _gen("2025-01-01", "2025-04-08"),
    ),
    "goes17": _goes(
        17,
        # Operational files (226 x 226, deflate 1): the 89.5 W checkout, the drift (no
        # files 2018-10-25 .. 11-12), then 137.2 W until the reprocessed archive starts.
        _gen("2018-08-28", "2019-02-14"),
        # The reprocessed archive, 2019-02-14 .. 2021-12-31.
        _gen("2019-02-14", "2022-01-01", REPROC),
        # Operational files until GOES-17 stopped (2023-01-10).
        _gen("2022-01-01", "2023-01-11"),
    ),
    "goes18": _goes(
        18,
        # No Shuffle filter.
        _gen("2022-07-28", "2023-03-27T17:00"),
        # Shuffle + deflate 1, 226 x 226 chunks.
        _gen("2023-03-27T17:00", "2026-07-09T17:10"),
        # Row-strip chunks (24 x 5424 at 2 km), deflate 5.
        _gen("2026-07-09T17:10", "2026-11-18T20:20"),
        # Back to 226 x 226 at deflate 1.
        _gen("2026-11-18T20:20", live=True),
    ),
    "goes19": _goes(
        19,
        # 226 x 226 chunks, shuffle + deflate 1: the 89.5 W checkout, the drift (no files
        # 2025-03-21 .. 03-31), then 75.2 W (projection origin -75.0).
        _gen("2024-10-10", "2026-07-09T17:00"),
        # Row-strip chunks, deflate 5. The 17:00 scan exists in both layouts.
        _gen("2026-07-09T17:00", "2026-11-18T20:20"),
        # Back to 226 x 226 at deflate 1.
        _gen("2026-11-18T20:20", live=True),
    ),
    "gk2a": Gk2aMission,
    "himawari8": lambda: HimawariMission(
        "himawari8",
        # Ten segment files per band and scan (HSD 1.3), the same as Himawari-9: from NOAA's
        # mirror of the operational feed (the first complete scan is 2019-12-09 18:10; 17:10
        # and 17:20 are partial), to the hand-over to Himawari-9 on 2022-12-13 05:00, then
        # 2025-10-11 23:20 .. 2025-11-26 04:40 (H08 headers, same format, 140.7 E). The
        # days between have no files. Himawari-8 is retired, so no generation is live.
        #
        # Not here: 2015-07-07 .. 2019-12-31, archived as one whole-disk file per band
        # (``_S0101``, HSD 1.2 then 1.3) with downsampled R10/R20 copies beside the native
        # one. As virtual chunks each would be a whole disk (1.9 GB of float32 for B03);
        # the scans before 2019-12-09 18:10 need their own decision.
        (_gen("2019-12-09T18:10", "2025-11-27", product="AHI-L1b-FLDK/"),),
    ),
    "himawari9": lambda: HimawariMission(
        "himawari9", (_gen("2022-10-28", product="AHI-L1b-FLDK/", live=True),)
    ),
}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--mission", required=True, choices=sorted(MISSIONS))
    p.add_argument("--live", action="store_true", help="keep the live generation current")
    p.add_argument("--backfill", action="store_true", help="fill the history")
    p.add_argument(
        "--generations",
        nargs="*",
        help="only these generations: 'live' or a store suffix such as _2017-02-28",
    )
    p.add_argument(
        "--head-days",
        type=float,
        default=2.0,
        help="an empty live store starts this far back (default 2)",
    )
    p.add_argument("--lookback-hours", type=float, default=48.0)
    p.add_argument(
        "--backfill-minutes",
        type=float,
        default=20.0,
        help="history between live passes (default 20)",
    )
    p.add_argument("--poll-seconds", type=float, default=300.0)
    p.add_argument(
        "--processes", type=int, default=int(os.environ.get("GEO_VIRTUAL_OPEN_PROCESSES", "4") or 4)
    )
    p.add_argument("--threads", type=int, default=DEFAULT_THREADS)
    p.add_argument(
        "--scratch",
        default=os.environ.get("GEO_RES_SCRATCH", str(Path(tempfile.gettempdir()) / "geo_res")),
    )
    p.add_argument("--root", default=STORE_ROOT)
    p.add_argument("--local-root", help="write the stores under this local directory")
    p.add_argument("--ledger-dir", default=str(Path.home() / "backfill-logs" / "geo_res"))
    p.add_argument("--once", action="store_true", help="one pass, then exit")
    p.add_argument(
        "--fill-orbits-only",
        action="store_true",
        help="fill the per-scan position arrays of rows already written, then exit",
    )
    p.add_argument(
        "--no-fill-orbits",
        action="store_true",
        help="do not fill missing per-scan positions at start",
    )
    args = p.parse_args(argv)
    if not (args.live or args.backfill or args.fill_orbits_only):
        p.error("give --live and/or --backfill, or --fill-orbits-only")
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
