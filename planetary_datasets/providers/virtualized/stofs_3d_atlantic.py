r"""NOAA STOFS-3D-Atlantic as virtual Icechunk stores.

Source: the anonymous NOAA Open Data Dissemination bucket ``s3://noaa-nos-stofs3d-pds``
(us-east-1), prefix ``STOFS-3D-Atl/``. STOFS-3D-Atlantic is NOAA's SCHISM 3-D surge, tide,
temperature, salinity and current model of the US East Coast, Gulf of Mexico and Caribbean: one
cycle a day (12z), a 24 h nowcast and a 48 h (v1) or 96 h (v2) forecast, on an unstructured
grid of 2.65 M (v1), 2.93 M (v2) or 3.05 M (v3) nodes with 49 vertical layers. Cycles sit under
``STOFS-3D-Atl/stofs_3d_atl.YYYYMMDD/`` from 2023-01-12. Nothing is copied: each store holds
Icechunk virtual references, by byte range, to the native netCDF files.

Stores. One per product version (:data:`VERSIONS`), under ``bkr/marine/``; a version is a mesh
and a forecast length, so no store mixes either. The three meshes match the bucket's
``staticfiles/v1.1``, ``v2.1`` and ``v3.1`` (``hgrid.gr3`` headers: 5,137,229 elements and
2,654,153 nodes; 5,654,157 and 2,926,236; 5,872,610 and 3,052,121):

* ``stofs_3d_atlantic_v1``: 2023-01-12 to 2024-05-13, 2,654,153 nodes, 48 h forecasts,
  uncompressed HDF5 (``fields.<var>_{nowcast,forecast_day1,forecast_day2}.nc``).
* ``stofs_3d_atlantic_v2``: 2024-05-14 to 2026-08-16, 2,926,236 nodes, 96 h forecasts, gzip HDF5
  in 12 h segments (``fields.<var>_{n001_012 ... f085_096}.nc``).
* ``stofs_3d_atlantic_v3``: from 2026-08-17, 3,052,121 nodes, same files plus
  ``fields.diffusivity`` and ``fields.verticalVelocity``.

Inside a store, one group per file kind (``fields_temperature``, ``field2d``, ``points_cwl``,
``station_profile`` ...) and in it one subgroup per source encoding (``e1``, ``e2`` ...).
NOAA changes a file's format, codecs, chunking, output count or station table from time to time
while the mesh stays, and a Zarr array holds one encoding, so each run of cycles sharing one
gets its own subgroup. The kind group's ``encodings`` attribute lists them;
:func:`open_stofs_3d` joins them. A cycle that arrives after later cycles are held goes to a
sibling ``late`` subgroup of the kind, in the same layout, never reordering what is written.
In each subgroup:

* 3-D fields (``fields_temperature``, ``fields_salinity``, ``fields_horizontalVelX``,
  ``fields_horizontalVelY``, ``fields_zCoordinates``, and in v3 ``fields_diffusivity`` and
  ``fields_verticalVelocity``): ``(init_time, step, node, layer)``, chunked as the source.
* ``fields_out2d``: the 2-D fields on the SCHISM grid (``elevation``, wind, pressure, depth
  averaged velocity, dry flags on nodes, faces and sides) as ``(init_time, step, node)``,
  ``(init_time, step, face)`` or ``(init_time, step, edge)``.
* ``field2d``: the NOAA ADCIRC-like triangular-grid product (elevation, surface and bottom
  temperature, salinity and velocity) as ``(init_time, step, node)``.
* ``fields_cwl_maxele``: the per-cycle maximum water level as ``(init_time, node)``.
* ``points_*``: station series as ``(init_time, step, station)``; ``station_profile``: station
  profiles as ``(init_time, step, station, layer)``; both with their station table.

``step`` is the output index within a cycle, not a lead time (step 0 is the first nowcast
output, 23 h before the 12z cycle time); ``valid_time(init_time, step)`` holds each output's time
as the file states it. The nowcast and forecast pieces of a cycle are joined along time. No cycle
is dropped: cycles missing a file are listed, one entry per cycle with its reason, in the kind
group's ``skipped_cycles``.

The grid (nodes, faces, sides, the vertical layer index) is in the ``mesh`` group and the
triangular grid of ``field2d`` in ``mesh_field2d``, each referenced once from the version's
first file. Nothing is regridded or masked.

Not referenced: the ``schout_adcirc_*.nc`` files (ADCIRC-format re-exports of the same model
output), ``rerun/``, the GRIB2, GPKG, SHEF and other GIS products, and ``para/``,
``post_processing/``, ``coastline/`` and ``staticfiles/``.

Licence: NOAA NODD, "open to the public and can be used as desired"; NOAA requests attribution
and no implied endorsement. Cite: Office of Coast Survey; National Centers for Environmental
Prediction (2023). NOAA Three-dimensional Surge and Tide Operational Forecast System for the
Atlantic Basin (STOFS-3D-Atlantic). NOAA. https://doi.org/10.25923/v4kp-ee47

    python -m planetary_datasets.providers.virtualized.stofs_3d_atlantic \
        --version stofs_3d_atlantic_v2 --start 2026-12-01 --end 2026-12-27 --verify
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import random
import re
import sys
import time
import warnings
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Callable, Iterable, Sequence

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.ref_checksums import checksum_time, listing_time
from planetary_datasets.providers.virtualized.patmosx_cdr import _safe_attrs

BUCKET = "noaa-nos-stofs3d-pds"
REGION = "us-east-1"
CONTAINER = f"s3://{BUCKET}/"
ROOT = "STOFS-3D-Atl"
FILE_PREFIX = "stofs_3d_atl"
CYCLE = "12"
#: Cycles per manifest split and per commit: one month of one cycle a day.
SPLIT_CYCLES = 31
#: Cycles opened (and held in memory) at once.
OPEN_BATCH = 8
#: Source request timeouts and idle-connection limits; a stalled range read fails and is retried.
CLIENT_OPTIONS = {
    "timeout": "120s",
    "connect_timeout": "20s",
    "pool_idle_timeout": "30s",
    "pool_max_idle_per_host": "8",
}
#: Timeout of the Icechunk virtual-chunk store, in seconds.
CHUNK_STORE_TIMEOUT = 120
USER_AGENT = "planetary-datasets (stofs-3d-atlantic)"
LICENSE = (
    "NOAA data disseminated through NODD are open to the public and can be used as desired; "
    "NOAA requests attribution and no implied endorsement"
)
CITATION = (
    "Office of Coast Survey; National Centers for Environmental Prediction (2023). NOAA "
    "Three-dimensional Surge and Tide Operational Forecast System for the Atlantic Basin "
    "(STOFS-3D-Atlantic). National Oceanic and Atmospheric Administration. "
    "https://doi.org/10.25923/v4kp-ee47"
)
#: Whole seconds with an explicit missing value, so appends never round a time.
TIME_ENCODING = {
    "units": "seconds since 1970-01-01T00:00:00",
    "dtype": "int64",
    "_FillValue": int(np.iinfo("int64").min),
}
#: Source dimension names mapped to the store's.
RENAME_DIMS = {
    "nSCHISM_hgrid_node": "node",
    "nSCHISM_hgrid_face": "face",
    "nSCHISM_hgrid_edge": "edge",
    "nSCHISM_vgrid_layers": "layer",
    "nMaxSCHISM_hgrid_face_nodes": "face_vertex",
    "siglay": "layer",
    "time": "step",
}
#: Dimensions whose sizes define a file's structure.
STRUCTURE_DIMS = ("node", "face", "edge", "layer", "nele", "station", "time")
#: Station table variables of the point and profile files (names; longitude; latitude).
STATION_VARIABLES = ("station_name", "x", "y", "lon", "lat", "depth")
#: Variables of a maxima file that are the grid, not maxima.
MAXIMA_STATIC = frozenset({"x", "y", "depth", "node", "crs", "SCHISM_hgrid"})
#: Largest compact dataset (HDF5 stores these in the object header) loaded inline.
COMPACT_LIMIT = 2**20


@dataclass(frozen=True)
class Kind:
    """One file kind of a version: the files that make up one cycle of it.

    Attributes:
        name: Kind id (``fields.temperature``); its group is :func:`group_name`.
        files: File names (after ``stofs_3d_atl.t12z.``), in time order.
        first: First day the kind exists, or None for the whole version.
        optional: Whether NOAA writes it only on some days (a missing file is not a fault).
    """

    name: str
    files: tuple[str, ...]
    first: datetime.date | None = None
    optional: bool = False


@dataclass(frozen=True)
class Version:
    """One product version: a store, the days it covers and the kinds it references.

    Attributes:
        name: Version id, also the store name.
        first: First day of the version.
        last: Last day of the version, or None while it is current.
        nodes: Mesh node count, checked on every file.
        layers: Vertical layer count, checked on every 3-D file.
        kinds: File kinds referenced.
        model: What distinguishes the version (the model version attribute).
    """

    name: str
    first: datetime.date
    last: datetime.date | None
    nodes: int
    layers: int
    kinds: tuple[Kind, ...]
    model: str

    @property
    def kind_names(self) -> tuple[str, ...]:
        """The kinds, in order."""
        return tuple(k.name for k in self.kinds)

    def kind(self, name: str) -> Kind:
        """The :class:`Kind` called ``name``."""
        for kind in self.kinds:
            if kind.name == name:
                return kind
        raise KeyError(f"no kind {name!r} in {self.name}")

    @property
    def store_prefix(self) -> str:
        """Store location under the bucket."""
        return f"bkr/marine/{self.name}.icechunk"

    def holds(self, init: np.datetime64) -> bool:
        """Whether the cycle at ``init`` belongs to this version."""
        if init < init_time(self.first):
            return False
        return self.last is None or init <= init_time(self.last)

    def key(self, day: datetime.date, name: str) -> str:
        """Object key of file ``name`` of the cycle of ``day``."""
        stamp = day.strftime("%Y%m%d")
        return f"{ROOT}/{FILE_PREFIX}.{stamp}/{FILE_PREFIX}.t{CYCLE}z.{name}"


V1_PIECES = ("nowcast", "forecast_day1", "forecast_day2")
V2_PIECES = ("n001_012", "n013_024") + tuple(f"f{lo:03d}_{lo + 11:03d}" for lo in range(1, 96, 12))
FIELD_VARIABLES = (
    "horizontalVelX",
    "horizontalVelY",
    "salinity",
    "temperature",
    "zCoordinates",
)
#: Fields NOAA added to the 3-D set with the v3 mesh.
V3_FIELD_VARIABLES = ("diffusivity", "verticalVelocity")
V2_FIRST = datetime.date(2024, 5, 14)
V3_FIRST = datetime.date(2026, 8, 17)


def _kinds(pieces: tuple[str, ...], v2: bool, v3: bool = False) -> tuple[Kind, ...]:
    def fields(var: str) -> tuple[str, ...]:
        return tuple(f"fields.{var}_{piece}.nc" for piece in pieces)

    out = [Kind("fields.out2d", fields("out2d"))]
    out += [Kind(f"fields.{var}", fields(var)) for var in FIELD_VARIABLES]
    if v3:
        out += [Kind(f"fields.{v}", fields(v)) for v in V3_FIELD_VARIABLES]
    if v2:
        field2d = tuple(f"field2d_{piece}.nc" for piece in pieces)
    else:
        field2d = ("n001_024.field2d.nc", "f001_024.field2d.nc", "f025_048.field2d.nc")
    out += [
        Kind("field2d", field2d),
        Kind("fields.cwl.maxele", ("fields.cwl.maxele.nc",)),
        Kind("points.cwl", ("points.cwl.nc",)),
        Kind("points.cwl.temp.salt.vel", ("points.cwl.temp.salt.vel.nc",)),
        Kind("station.profile", ("ncast.station.profile.nc", "fcast.station.profile.nc")),
    ]
    if v2:
        out.append(Kind("points.autoval.cwl", ("points.autoval.cwl.nc",), optional=True))
    return tuple(out)


VERSIONS: tuple[Version, ...] = (
    Version(
        name="stofs_3d_atlantic_v1",
        first=datetime.date(2023, 1, 12),
        last=datetime.date(2024, 5, 13),
        nodes=2654153,
        layers=49,
        kinds=_kinds(V1_PIECES, v2=False),
        model="STOFS-3D-Atlantic v1.1: SCHISM v10, 2,654,153 nodes, 24 h nowcast + 48 h forecast",
    ),
    Version(
        name="stofs_3d_atlantic_v2",
        first=V2_FIRST,
        last=V3_FIRST - datetime.timedelta(days=1),
        nodes=2926236,
        layers=49,
        kinds=_kinds(V2_PIECES, v2=True),
        model="STOFS-3D-Atlantic v2.1: SCHISM v10, 2,926,236 nodes, 24 h nowcast + 96 h forecast",
    ),
    Version(
        name="stofs_3d_atlantic_v3",
        first=V3_FIRST,
        last=None,
        nodes=3052121,
        layers=49,
        kinds=_kinds(V2_PIECES, v2=True, v3=True),
        model="STOFS-3D-Atlantic v3.1: SCHISM v10, 3,052,121 nodes, 24 h nowcast + 96 h forecast",
    ),
)


def version_named(name: str) -> Version:
    """The :class:`Version` called ``name``."""
    for version in VERSIONS:
        if version.name == name:
            return version
    raise KeyError(f"no STOFS-3D version {name!r}; known: {[v.name for v in VERSIONS]}")


def group_name(kind: str) -> str:
    """Zarr group of a file kind: ``fields.cwl.maxele`` -> ``fields_cwl_maxele``."""
    return kind.replace(".", "_")


def is_maximum(kind: str) -> bool:
    """Whether a kind holds per-cycle maxima rather than a time series."""
    return bool(re.search(r"\.max[a-z]*$", kind))


def is_points(kind: str) -> bool:
    """Whether a kind is a station series or profile."""
    return kind.startswith("points") or kind.startswith("station")


def init_time(day: datetime.date) -> np.datetime64:
    """Cycle time of the 12z cycle of ``day``."""
    return np.datetime64(f"{day.isoformat()}T{CYCLE}:00", "ns")


def make_registry(store=None):
    """Object-store registry for the anonymous bucket (or ``store``, in tests)."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import S3Store

    if store is None:
        store = S3Store(BUCKET, region=REGION, skip_signature=True, client_options=CLIENT_OPTIONS)
    return ObjectStoreRegistry({CONTAINER: store})


def virtual_config(store=None, split_cycles: int = SPLIT_CYCLES):
    """Repository config: the source bucket as a virtual chunk container, manifests split.

    Manifests are split along ``init_time`` every ``split_cycles`` cycles, so a commit
    rewrites only the split it appends to rather than every reference of the array. The chunk
    store carries a stream timeout.
    """
    import icechunk

    from planetary_datasets.providers.noaa_cdr_lai_fapar import virtual_config as base

    config = base(
        CONTAINER,
        store
        or icechunk.s3_store(
            region=REGION, anonymous=True, network_stream_timeout_seconds=CHUNK_STORE_TIMEOUT
        ),
    )
    split = icechunk.ManifestSplittingConfig.from_dict(
        {
            icechunk.ManifestSplitCondition.AnyArray(): {
                icechunk.ManifestSplitDimCondition.DimensionName("init_time"): split_cycles
            }
        }
    )
    config.manifest = icechunk.ManifestConfig(splitting=split)
    return config


def _retryable(exc: BaseException) -> bool:
    """Whether ``exc`` is a transient failure: 429, 5xx, a timeout or a dropped connection."""
    import icechunk
    from obstore.exceptions import BaseError, NotFoundError

    if isinstance(exc, (FileNotFoundError, NotFoundError, icechunk.ConflictError)):
        return False
    if isinstance(exc, (TimeoutError, ConnectionError)):
        return True
    text = str(exc).lower()
    if re.search(
        r"\b(404|403|401)\b|not ?found|no such key|truncat|unexpected eof|corrupt|"
        r"not an hdf5|bad (magic|signature)|unable to (open|read)",
        text,
    ):
        return False
    if isinstance(exc, (BaseError, icechunk.IcechunkError, OSError)):
        return bool(
            re.search(
                r"\b(429|5\d\d)\b|timed? ?out|timeout|connect|reset|broken pipe|slow ?down|"
                r"temporar|unavailable",
                text,
            )
        )
    return False


def _with_retries(read: Callable, attempts: int = 5, base: float = 1.0, cap: float = 30.0):
    """``read()``, retried with full-jitter backoff on transient storage errors only.

    A missing object (404) and an Icechunk ``ConflictError`` fail at once.
    """
    for attempt in range(1, attempts + 1):
        try:
            return read()
        except Exception as exc:
            if attempt == attempts or not _retryable(exc):
                raise
            delay = random.uniform(0, min(cap, base * 2**attempt))
            logger.warning(f"read failed ({type(exc).__name__}); retry {attempt} in {delay:.1f}s")
            time.sleep(delay)


class RangeFile:
    """A read-only seekable file over an object-store object, with an aligned block cache.

    h5py reads headers in many small, scattered ranges; whole 1 MiB blocks keep that to a few
    requests.

    Args:
        store: An obstore store.
        path: Object path in ``store``.
        block: Block size in bytes.
    """

    def __init__(self, store, path: str, block: int = 2**20, max_blocks: int = 256):
        """Open ``path`` in ``store`` (reads its size once)."""
        import obstore

        self._store, self._path, self._block = store, path, block
        self._max = max_blocks
        self._cache: dict[int, bytes] = {}
        self._pos = 0
        self.size = int(obstore.head(store, path)["size"])

    def readable(self) -> bool:
        """Always true."""
        return True

    def seekable(self) -> bool:
        """Always true."""
        return True

    def tell(self) -> int:
        """Current offset."""
        return self._pos

    def seek(self, offset: int, whence: int = 0) -> int:
        """Move to ``offset`` (``whence`` 0 start, 1 current, 2 end)."""
        base = (0, self._pos, self.size)[whence]
        self._pos = base + offset
        return self._pos

    def _get(self, index: int) -> bytes:
        import obstore

        if index not in self._cache:
            if len(self._cache) >= self._max:
                self._cache.pop(next(iter(self._cache)))
            start = index * self._block
            length = min(self._block, self.size - start)
            self._cache[index] = _with_retries(
                lambda: bytes(
                    obstore.get_range(self._store, self._path, start=start, length=length)
                )
            )
        return self._cache[index]

    def read(self, n: int = -1) -> bytes:
        """Read up to ``n`` bytes (all that remains when ``n`` is negative)."""
        end = self.size if n is None or n < 0 else min(self._pos + n, self.size)
        out = []
        pos = self._pos
        while pos < end:
            block = self._get(pos // self._block)
            lo = pos % self._block
            take = block[lo : lo + end - pos]
            out.append(take)
            pos += len(take)
        self._pos = pos
        return b"".join(out)

    def readinto(self, buffer) -> int:
        """Fill ``buffer`` from the current offset; returns the bytes read."""
        data = self.read(len(buffer))
        buffer[: len(data)] = data
        return len(data)

    def close(self) -> None:
        """Drop the cache."""
        self._cache.clear()


def _range_file(url: str, registry) -> RangeFile:
    store, path = registry.resolve(url)
    return RangeFile(store, path)


def _magic(url: str, registry) -> bytes:
    """First four bytes of ``url``: ``CDF`` for classic netCDF, ``HDF`` for netCDF-4."""
    import obstore

    store, path = registry.resolve(url)
    return bytes(_with_retries(lambda: obstore.get_range(store, path, start=0, length=4)))


def compact_datasets(url: str, registry) -> dict[str, int]:
    """HDF5 datasets of ``url`` stored in compact layout, with their byte sizes.

    A compact dataset lives in the object header, not in a chunk a reference can address, so
    it must be loaded inline.
    """
    import h5py

    found: dict[str, int] = {}

    def visit(name, obj):
        if isinstance(obj, h5py.Dataset):
            layout = obj.id.get_create_plist().get_layout()
            if layout == h5py.h5d.COMPACT:
                found[name.rsplit("/", 1)[-1]] = int(obj.size * obj.dtype.itemsize)

    with h5py.File(_range_file(url, registry), "r") as src:
        src.visititems(visit)
    return found


def load_compact(ds: xr.Dataset, url: str, registry, names: Sequence[str]) -> xr.Dataset:
    """``ds`` with the compact datasets ``names`` replaced by their values read with h5py.

    VirtualiZarr's loadable path returns zeros for compact-layout datasets (they have no chunk
    to read), so their values are read here and decoded as xarray decodes a loaded variable.
    """
    import h5py

    present = [n for n in names if n in ds.variables]
    if not present:
        return ds
    with h5py.File(_range_file(url, registry), "r") as src:
        raw = {
            n: xr.Variable(ds[n].dims, _with_retries(lambda n=n: src[n][...]), ds[n].attrs)
            for n in present
        }
    decoded = xr.decode_cf(xr.Dataset(raw))
    out = ds.drop_vars(present)
    return out.assign_coords(
        {n: decoded[n] for n in present if n in ds.coords or n in ds.dims}
    ).assign({n: decoded[n] for n in present if n not in ds.coords and n not in ds.dims})


def open_file(url: str, kind: str, registry) -> xr.Dataset:
    """Virtual dataset of one native file, with ``time``, station tables and compact data loaded.

    Raises:
        ValueError: when an HDF5 dataset in compact layout cannot be loaded inline.
    """
    from virtualizarr import open_virtual_dataset
    from virtualizarr.parsers import HDFParser, NetCDF3Parser

    classic = _magic(url, registry).startswith(b"CDF")
    compact = {} if classic else _with_retries(lambda: compact_datasets(url, registry))
    big = {name: size for name, size in compact.items() if size > COMPACT_LIMIT}
    if big:
        raise ValueError(f"{url}: compact datasets too large to load inline: {big}")
    loadable = ["time", *compact]
    if is_points(kind):
        loadable += list(STATION_VARIABLES)
    parser = NetCDF3Parser() if classic else HDFParser()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        ds = open_virtual_dataset(
            url, registry=registry, parser=parser, loadable_variables=list(dict.fromkeys(loadable))
        )
    ds = load_compact(ds, url, registry, list(compact))
    ds.attrs["source_format"] = "netcdf3" if classic else "hdf5"
    loaded = {name for name in ds.variables if not hasattr(ds[name].data, "manifest")}
    missing = [name for name in compact if name in ds.variables and name not in loaded]
    if missing:
        raise ValueError(f"{url}: compact datasets left virtual: {missing}")
    return ds


def open_cycle(urls: Sequence[str], kind: str, registry) -> xr.Dataset:
    """One cycle of ``kind``: its files opened and joined along ``time``."""
    parts = [_with_retries(lambda u=u: open_file(u, kind, registry)) for u in urls]
    if len(parts) == 1:
        return parts[0]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return xr.concat(
            parts,
            dim="time",
            coords="minimal",
            data_vars="minimal",
            compat="override",
            combine_attrs="drop_conflicts",
        )


def _dynamic(ds: xr.Dataset, kind: str) -> list[str]:
    """Names of the variables a cycle contributes (time-dependent; for maxima, the maxima)."""
    if is_maximum(kind):
        return [n for n in ds.data_vars if n not in MAXIMA_STATIC and n != "time"]
    return [n for n in ds.data_vars if "time" in ds[n].dims and n != "time"]


def structure(ds: xr.Dataset, kind: str) -> dict:
    """What must stay equal between the cycles of one group: sizes, dtypes, chunks, codecs."""
    renamed = {RENAME_DIMS.get(d, d): int(n) for d, n in ds.sizes.items()}
    out: dict = {"dims": {d: renamed[d] for d in STRUCTURE_DIMS if d in renamed}}
    for name in sorted(_dynamic(ds, kind)):
        var = ds[name]
        meta = getattr(var.data, "metadata", None)
        out[name] = {
            "dtype": str(var.dtype),
            "chunks": list(meta.chunks) if meta is not None else None,
            "codecs": [c.to_dict() for c in meta.codecs] if meta is not None else None,
        }
    return out


def station_table(ds: xr.Dataset) -> xr.Dataset:
    """The station table of a points or profile file (names as strings)."""
    names = ds["station_name"].values
    if names.ndim == 2:
        names = np.array([b"".join(row) for row in names])
    names = np.array(
        [(n.decode("ascii", "replace") if isinstance(n, bytes) else str(n)) for n in names]
    )
    names = np.array([n.replace("\x00", " ").strip() for n in names])
    lon = "x" if "x" in ds else "lon"
    lat = "y" if "y" in ds else "lat"
    table = {
        "station_name": (("station",), names.astype(str)),
        "station_x": (("station",), ds[lon].values.astype("float64")),
        "station_y": (("station",), ds[lat].values.astype("float64")),
    }
    if "depth" in ds:
        table["station_depth"] = (("station",), ds["depth"].values.astype("float64"))
    return xr.Dataset(table)


def station_hash(table: xr.Dataset) -> str:
    """Digest of a station table (names and positions), to compare tables cheaply."""
    digest = hashlib.sha256()
    digest.update("\n".join(table["station_name"].values.tolist()).encode())
    for name in ("station_x", "station_y", "station_depth"):
        if name in table:
            digest.update(np.ascontiguousarray(table[name].values).tobytes())
    return digest.hexdigest()


def _clean_attrs(*nodes) -> None:
    for node in nodes:
        safe = _safe_attrs(node.attrs)
        node.attrs.clear()
        node.attrs.update(safe)


def cycle_dataset(ds: xr.Dataset, kind: str, init: np.datetime64) -> xr.Dataset:
    """One cycle of one kind, as ``(init_time, step, ...)`` (maxima: ``(init_time, node)``)."""
    out = ds[_dynamic(ds, kind)].drop_vars("time", errors="ignore")
    out = out.rename({d: RENAME_DIMS[d] for d in out.dims if d in RENAME_DIMS and d != "time"})
    out = out.drop_vars([c for c in out.coords if c not in out.dims], errors="ignore")
    if is_maximum(kind):
        window = ds["time"].values.astype("datetime64[ns]") if "time" in ds else None
        out = out.expand_dims(init_time=[init])
        if window is not None:
            out = out.assign_coords(window_time=(("init_time", "bound"), window.reshape(1, -1)))
    else:
        valid = ds["time"].values.astype("datetime64[ns]")
        out = out.rename_dims(time="step")
        out = out.assign_coords(step=np.arange(valid.size, dtype="int32"))
        out = out.expand_dims(init_time=[init])
        out = out.assign_coords(valid_time=(("init_time", "step"), valid.reshape(1, -1)))
    _clean_attrs(out, *out.variables.values())
    for name in ("init_time", "valid_time", "window_time"):
        if name in out.coords:
            out[name].encoding = dict(TIME_ENCODING)
    return out


def _group_attrs(version: Version, kind: str, sig: dict) -> dict:
    files = version.kind(kind).files
    return {
        "title": f"{version.name} {kind} (virtual references)",
        "source_kind": kind,
        "source_pattern": f"{CONTAINER}{ROOT}/{FILE_PREFIX}.YYYYMMDD/{FILE_PREFIX}.t{CYCLE}z.*",
        "source_files": json.dumps(list(files)),
        "structure": json.dumps(sig, sort_keys=True),
        "step_note": (
            "step is the output index within the cycle, not a lead time; valid_time holds "
            "each output's time as the file states it"
        ),
    }


def root_attrs(version: Version) -> dict:
    """Store-level attributes of ``version``."""
    return {
        "title": f"NOAA {version.model} (virtual references)",
        "source": f"{CONTAINER}{ROOT}/ (NOAA Open Data Dissemination)",
        "source_url": "https://registry.opendata.aws/noaa-stofs3d/",
        "license": LICENSE,
        "attribution": CITATION,
        "version": version.name,
        "model_version": version.model,
        "version_first_cycle": str(init_time(version.first))[:16],
        "version_last_cycle": (str(init_time(version.last))[:16] if version.last else "current"),
        "mesh_nodes": version.nodes,
        "vertical_layers": version.layers,
        "virtual_source": f"chunks reference {CONTAINER} by byte range; no data copied",
        "excluded": (
            "schout_adcirc_*.nc (ADCIRC-format re-exports of the same output), rerun/, GRIB2, "
            "GPKG and SHEF products"
        ),
    }


def _open_group(session, path: str):
    import zarr

    try:
        return zarr.open_group(session.store, path=path, mode="r")
    except (FileNotFoundError, KeyError, zarr.errors.GroupNotFoundError):
        return None


def ensure_root(repo, version: Version) -> None:
    """Write the store attributes and the first ``revisions`` entry when the store is new."""
    import icechunk
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    if "revisions" in root.attrs:
        return
    root.update_attributes(
        {
            **root_attrs(version),
            "revisions": json.dumps(
                [
                    {
                        "date": datetime.date.today().isoformat(),
                        "snapshot_before": None,
                        "change": "store created: references appended oldest first",
                    }
                ]
            ),
        }
    )
    session.commit(f"{version.name}: store attributes", rebase_with=icechunk.ConflictDetector())


def mesh_fingerprint(url: str, registry, names: Sequence[str]) -> dict:
    """Lengths and a digest of the grid arrays ``names`` of the file at ``url``."""
    import h5py

    digest = hashlib.sha256()
    sizes = {}
    with h5py.File(_range_file(url, registry), "r") as src:
        for name in names:
            if name in src:
                values = _with_retries(lambda n=name: src[n][...])
                sizes[name] = list(values.shape)
                digest.update(np.ascontiguousarray(values).tobytes())
    return {"shapes": sizes, "sha256": digest.hexdigest()}


#: Grid arrays hashed to tell two meshes apart (positions, depth and the element table).
FINGERPRINT_VARIABLES = {
    "mesh": ("SCHISM_hgrid_node_x", "SCHISM_hgrid_node_y", "depth", "SCHISM_hgrid_face_nodes"),
    "mesh_field2d": (
        "SCHISM_hgrid_node_x",
        "SCHISM_hgrid_node_y",
        "SCHISM_hgrid_face_nodes",
        "x",
        "y",
        "element",
        "depth",
    ),
}


def write_mesh(
    repo, version: Version, url: str, registry, group: str = "mesh", kind: str = "fields.out2d"
) -> bool:
    """Reference the grid of ``url`` into ``group`` once; returns whether it was written.

    When ``group`` exists, the file's grid must match it (shapes and a digest of its positions)
    or this raises, so one store never holds two meshes.

    Raises:
        ValueError: when the grid differs from the version's node count or the existing grid.
    """
    import icechunk

    session = repo.writable_session("main")
    existing = _open_group(session, group)
    fingerprint = mesh_fingerprint(url, registry, FINGERPRINT_VARIABLES[group])
    if existing is not None:
        want = json.loads(existing.attrs["fingerprint"])
        if want != fingerprint:
            raise ValueError(f"{url}: grid differs from the store's {group} group")
        return False
    ds = open_file(url, kind, registry)
    nodes = int(ds.sizes.get("nSCHISM_hgrid_node", ds.sizes.get("node", 0)))
    if nodes != version.nodes:
        raise ValueError(f"{url}: {nodes} nodes, expected {version.nodes}")
    mesh = ds[[n for n in ds.variables if "time" not in ds[n].dims and n != "time"]]
    mesh = mesh.drop_vars(["time", "SCHISM_hgrid"], errors="ignore")
    mesh = mesh.rename({d: RENAME_DIMS[d] for d in mesh.dims if d in RENAME_DIMS})
    _clean_attrs(mesh, *mesh.variables.values())
    mesh.attrs.update(
        {
            "title": f"{version.name} native {group}",
            "mesh_source": url,
            "fingerprint": json.dumps(fingerprint),
        }
    )
    mesh.vz.to_icechunk(session.store, group=group)
    session.commit(f"{version.name}: {group} from {url}", rebase_with=icechunk.ConflictDetector())
    return True


def _same_skip(old: dict, new: dict) -> bool:
    """Whether skipped entries ``old`` and ``new`` state the same reason and missing files."""
    return old.get("reason") == new.get("reason") and old.get("missing") == new.get("missing")


def _record_skipped(group, entries: Sequence[dict]) -> None:
    """Merge ``entries`` into ``group``'s ``skipped_cycles``: one per ``init_time``."""
    held = {e["init_time"]: e for e in json.loads(group.attrs.get("skipped_cycles", "[]"))}
    for entry in entries:
        old = held.get(entry["init_time"])
        if old is not None and _same_skip(old, entry):
            entry = old
        elif old is not None:
            past = [*old.get("previous", []), {k: v for k, v in old.items() if k != "previous"}]
            entry = {**entry, "previous": past}
        held[entry["init_time"]] = entry
    group.attrs["skipped_cycles"] = json.dumps([held[k] for k in sorted(held)])


def _resolve_skipped(group, inits: Sequence[np.datetime64], written_at: str) -> None:
    """Mark skipped entries of cycles now written with ``resolved_by``; none is deleted."""
    entries = json.loads(group.attrs.get("skipped_cycles", "[]"))
    done = {str(t)[:16] for t in inits}
    changed = False
    for entry in entries:
        if entry["init_time"] in done and "resolved_by" not in entry:
            entry["resolved_by"] = {"init_time": entry["init_time"], "written_at": written_at}
            changed = True
    if changed:
        group.attrs["skipped_cycles"] = json.dumps(entries)


def encodings(session, base: str) -> list[dict]:
    """The encoding groups of kind group ``base``, oldest first (empty when none yet)."""
    group = _open_group(session, base)
    if group is None:
        return []
    return json.loads(group.attrs.get("encodings", "[]"))


def committed_inits(session, path: str, late: bool = True) -> np.ndarray:
    """``init_time`` values held by kind group ``path``, its ``late`` subgroup included."""
    held = [np.array([], dtype="datetime64[ns]")]
    for entry in encodings(session, path):
        sub = f"{path}/{entry['group']}"
        if _open_group(session, sub) is not None:
            held.append(xr.open_zarr(session.store, group=sub, consolidated=False).init_time.values)
    if late and _open_group(session, f"{path}/late") is not None:
        held.append(committed_inits(session, f"{path}/late"))
    return np.concatenate(held)


def _key(ds: xr.Dataset, kind: str) -> dict:
    """Everything that must be equal for two cycles to share an encoding group."""
    out = structure(ds, kind)
    out["format"] = ds.attrs.get("source_format", "hdf5")
    if is_points(kind):
        out["stations"] = station_hash(station_table(ds))
    return out


def _write_run(
    session, version: Version, kind: str, path: str, parts: list, new: bool, sig, listed_at=None
):
    """Write consecutive cycles of one encoding to group ``path``: create or append.

    ``listed_at`` becomes the references' checksum (see :func:`append_cycles`).
    """
    import zarr

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        ds = xr.concat(
            parts,
            dim="init_time",
            coords="minimal",
            data_vars="minimal",
            compat="override",
            combine_attrs="drop_conflicts",
        )
    ds.attrs = _group_attrs(version, kind, {k: v for k, v in sig.items() if k != "stations"})
    if new:
        ds.vz.to_icechunk(session.store, group=path, last_updated_at=listed_at)
        return
    held_coords = set(str(_open_group(session, path).attrs.get("coordinates", "")).split())
    static = [v for v in ds.variables if "init_time" not in ds[v].dims]
    ds.drop_vars(static).vz.to_icechunk(
        session.store, group=path, append_dim="init_time", last_updated_at=listed_at
    )
    written = zarr.open_group(session.store, path=path, mode="a")
    written.attrs["coordinates"] = " ".join(sorted(held_coords | set(ds.coords)))


def _check_cycle(version: Version, kind: str, init, urls, sig: dict) -> None:
    dims = sig["dims"]
    if "node" in dims and dims["node"] != version.nodes:
        raise ValueError(f"{urls[0]}: {dims['node']} nodes, not {version.nodes}")
    layered = kind.startswith("fields.") or kind == "station.profile"
    if "layer" in dims and layered and dims["layer"] != version.layers:
        raise ValueError(f"{urls[0]}: {dims['layer']} layers, not {version.layers}")


def append_cycles(
    repo,
    version: Version,
    kind: str,
    cycles: Sequence[tuple[np.datetime64, Sequence[str]]],
    registry,
    workers: int = 4,
    skipped: Sequence[dict] = (),
    base: str | None = None,
    listed_at: datetime.datetime | None = None,
    notes: str | None = None,
) -> int:
    """Append the cycles ``[(init_time, urls), ...]`` of one kind; returns the cycles appended.

    ``urls`` are a cycle's files in time order (:attr:`Kind.files`). Cycles already held are
    skipped, so a rerun is a no-op. Cycles later than the kind's last cycle are appended in
    one commit; a cycle that is not held but sits at or before it goes, time-sorted, to the
    sibling ``late`` subgroup in a second commit, so no written cycle is ever reordered.

    A kind group holds one subgroup per encoding (``e1``, ``e2`` ...). A cycle whose structure
    (format, output count, dtypes, chunks, codecs; for points, the station table) differs from
    the latest encoding's starts the next one, recorded in the group's ``encodings`` attribute.
    ``listed_at`` (when the files were listed, :attr:`Listing.listed_at`) is stored as every
    reference's checksum: reading a source object modified after it fails, which covers the
    minutes between listing and writing. Without it the write time is used.

    ``skipped`` lists cycles missing a file, recorded (one entry per ``init_time``, with its
    reason) in the kind group's ``skipped_cycles`` attribute.

    Raises:
        ValueError: when a cycle is outside the version or a file's node or layer count differs
            from the version's.
    """
    base = base or group_name(kind)
    for init, urls in cycles:
        if not version.holds(init):
            raise ValueError(f"{urls[0]}: cycle {init} is outside {version.name}")
    session = repo.writable_session("main")
    recorded = _open_group(session, base)
    seen = json.loads(recorded.attrs.get("skipped_cycles", "[]")) if recorded else []
    skipped = [
        e
        for e in skipped
        if not any(o["init_time"] == e["init_time"] and _same_skip(o, e) for o in seen)
    ]
    held = set(committed_inits(session, base).tolist())
    todo = sorted((t, tuple(u)) for t, u in cycles if t.astype("datetime64[ns]").item() not in held)
    main = committed_inits(session, base, late=False)
    tail = main.max() if main.size else None
    late = [c for c in todo if tail is not None and c[0] < tail]
    todo = [c for c in todo if c not in late]
    if not todo and not late and not skipped:
        return 0
    appended = 0
    if todo or skipped:
        appended += _append_main(
            session, version, kind, base, todo, registry, workers, skipped, listed_at, notes
        )
    if late:
        for init, _ in late:
            logger.warning(f"{version.name} {kind}: late cycle {str(init)[:16]} -> {base}/late")
        appended += append_cycles(
            repo,
            version,
            kind,
            late,
            registry,
            workers,
            base=f"{base}/late",
            listed_at=listed_at,
            notes=notes or base,
        )
    return appended


def _append_main(
    session, version, kind, base, todo, registry, workers, skipped, listed_at=None, notes=None
) -> int:
    import icechunk
    import zarr

    root = zarr.open_group(session.store, path=base, mode="a")
    known = encodings(session, base)
    current = known[-1] if known else None
    run_parts: list = []
    run_new = False

    def prepare(item):
        init, urls = item
        ds = open_cycle(urls, kind, registry)
        return init, urls, ds, json.loads(json.dumps(_key(ds, kind), sort_keys=True))

    def flush():
        path = f"{base}/{current['group']}"
        _write_run(
            session, version, kind, path, run_parts, run_new, current["structure"], listed_at
        )

    for i in range(0, len(todo), OPEN_BATCH):
        with ThreadPoolExecutor(workers) as pool:
            batch = list(pool.map(prepare, todo[i : i + OPEN_BATCH]))
        for init, urls, ds, sig in batch:
            _check_cycle(version, kind, init, urls, sig)
            if current is None or sig != current["structure"]:
                if run_parts:
                    flush()
                current = {
                    "group": f"e{len(known) + 1}",
                    "first_init_time": str(init)[:16],
                    "first_file": urls[0],
                    "structure": sig,
                }
                known.append(current)
                run_parts, run_new = [], True
                if len(known) > 1:
                    logger.warning(
                        f"{version.name} {kind}: new encoding {current['group']} at {init}"
                    )
            part = cycle_dataset(ds, kind, init)
            if run_new and not run_parts and is_points(kind):
                table = station_table(ds)
                part = part.assign_coords(
                    {name: (("station",), table[name].values) for name in table.data_vars}
                )
            run_parts.append(part)
    if run_parts:
        flush()
    root.attrs["encodings"] = json.dumps(known)
    root.attrs["source_kind"] = kind
    notes_group = zarr.open_group(session.store, path=notes or base, mode="a")
    _resolve_skipped(notes_group, [t for t, _ in todo], datetime.date.today().isoformat())
    if skipped:
        _record_skipped(notes_group, list(skipped))
        for item in skipped:
            logger.warning(f"{version.name} {kind}: skipped cycle {item}")
    span = [str(t)[:13] for t, _ in todo] or [c["init_time"][:13] for c in skipped]
    session.commit(
        f"{version.name} {kind}: {span[0]}..{span[-1]} ({len(todo)} cycles, virtual)",
        rebase_with=icechunk.ConflictDetector(),
    )
    return len(todo)


@dataclass
class Listing:
    """Result of :func:`list_cycles`.

    Attributes:
        complete: ``{kind: [(init_time, urls), ...]}``, cycles with every file of the kind.
        skipped: ``{kind: [{init_time, reason, missing}, ...]}``, cycles missing a file.
        missing_days: Days in range with no folder in the bucket.
        unknown: Files found that belong to no kind (name -> count).
        listed_at: When the listing started (UTC, whole seconds); the references' checksum.
    """

    complete: dict
    skipped: dict
    missing_days: list
    unknown: dict
    listed_at: datetime.datetime | None = None


def list_cycles(version: Version, start: datetime.date, end: datetime.date, fs=None) -> Listing:
    """Cycles of ``version`` on ``[start, end]``: complete and incomplete, per kind."""
    if fs is None:
        import s3fs

        fs = s3fs.S3FileSystem(
            anon=True,
            client_kwargs={"region_name": REGION},
            config_kwargs={
                "connect_timeout": 20,
                "read_timeout": 120,
                "retries": {"max_attempts": 5, "mode": "adaptive"},
                "user_agent_extra": USER_AGENT,
            },
        )
    stamp = listing_time()  # just before listing; raised below to the newest object listed
    modified: list[datetime.datetime] = []
    start = max(start, version.first)
    end = min(end, version.last) if version.last else end
    pattern = re.compile(rf"^{FILE_PREFIX}\.t(?P<cycle>\d\d)z\.(?P<name>.+)$")
    owner = {name: kind for kind in version.kinds for name in kind.files}
    found: dict[str, dict[np.datetime64, dict[str, str]]] = {k.name: {} for k in version.kinds}
    days_seen, missing_days, unknown = [], [], {}
    for day in pd.date_range(start, end, freq="D").date:
        folder = f"{BUCKET}/{ROOT}/{FILE_PREFIX}.{day.strftime('%Y%m%d')}"
        try:
            keys = _with_retries(lambda f=folder: fs.ls(f, detail=True))
        except FileNotFoundError:
            missing_days.append(day.isoformat())
            logger.warning(f"{version.name}: no folder for {day}")
            continue
        days_seen.append(day)
        for entry in keys:
            key = entry["name"] if isinstance(entry, dict) else entry
            name = key.rsplit("/", 1)[-1]
            hit = pattern.match(name)
            if not hit or hit["name"] not in owner or hit["cycle"] != CYCLE:
                if name.endswith((".nc", ".tmp")) and not name.startswith("schout_adcirc"):
                    unknown[name.split(".", 2)[-1]] = unknown.get(name.split(".", 2)[-1], 0) + 1
                continue
            init = init_time(day)
            if version.holds(init):
                found[owner[hit["name"]].name].setdefault(init, {})[hit["name"]] = f"s3://{key}"
                if isinstance(entry, dict) and entry.get("LastModified"):
                    modified.append(entry["LastModified"])
    complete: dict = {}
    skipped: dict = {}
    for kind in version.kinds:
        complete[kind.name], skipped[kind.name] = [], []
        for day in days_seen:
            init = init_time(day)
            if kind.first and day < kind.first:
                continue
            files = found[kind.name].get(init, {})
            missing = [f for f in kind.files if f not in files]
            if not missing:
                complete[kind.name].append((init, tuple(files[f] for f in kind.files)))
                continue
            skipped[kind.name].append(
                {
                    "init_time": str(init)[:16],
                    "reason": "optional file absent" if kind.optional else "file missing",
                    "missing": missing,
                }
            )
    if unknown:
        logger.info(f"{version.name}: unreferenced files {unknown}")
    listed_at = checksum_time(max([stamp, *(checksum_time(m) for m in modified)]))
    return Listing(complete, skipped, missing_days, unknown, listed_at)


def resume_day(repo, version: Version, first_start: datetime.date | None = None) -> datetime.date:
    """Day to resume ``version`` from: the oldest per-kind resume point.

    Each kind resumes from the day of its own last cycle. A kind with no cycles resumes from
    ``first_start`` (forward-only runs) or else from its first day (the version's start, or the
    day the kind starts), so a kind that failed on its first run is never skipped past. Optional
    kinds (``points.autoval.cwl``) are left out while empty, since NOAA writes them on some days
    only.
    """
    session = repo.readonly_session("main")
    days = []
    for kind in version.kinds:
        held = committed_inits(session, group_name(kind.name))
        if held.size:
            days.append(held.max().astype("datetime64[D]").astype(datetime.date))
        elif not kind.optional:
            days.append(first_start or max(version.first, kind.first or version.first))
    return min(days) if days else (first_start or version.first)


def run(
    version: Version,
    start: datetime.date | None,
    end: datetime.date,
    kinds: Iterable[str] | None = None,
    chunk_cycles: int = SPLIT_CYCLES,
    workers: int = 4,
    repo=None,
    registry=None,
    fs=None,
    first_start: datetime.date | None = None,
) -> dict[str, int]:
    """Append every kind's cycles of ``[start, end]``; returns cycles appended per kind.

    ``start=None`` resumes from :func:`resume_day`; ``first_start`` is where kinds with no cycles
    begin (forward-only runs pass a recent day; without it they begin at the version's
    start). Run ``end`` at least a day behind the present: a cycle still being uploaded is
    recorded as skipped (one entry, marked ``resolved_by`` when it is written later) and not
    appended.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(version.store_prefix, config=virtual_config())
    registry = registry or make_registry()
    ensure_root(repo, version)
    if start is None:
        start = resume_day(repo, version, first_start)
    listing = list_cycles(version, start, end, fs=fs)
    if listing.missing_days:
        import zarr

        session = repo.writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        held = set(json.loads(root.attrs.get("missing_days", "[]")))
        root.attrs["missing_days"] = json.dumps(sorted(held | set(listing.missing_days)))
        session.commit(f"{version.name}: missing days", rebase_with=_conflict_detector())
    for group, kind in (("mesh", "fields.out2d"), ("mesh_field2d", "field2d")):
        source = listing.complete.get(kind) or []
        if source:
            write_mesh(repo, version, source[0][1][0], registry, group=group, kind=kind)
    totals = {}
    for kind in kinds or version.kind_names:
        items = listing.complete.get(kind, [])
        gaps = listing.skipped.get(kind, [])
        total = 0
        for i in range(0, max(len(items), 1), chunk_cycles):
            batch = items[i : i + chunk_cycles]
            last = i + chunk_cycles >= len(items)
            upto = None if last or not batch else batch[-1][0]
            mine = [c for c in gaps if upto is None or np.datetime64(c["init_time"]) <= upto]
            gaps = [c for c in gaps if c not in mine]
            total += append_cycles(
                repo,
                version,
                kind,
                batch,
                registry,
                workers,
                skipped=mine,
                listed_at=listing.listed_at,
            )
        totals[kind] = total
        logger.info(f"{version.name} {kind}: {total} cycle(s) appended")
    return totals


def _conflict_detector():
    import icechunk

    return icechunk.ConflictDetector()


_FS = None


def _source_fs():
    """One shared anonymous HTTPS filesystem for direct reads of the source."""
    global _FS
    if _FS is None:
        import aiohttp
        import fsspec

        _FS = fsspec.filesystem(
            "https",
            headers={"User-Agent": USER_AGENT},
            client_kwargs={
                "timeout": aiohttp.ClientTimeout(
                    total=None, connect=20, sock_connect=20, sock_read=120
                )
            },
        )
    return _FS


def https_url(key: str) -> str:
    """Public HTTPS URL of bucket object ``key``."""
    return f"https://{BUCKET}.s3.amazonaws.com/{key}"


def _open_source(url: str):
    """Open a source file for reading (HTTPS through the shared filesystem; local in tests)."""
    if url.startswith("file://") or url.startswith("/"):
        return open(url.removeprefix("file://"), "rb")
    return _source_fs().open(url, "rb", block_size=2**22, cache_type="blockcache")


def _past_end(index: tuple | None, n: int) -> bool:
    """Whether the leading integer index of ``index`` is beyond ``n`` outputs."""
    return bool(index) and isinstance(index[0], (int, np.integer)) and index[0] >= n


class _Source:
    """A source file open for direct reads, through h5py (netCDF-4) or netCDF4 (classic).

    Args:
        url: HTTPS URL (or ``file://`` path, in tests) of the file.
    """

    def __init__(self, url: str):
        """Open ``url`` and read its format from the first bytes."""
        self._file = _open_source(url)
        self.hdf = self._file.read(4).startswith(b"\x89HDF")
        self._file.seek(0)
        if self.hdf:
            import h5py

            self._src = h5py.File(self._file, "r")
        else:
            import netCDF4

            self._file.close()
            local = url.startswith(("file://", "/"))
            self._src = netCDF4.Dataset(
                url.removeprefix("file://") if local else f"{url}#mode=bytes"
            )

    def outputs(self) -> int:
        """Number of outputs along ``time`` (1 when the file has none)."""
        if self.hdf:
            return int(self._src["time"].shape[0]) if "time" in self._src else 1
        dims = self._src.dimensions
        return int(dims["time"].size) if "time" in dims else 1

    def has(self, var: str) -> bool:
        """Whether the file has variable ``var``."""
        return var in (self._src if self.hdf else self._src.variables)

    def read(self, var: str, index: tuple | None = None):
        """``var[index]`` (all of it when ``index`` is None), unmasked and unscaled."""
        if self.hdf:
            return self._src[var][index] if index else self._src[var][...]
        data = self._src[var]
        data.set_auto_maskandscale(False)
        return data[index] if index else data[:]

    def units(self, var: str) -> str:
        """The ``units`` attribute of ``var``."""
        raw = self._src[var].attrs["units"] if self.hdf else self._src[var].units
        return raw.decode() if isinstance(raw, bytes) else str(raw)

    def close(self) -> None:
        """Close the file."""
        self._src.close()
        if self.hdf:
            self._file.close()


_SOURCES: dict[str, _Source] = {}
#: Outputs along ``time`` of each source file seen, so a file is opened only when read.
_OUTPUT_COUNTS: dict[str, int] = {}
#: Source files kept open at once during a readback.
OPEN_SOURCES = 16


def _source(url: str) -> _Source:
    """The open :class:`_Source` of ``url``, from a small cache (one open per file)."""
    if url not in _SOURCES:
        while len(_SOURCES) >= OPEN_SOURCES:
            _SOURCES.pop(next(iter(_SOURCES))).close()
        _SOURCES[url] = _with_retries(lambda: _Source(url))
    return _SOURCES[url]


def close_sources() -> None:
    """Close every cached source file and forget their output counts."""
    _OUTPUT_COUNTS.clear()
    while _SOURCES:
        _SOURCES.pop(next(iter(_SOURCES))).close()


def _read_direct(url: str, var: str, index: tuple | None):
    """``var[index]`` of a source file, read directly without the references.

    Returns ``(outputs along time in the file, values)``; values are None when the first
    index is past the file's outputs.
    """
    n = _OUTPUT_COUNTS.get(url)
    if n is not None and _past_end(index, n):
        return n, None
    src = _source(url)
    n = _OUTPUT_COUNTS[url] = src.outputs()
    if _past_end(index, n):
        return n, None
    return n, src.read(var, index)


def _read_time(url: str) -> np.ndarray:
    """Output times of a source file, decoded from its ``time`` variable and units."""
    from xarray.coding.times import decode_cf_datetime

    src = _source(url)
    values = np.asarray(src.read("time"), dtype="f8")
    return decode_cf_datetime(values, src.units("time").replace(" UTC", "")).astype(
        "datetime64[ns]"
    )


def open_parts(store, kind: str, base: str | None = None) -> list[tuple[str, xr.Dataset]]:
    """The encoding groups of ``kind`` in ``store`` as ``[(path, dataset)]``, ``late`` included."""
    import zarr

    base = base or group_name(kind)
    try:
        root = zarr.open_group(store, path=base, mode="r")
    except (FileNotFoundError, KeyError, zarr.errors.GroupNotFoundError):
        return []
    parts = [
        (
            f"{base}/{e['group']}",
            xr.open_zarr(store, group=f"{base}/{e['group']}", consolidated=False),
        )
        for e in json.loads(root.attrs.get("encodings", "[]"))
    ]
    if "late" in root:
        parts += open_parts(store, kind, f"{base}/late")
    return parts


def _ok(record: dict) -> bool:
    return record["max_abs_diff"] == 0


def summarize(records: Sequence[dict]) -> dict:
    """Counts of checks and non-zero differences in readback ``records``."""
    return {
        "checks": len(records),
        "differences": sum(not _ok(r) for r in records),
        "max_abs_diff": max((r["max_abs_diff"] for r in records), default=0.0),
    }


def _diff(mine, theirs) -> float:
    """Largest absolute difference; NaN against a number, or other shapes, is ``inf``."""
    a = np.asarray(mine, dtype="f8")
    b = np.asarray(theirs, dtype="f8")
    if a.shape != b.shape:
        return float("inf")
    nan_a, nan_b = np.isnan(a), np.isnan(b)
    if (nan_a != nan_b).any():
        return float("inf")
    both = ~nan_a
    return float(np.max(np.abs(a[both] - b[both]), initial=0.0))


def readback(
    store,
    version: Version,
    samples: int = 2,
    seed: int = 0,
    width: int = 2000,
    source_url: Callable[[str], str] = https_url,
    kinds: Iterable[str] | None = None,
) -> list[dict]:
    """Compare values read through ``store`` with the source files read directly.

    For every group of every kind, ``samples`` random cycles: one output step (or the maxima)
    of every variable over ``width`` nodes or every station, the cycle's ``valid_time`` and,
    for station groups, the station table; and the grid arrays of ``mesh``. Direct reads
    use h5py or netCDF4 over the HTTPS object, never the references. Returns one record per
    check with ``max_abs_diff`` (NaN against NaN is equal; a string mismatch counts as 1).
    """
    rng = np.random.default_rng(seed)
    out = []
    names = list(kinds or version.kind_names)
    for kind in names:
        files = version.kind(kind).files
        for path, got in open_parts(store, kind):
            logger.info(f"readback {path}")
            raw = xr.open_zarr(
                store, group=path, consolidated=False, mask_and_scale=False, decode_times=False
            )
            for i in rng.choice(
                got.sizes["init_time"], min(samples, got.sizes["init_time"]), False
            ):
                init = got.init_time.values[i]
                day = init.astype("datetime64[D]").astype(datetime.date)
                urls = [source_url(version.key(day, f)) for f in files]
                step = int(rng.integers(got.sizes["step"])) if "step" in got.sizes else None
                where = {"group": path, "kind": kind, "init_time": str(init)[:16], "step": step}
                if "valid_time" in got:
                    times = np.concatenate([_with_retries(lambda u=u: _read_time(u)) for u in urls])
                    mine = _with_retries(lambda: got.valid_time.isel(init_time=i).values)
                    bad = float(np.sum(mine != times[: mine.size]) + abs(mine.size - times.size))
                    out.append({**where, "var": "valid_time", "max_abs_diff": bad})
                if is_points(kind):
                    out.append({**where, "var": "stations", **_check_stations(got, i, urls[0])})
                for var in _dynamic_names(got):
                    out.append({**where, **_check_var(raw, var, i, step, urls, rng, width)})
            bad = sum(not _ok(r) for r in out if r["group"] == path)
            logger.info(
                f"readback {path}: {sum(r['group'] == path for r in out)} checks, {bad} differ"
            )
    for group, kind in (("mesh", "fields.out2d"), ("mesh_field2d", "field2d")):
        out += _check_mesh(store, version, group, kind, source_url, rng, width)
    close_sources()
    return out


def _dynamic_names(got: xr.Dataset) -> list[str]:
    return [v for v in got.data_vars if "init_time" in got[v].dims]


def _check_stations(got: xr.Dataset, i: int, url: str) -> dict:
    mine = _with_retries(
        lambda: station_table(
            xr.Dataset({"station_name": got.station_name, "x": got.station_x, "y": got.station_y})
        )
    )
    src = _source(url)
    lon = "x" if src.has("x") else "lon"
    lat = "y" if lon == "x" else "lat"
    raw = {k: src.read(k) for k in ("station_name", lon, lat)}
    theirs = station_table(
        xr.Dataset(
            {
                "station_name": (
                    ("station", "namelen"),
                    np.asarray(raw["station_name"]).reshape(len(raw[lon]), -1),
                ),
                "x": (("station",), raw[lon]),
                "y": (("station",), raw[lat]),
            }
        )
    )
    names = float(np.sum(mine.station_name.values != theirs.station_name.values))
    pos = max(_diff(mine.station_x, theirs.station_x), _diff(mine.station_y, theirs.station_y))
    return {"max_abs_diff": names + pos}


def _check_var(got, var, i, step, urls, rng, width) -> dict:
    dims = got[var].dims
    along = "node" if "node" in dims else ("station" if "station" in dims else None)
    sel = {"init_time": i}
    index: list = []
    lo = 0
    if "step" in dims:
        sel["step"] = step
    if along:
        size = got.sizes[along]
        lo = int(rng.integers(max(size - width, 1)))
        sel[along] = slice(lo, lo + width)
    mine = _with_retries(lambda: got[var].isel(sel).values)
    spatial_first = dims[2:] if "step" in dims else dims[1:]
    offset, used = step or 0, urls[0]
    for url in urls:
        index = ([offset] if "step" in dims else []) + [
            slice(lo, lo + width) if d == along else slice(None) for d in spatial_first
        ]
        n, theirs = _with_retries(lambda u=url: _read_direct(u, var, tuple(index)))
        if theirs is None:
            offset -= n
            continue
        used = url
        break
    return {
        "var": var,
        "file": used.rsplit(".t12z.", 1)[-1],
        "max_abs_diff": _diff(mine, np.asarray(theirs, dtype=mine.dtype)),
    }


def _check_mesh(store, version, group, kind, source_url, rng, width) -> list[dict]:
    import zarr

    try:
        root = zarr.open_group(store, path=group, mode="r")
    except (FileNotFoundError, KeyError, zarr.errors.GroupNotFoundError):
        return []
    url = str(root.attrs["mesh_source"])
    if url.startswith("s3://"):
        url = source_url(url.removeprefix(CONTAINER))
    ds = xr.open_zarr(
        store, group=group, consolidated=False, mask_and_scale=False, decode_times=False
    )
    out = []
    for var in ("SCHISM_hgrid_node_x", "SCHISM_hgrid_node_y", "depth", "x", "y"):
        if var not in ds:
            continue
        size = ds[var].shape[0]
        lo = int(rng.integers(max(size - width, 1)))
        window = ds[var].isel({ds[var].dims[0]: slice(lo, lo + width)})
        mine = _with_retries(lambda w=window: w.values)
        _, theirs = _with_retries(lambda v=var: _read_direct(url, v, (slice(lo, lo + width),)))
        out.append(
            {
                "group": group,
                "kind": kind,
                "var": var,
                "init_time": None,
                "step": None,
                "file": "mesh",
                "max_abs_diff": _diff(mine, theirs),
            }
        )
    return out


def open_stofs_3d(version: str, kind: str = "fields.temperature", prefix: str | None = None):
    """Open one kind of a store lazily and anonymously; reads go to the NOAA bucket.

    Returns the kind's encoding groups (``late`` included) as one dataset joined on
    ``init_time``. ``kind="mesh"`` (or ``"mesh_field2d"``) opens the grid.

    Raises:
        ValueError: when the groups' station tables, output counts or layers differ (open them
            one by one with :func:`open_parts` then), or ``init_time`` is not strictly
            increasing.
    """
    import icechunk

    store_prefix = prefix or version_named(version).store_prefix
    storage = icechunk.s3_storage(
        bucket="us-west-2.opendata.source.coop",
        prefix=store_prefix,
        region="us-west-2",
        anonymous=True,
    )
    repo = icechunk.Repository.open(
        storage,
        config=virtual_config(),
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {CONTAINER: icechunk.s3_anonymous_credentials()}
        ),
    )
    store = repo.readonly_session("main").store
    if kind in ("mesh", "mesh_field2d"):
        return xr.open_zarr(store, group=kind, consolidated=False)
    return join_parts([ds for _, ds in open_parts(store, kind)], kind)


def join_parts(parts: list[xr.Dataset], kind: str = "") -> xr.Dataset:
    """Join encoding groups on ``init_time``, checking they agree and the times increase."""
    if not parts:
        raise ValueError(f"{kind}: no data")
    if len(parts) > 1:
        sizes = {tuple(sorted(d.sizes.items(), key=lambda kv: kv[0])) for d in parts}
        sizes = {tuple((k, n) for k, n in s if k != "init_time") for s in sizes}
        if len(sizes) > 1:
            raise ValueError(f"{kind}: encoding groups differ in sizes: {sizes}")
        if "station_name" in parts[0].coords:
            first = parts[0]["station_name"].values
            for other in parts[1:]:
                if not np.array_equal(first, other["station_name"].values) or not np.allclose(
                    parts[0]["station_x"], other["station_x"]
                ):
                    raise ValueError(f"{kind}: station tables differ between encoding groups")
        joined = xr.concat(parts, dim="init_time", join="exact", combine_attrs="drop_conflicts")
        joined = joined.sortby("init_time")
    else:
        joined = parts[0]
    if (
        joined.sizes["init_time"] > 1
        and not (np.diff(joined.init_time.values).astype("i8") > 0).all()
    ):
        raise ValueError(f"{kind}: init_time is not strictly increasing")
    return joined


def main(argv=None) -> int:
    """Append ``--start``..``--end`` of one version, ``--chunk-cycles`` per commit."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--version", required=True, choices=[v.name for v in VERSIONS])
    parser.add_argument("--start", type=datetime.date.fromisoformat, default=None)
    parser.add_argument("--end", type=datetime.date.fromisoformat, required=True)
    parser.add_argument("--kinds", nargs="*", default=None)
    parser.add_argument("--chunk-cycles", type=int, default=SPLIT_CYCLES)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument(
        "--verify", action="store_true", help="read back samples against the source after the run"
    )
    parser.add_argument("--verify-only", action="store_true", help="only read back, no ingest")
    parser.add_argument("--samples", type=int, default=2)
    args = parser.parse_args(argv)
    import icechunk

    version = version_named(args.version)
    from planetary_datasets.config import get_config

    config = get_config()
    if not args.verify_only:
        repo = config.icechunk_repo(version.store_prefix, config=virtual_config())
        run(
            version,
            args.start,
            args.end,
            kinds=args.kinds,
            chunk_cycles=args.chunk_cycles,
            workers=args.workers,
            repo=repo,
        )
    if args.verify or args.verify_only:
        repo = icechunk.Repository.open(
            config.icechunk_storage(version.store_prefix),
            config=virtual_config(),
            authorize_virtual_chunk_access=icechunk.containers_credentials(
                {CONTAINER: icechunk.s3_anonymous_credentials()}
            ),
        )
        records = readback(
            repo.readonly_session("main").store,
            version,
            samples=args.samples,
            kinds=args.kinds,
        )
        summary = summarize(records)
        for record in records:
            if not _ok(record):
                logger.error(f"readback difference: {record}")
        logger.info(f"readback: {summary}")
        return 1 if summary["differences"] else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
