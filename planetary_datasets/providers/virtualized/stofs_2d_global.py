r"""NOAA STOFS-2D-Global (and its predecessor ESTOFS-Global) as virtual Icechunk stores.

Source: the anonymous NOAA Open Data Dissemination bucket ``s3://noaa-gestofs-pds`` (us-east-1).
STOFS-2D-Global is NOAA's ADCIRC global surge and tide model: four cycles a day (00, 06, 12 and
18z), each a 6 h nowcast and a 180 h forecast, on an unstructured triangular mesh of about 12.8
million nodes (80-120 m at the US coasts). Cycles sit under ``stofs_2d_glo.YYYYMMDD/`` from
2023-01-08, and those of its predecessor ESTOFS-Global under ``estofs.YYYYMMDD/`` from
2020-12-30 to 2023-01-12 (the two overlap for five days). The bucket keeps every cycle (it does
not rotate), so nothing is copied: each store holds Icechunk virtual references, by byte range,
to the native netCDF files.

Stores. One per mesh (:data:`VERSIONS`), under ``bkr/marine/``:

* ``estofs_global_v1``: 2020-12-30 to 2021-07-20, 8,063,409 nodes.
* ``estofs_global_v2``: 2021-07-21 to 2023-01-12, 8,452,486 nodes.
* ``stofs_2d_global_v1``: 2023-01-08 00z to 2024-05-14 06z, 12,784,991 nodes.
* ``stofs_2d_global_v2``: from 2024-05-14 12z, 12,785,004 nodes.

Inside a store, one group per native file kind (``fields_cwl``, ``fields_htp``,
``points_cwl_vel`` ...), named after the file (``stofs_2d_glo.tCCz.<kind>.nc``), and in it one
subgroup per source encoding (``e1``, ``e2`` ...). NOAA changes the files' format (netCDF-4 or
classic netCDF), compression, chunking, output count or station list from time to time while
the mesh stays; a Zarr array holds one encoding, so each run of cycles sharing one gets its
own subgroup. The kind group's ``encodings`` attribute lists them with the first cycle of each;
:func:`open_stofs_2d` joins them. In each subgroup:

* ``fields_*``: the mesh fields as ``(init_time, step, node)``, chunked as the source.
* ``fields_*_max*``: the per-cycle maxima (``zeta_max``, ``vel_max``, ``wind_max`` and their
  times) as ``(init_time, node)``.
* ``points_*``: the station series as ``(init_time, step, station)``, with the station table
  (``station_name``, ``station_x``, ``station_y``).

``step`` is the output index within a cycle (hourly for fields, 6-minutely for points), not a
lead time: ESTOFS writes its outputs at minutes past the hour that change from cycle to cycle.
``valid_time(init_time, step)`` holds every output's time as the file states it (maxima keep
theirs as ``source_time``); ``model_run_id(init_time)`` keeps the file's run identification,
which changes within a mesh (STOFS-2D v5.3 to v5.6.5).

No cycle is dropped and ``init_time`` is never reordered. A cycle that arrives after later
ones were written goes to the sibling group ``<kind>/late`` (time-sorted, logged). A cycle
missing one of its files is listed once in the kind group's ``skipped_cycles``. Every key of
a day folder is accounted for in the root attributes: ``skipped_keys`` per key or day (missing
day folders, files of no known kind) and ``excluded_files_per_day`` (counts of the files below
that are deliberately not referenced).

The mesh (``x``, ``y``, ``depth``, ``element`` and the boundary tables) is in the ``mesh``
group, loaded (not referenced) once from the first file with the full mesh, with a digest
of ``x`` and ``y`` that later runs compare against. Compact HDF5 datasets elsewhere are refused,
since VirtualiZarr reads them as zeros. Nothing is regridded and nothing is masked: dry nodes
keep the source's -99999 where the source writes it.

Not referenced: the GRIB2 and SHEF products (regional regrids of the same fields), the GFS
forcing files (``icec``, ``pressfc``, ``uvgrd10m``), which are not STOFS output, and the
``rerun/`` folders of model reruns.

Concurrent writers: each commit uses Icechunk's conflict detection. A writer that loses a race
gets ``icechunk.ConflictError`` with nothing of its commit kept; rerunning it skips what the
other wrote. ``--verify N`` reads back N random cycles per group against the source files
after a run and exits non-zero on any difference.

Licence: NOAA NODD, "open to the public and can be used as desired"; NOAA requests attribution
and no implied endorsement. Cite: Office of Coast Survey; National Centers for Environmental
Prediction (2020). NOAA Global Surge and Tide Operational Forecast System 2-D
(STOFS-2D-Global). NOAA. https://doi.org/10.25923/ng4h-4b85

    python -m planetary_datasets.providers.virtualized.stofs_2d_global \
        --version stofs_2d_global_v2 --start 2026-12-01 --end 2026-12-27
"""

from __future__ import annotations

import argparse
import datetime
import functools
import hashlib
import json
import random
import re
import warnings
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Iterable, Sequence

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.ref_checksums import checksum_time, listing_time
from planetary_datasets.providers.virtualized.patmosx_cdr import _safe_attrs

BUCKET = "noaa-gestofs-pds"
REGION = "us-east-1"
CONTAINER = f"s3://{BUCKET}/"
CYCLES = ("00", "06", "12", "18")
#: Cycles per manifest split and per commit: one month of four cycles a day.
SPLIT_CYCLES = 124
#: Generic client name sent with every source request.
USER_AGENT = "planetary-datasets"
#: Source client options: request timeouts, so a stalled range read fails and is retried
#: rather than hanging, and a bounded pool of idle connections.
CLIENT_OPTIONS = {
    "timeout": "120s",
    "connect_timeout": "20s",
    "pool_idle_timeout": "30s",
    "pool_max_idle_per_host": "16",
    "user_agent": USER_AGENT,
}
#: Stream timeout of the store's virtual chunk container, in seconds.
CONTAINER_TIMEOUT_SECONDS = 120
#: Cycles of a ``fields`` kind opened at once: each holds its chunk manifests in memory.
OPEN_BATCH = 16
LICENSE = (
    "NOAA data disseminated through NODD are open to the public and can be used as desired; "
    "NOAA requests attribution and no implied endorsement"
)
CITATION = (
    "Office of Coast Survey; National Centers for Environmental Prediction (2020). NOAA Global "
    "Surge and Tide Operational Forecast System 2-D (STOFS-2D-Global). National Oceanic and "
    "Atmospheric Administration. https://doi.org/10.25923/ng4h-4b85"
)
#: Variables of the mesh, kept once in the ``mesh`` group rather than per cycle.
MESH_VARIABLES = frozenset(
    "x y depth element adcirc_mesh mesh nvell ibtype nbvv ibconn barht barsb barsp "
    "_nc4_non_coord_nvel _nc4_non_coord_max_nvell".split()
)
#: Station table of a points file, stored once per group and compared on every cycle.
STATION_VARIABLES = ("station_name", "x", "y")
#: Encoding of the time coordinates: whole seconds, so appends never round a cycle time.
#: Missing times are int64 min, which reads back as NaT.
TIME_ENCODING = {
    "units": "seconds since 1970-01-01T00:00:00",
    "dtype": "int64",
    "_FillValue": np.iinfo("int64").min,
}
#: Dimensions of the source whose sizes define a file's structure.
STRUCTURE_DIMS = ("node", "nfaces", "station", "time")
#: Files of a day folder deliberately not referenced, by category (counted per day):
#: regional GRIB2 regrids and SHEF text of the same output, the GFS forcing files, and
#: model reruns (``rerun/`` folders).
EXCLUDED = (
    ("regional_grib2", re.compile(r"\.grib2$")),
    ("shef", re.compile(r"\.shef$")),
    ("gfs_forcing", re.compile(r"\.t\d\dz\.(icec|pressfc|uvgrd10m)\.nc$")),
)


@dataclass(frozen=True)
class Version:
    """One product version: a store, the days it covers and the file kinds it references.

    Attributes:
        name: Version id, also the store name.
        prefix: Folder and file prefix in the bucket (``estofs`` or ``stofs_2d_glo``).
        first: First day of the version.
        last: Last day of the version, or None while it is current.
        first_cycle: First cycle (``"00"`` ... ``"18"``) of ``first`` in the version.
        last_cycle: Last cycle of ``last`` in the version.
        nodes: Mesh node count, checked on every ``fields`` file.
        kinds: File kinds referenced, each with the file names (the part between ``tCCz.``
            and ``.nc``) whose outputs make up one cycle, in time order. Most kinds are one
            file; ESTOFS splits its velocities into a nowcast and a forecast file.
        note: What distinguishes the version.
    """

    name: str
    prefix: str
    first: datetime.date
    last: datetime.date | None
    nodes: int
    kinds: tuple[tuple[str, tuple[str, ...]], ...]
    note: str
    first_cycle: str = CYCLES[0]
    last_cycle: str = CYCLES[-1]

    @property
    def kind_names(self) -> tuple[str, ...]:
        """The kinds, in order."""
        return tuple(kind for kind, _ in self.kinds)

    def segments(self, kind: str) -> tuple[str, ...]:
        """File names of one cycle of ``kind``, in time order."""
        return dict(self.kinds)[kind]

    @property
    def store_prefix(self) -> str:
        """Store location under the bucket."""
        return f"bkr/marine/{self.name}.icechunk"

    def holds(self, init: np.datetime64) -> bool:
        """Whether the cycle at ``init`` belongs to this version."""
        if init < init_time(self.first, self.first_cycle):
            return False
        return self.last is None or init <= init_time(self.last, self.last_cycle)

    def key(self, day: datetime.date, cycle: str, segment: str) -> str:
        """Object key of one file."""
        stamp = day.strftime("%Y%m%d")
        return f"{self.prefix}.{stamp}/{self.prefix}.t{cycle}z.{segment}.nc"


def single(*kinds: str) -> tuple[tuple[str, tuple[str, ...]], ...]:
    """Kinds that are one file a cycle each."""
    return tuple((kind, (kind,)) for kind in kinds)


#: File kinds of STOFS-2D-Global. Some start part-way through a version (the station
#: auto-validation series in 2023-02, the no-anomaly runs later).
STOFS_2D_KINDS = single(
    "fields.cwl",
    "fields.cwl.noanomaly",
    "fields.cwl.vel",
    "fields.htp",
    "fields.swl",
    "fields.cwl.maxele",
    "fields.cwl.maxele.noanomaly",
    "fields.cwl.maxvel",
    "fields.cwl.maxwvel",
    "points.cwl",
    "points.cwl.noanomaly",
    "points.cwl.vel",
    "points.htp",
    "points.swl",
    "points.autoval.cwl",
)

VERSIONS: tuple[Version, ...] = (
    Version(
        name="estofs_global_v1",
        prefix="estofs",
        first=datetime.date(2020, 12, 30),
        last=datetime.date(2021, 7, 20),
        nodes=8063409,
        kinds=single(
            "fields.cwl",
            "fields.htp",
            "fields.swl",
            "fields.cwl.maxele",
            "fields.cwl.maxwvel",
            "points.cwl",
            "points.htp",
            "points.swl",
        ),
        note='ESTOFS-Global ("ESTOFS GLOBAL Version 6.2"), ADCIRC, 8,063,409 nodes',
    ),
    Version(
        name="estofs_global_v2",
        prefix="estofs",
        first=datetime.date(2021, 7, 21),
        last=datetime.date(2023, 1, 12),
        nodes=8452486,
        kinds=single(
            "fields.cwl",
            "fields.htp",
            "fields.swl",
            "fields.cwl.maxele",
            "fields.cwl.maxvel",
            "fields.cwl.maxwvel",
            "points.cwl",
            "points.cwl.vel",
            "points.htp",
            "points.swl",
        )
        + (("fields.cwl.vel", ("fields.cwl.vel.nowcast", "fields.cwl.vel.forecast")),),
        note='ESTOFS-Global ("ESTOFS GLOBAL FixedVersion 4.1.4"), ADCIRC, 8,452,486 nodes',
    ),
    Version(
        name="stofs_2d_global_v1",
        prefix="stofs_2d_glo",
        first=datetime.date(2023, 1, 8),
        last=datetime.date(2024, 5, 14),
        last_cycle="06",
        nodes=12784991,
        kinds=STOFS_2D_KINDS,
        note='STOFS-2D-Global ("STOFS 2D GLOBAL v5.3"), ADCIRC, 12,784,991 nodes',
    ),
    Version(
        name="stofs_2d_global_v2",
        prefix="stofs_2d_glo",
        first=datetime.date(2024, 5, 14),
        first_cycle="12",
        last=None,
        nodes=12785004,
        kinds=STOFS_2D_KINDS,
        note="STOFS-2D-Global, ADCIRC, 12,785,004 nodes (mesh from the 2024-05-14 12z cycle)",
    ),
)


def version_named(name: str) -> Version:
    """The :class:`Version` called ``name``."""
    for version in VERSIONS:
        if version.name == name:
            return version
    raise KeyError(f"no STOFS-2D version {name!r}; known: {[v.name for v in VERSIONS]}")


def group_name(kind: str) -> str:
    """Zarr group of a file kind: ``fields.cwl.vel`` -> ``fields_cwl_vel``."""
    return kind.replace(".", "_")


def is_maximum(kind: str) -> bool:
    """Whether a kind holds per-cycle maxima rather than a time series."""
    return bool(re.search(r"\.max[a-z]*(\.|$)", kind))


def init_time(day: datetime.date, cycle: str) -> np.datetime64:
    """Cycle time of ``day`` and ``cycle`` (``"00"`` ... ``"18"``)."""
    return np.datetime64(f"{day.isoformat()}T{cycle}:00", "ns")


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
    rewrites only the split it appends to rather than every reference of the array.
    """
    import icechunk

    from planetary_datasets.providers.noaa_cdr_lai_fapar import virtual_config as base

    if store is None:
        store = icechunk.s3_store(
            region=REGION,
            anonymous=True,
            network_stream_timeout_seconds=CONTAINER_TIMEOUT_SECONDS,
        )
    config = base(CONTAINER, store)
    split = icechunk.ManifestSplittingConfig.from_dict(
        {
            icechunk.ManifestSplitCondition.AnyArray(): {
                icechunk.ManifestSplitDimCondition.DimensionName("init_time"): split_cycles
            }
        }
    )
    config.manifest = icechunk.ManifestConfig(splitting=split)
    return config


def _magic(url: str, registry) -> bytes:
    """First four bytes of ``url``: ``CDF`` for classic netCDF, ``HDF`` for netCDF-4."""
    store, path = registry.resolve(url)
    import obstore

    return bytes(obstore.get_range(store, path, start=0, length=4))


class CompactDataset(ValueError):
    """An HDF5 dataset stored compact (in its object header), which has no chunk to reference.

    Compact data would read back as fill or zeros through a reference, so such a dataset must
    be loaded into the store or the file refused.
    """


def _loadable(kind: str) -> list[str]:
    """Variables VirtualiZarr loads (rather than references) for files of ``kind``.

    VirtualiZarr reads compact HDF5 datasets as zeros, so these must not be compact
    (:func:`refuse_compact`); the mesh is loaded separately (:func:`load_mesh`).
    """
    if kind.startswith("points"):
        return ["time", *STATION_VARIABLES]
    return ["time"]


@functools.lru_cache(maxsize=None)
def _filesystem(protocol: str):
    """One fsspec filesystem per protocol, shared by the direct reads."""
    import fsspec

    if protocol == "s3":
        return fsspec.filesystem(
            "s3",
            anon=True,
            client_kwargs={"region_name": REGION},
            config_kwargs={"user_agent_extra": USER_AGENT},
        )
    if protocol in ("http", "https"):
        return fsspec.filesystem(protocol, headers={"User-Agent": USER_AGENT})
    return fsspec.filesystem(protocol)


def _fs_open(url: str):
    protocol = url.split("://", 1)[0] if "://" in url else "file"
    return _filesystem(protocol).open(url, "rb", block_size=2**22)


def compact_datasets(url: str) -> list[str]:
    """Names of the HDF5 datasets of ``url`` stored compact; classic netCDF has none."""
    import h5py

    with _fs_open(url) as f:
        if not f.read(4).startswith(b"\x89HDF"):
            return []
        f.seek(0)
        found: list[str] = []
        with h5py.File(f, "r") as src:

            def visit(name, obj):
                if isinstance(obj, h5py.Dataset):
                    if obj.id.get_create_plist().get_layout() == h5py.h5d.COMPACT:
                        found.append(name)

            src.visititems(visit)
        return sorted(found)


def _never_read(kind: str) -> frozenset[str]:
    """Variables of a ``kind`` file that are never read through VirtualiZarr.

    The mesh is read with h5py (:func:`load_mesh`), which handles compact data, and
    ``fields`` files' copies of the mesh are dropped. In ``points`` files ``x`` and ``y`` are
    the station positions, loaded through VirtualiZarr, so nothing is exempt there.
    """
    if kind == "mesh" or kind.startswith("fields"):
        return MESH_VARIABLES
    return frozenset()


def refuse_compact(url: str, kind: str) -> None:
    """Raise :class:`CompactDataset` when ``url`` has a compact dataset that would be read.

    VirtualiZarr reads compact data as zeros, whether referenced or loaded; only variables
    :func:`_never_read` are exempt.
    """
    exempt = _never_read(kind)
    bad = [n for n in compact_datasets(url) if n.split("/")[-1] not in exempt]
    if bad:
        raise CompactDataset(f"{url}: compact datasets {bad} cannot be referenced")


#: HDF5 and netCDF bookkeeping attributes, not carried over to the store.
_INTERNAL_ATTRS = frozenset(
    "DIMENSION_LIST REFERENCE_LIST CLASS NAME _Netcdf4Dimid _Netcdf4Coordinates _nc3_strict "
    "_FillValue".split()
)


def _mesh_variable(name: str, dims: list[str], values, attrs: dict, taken: set[str]):
    """One mesh variable for the store, renamed when its name is also a dimension's."""
    clean = name.removeprefix("_nc4_non_coord_")
    out_name = f"{clean}_value" if clean in taken else clean
    kept = {}
    for key, value in attrs.items():
        if key in _INTERNAL_ATTRS:
            continue
        kept[key] = value.decode("ascii", "replace") if isinstance(value, bytes) else value
    kept = _safe_attrs(kept)
    kept["source_name"] = name
    if "_FillValue" in attrs:
        fill = np.asarray(attrs["_FillValue"]).item()
        kept["source_fill_value"] = fill if np.isfinite(fill) else str(fill)
    return out_name, xr.Variable(dims, np.asarray(values), kept)


def load_mesh(url: str) -> xr.Dataset:
    """The mesh variables of ``url``, read in full with h5py (or netCDF4 for classic netCDF).

    Read directly rather than through xarray, which refuses ESTOFS's scalar ``nvel`` that
    shares a dimension's name; such a variable is stored as ``<name>_value``. Each variable's
    ``source_name`` attribute keeps its name in the file.
    """
    import h5py

    found: dict[str, tuple[list[str], np.ndarray, dict]] = {}
    with _fs_open(url) as f:
        hdf5 = f.read(4).startswith(b"\x89HDF")
        if hdf5:
            f.seek(0)
            with h5py.File(f, "r") as src:
                for name in src:
                    data = src[name]
                    if name not in MESH_VARIABLES or not isinstance(data, h5py.Dataset):
                        continue
                    dims = []
                    for i, dim in enumerate(data.dims):
                        scale = dim[0].name.rsplit("/", 1)[-1] if len(dim) else f"phony_dim_{i}"
                        dims.append(scale.removeprefix("_nc4_non_coord_"))
                    found[name] = (dims, data[...], dict(data.attrs))
    if not hdf5:
        import netCDF4

        target = url
        if target.startswith("s3://"):
            bucket, key = target[5:].split("/", 1)
            target = f"https://{bucket}.s3.amazonaws.com/{key}#mode=bytes"
        elif target.startswith("file://"):
            target = target[7:]
        with netCDF4.Dataset(target) as src:
            src.set_auto_maskandscale(False)
            for name, var in src.variables.items():
                if name in MESH_VARIABLES:
                    attrs = {k: var.getncattr(k) for k in var.ncattrs()}
                    found[name] = (list(var.dimensions), var[...], attrs)
    taken = {d for dims, _, _ in found.values() for d in dims}
    variables = dict(
        _mesh_variable(name, dims, values, attrs, taken)
        for name, (dims, values, attrs) in found.items()
    )
    return xr.Dataset(variables)


def open_file(url: str, kind: str, registry) -> xr.Dataset:
    """Virtual dataset of one native file, with ``time`` (and a station table) loaded."""
    from virtualizarr import open_virtual_dataset
    from virtualizarr.parsers import HDFParser, NetCDF3Parser

    parser = NetCDF3Parser() if _magic(url, registry).startswith(b"CDF") else HDFParser()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return open_virtual_dataset(
            url, registry=registry, parser=parser, loadable_variables=_loadable(kind)
        )


def open_cycle(urls: Sequence[str], kind: str, registry) -> xr.Dataset:
    """One cycle of ``kind``: its files opened and joined along ``time``."""
    parts = [open_file(url, kind, registry) for url in urls]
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


def structure(ds: xr.Dataset) -> dict:
    """What must stay equal between the cycles of one group: sizes, dtypes, chunks, codecs."""
    out: dict = {"dims": {d: int(ds.sizes[d]) for d in STRUCTURE_DIMS if d in ds.sizes}}
    for name, var in sorted(ds.data_vars.items()):
        if name in MESH_VARIABLES or name in STATION_VARIABLES or name == "time":
            continue
        meta = getattr(var.data, "metadata", None)
        out[name] = {
            "dtype": str(var.dtype),
            "chunks": list(meta.chunks) if meta is not None else None,
            "codecs": [c.to_dict() for c in meta.codecs] if meta is not None else None,
        }
    return out


class StructureMismatch(ValueError):
    """A file whose structure differs from the group it would be appended to."""


def run_id(ds: xr.Dataset) -> str:
    """The model's run identification (``runid``) of a file, e.g. ``STOFS 2D GLOBAL v5.3``."""
    raw = ds.attrs.get("runid", "")
    if isinstance(raw, bytes):
        raw = raw.decode("ascii", "replace")
    return str(raw).split("!")[0].strip()


def cycle_dataset(ds: xr.Dataset, kind: str, init: np.datetime64) -> xr.Dataset:
    """One cycle of one kind, as ``(init_time, step, ...)`` (maxima: ``(init_time, node)``).

    ``model_run_id(init_time)`` keeps the file's run identification, which changes within a
    mesh version (STOFS-2D v5.3 to v5.6.5). Maxima keep the file's own ``time`` values as
    ``source_time(init_time, source_output)``.
    """
    keep = [
        name
        for name in ds.data_vars
        if name not in MESH_VARIABLES and name not in STATION_VARIABLES and name != "time"
    ]
    out = ds[keep]
    if "time" not in ds.variables and not is_maximum(kind):
        raise StructureMismatch(f"{kind} {init}: the file has no time variable")
    times = ds["time"].values.astype("datetime64[ns]") if "time" in ds.variables else None
    if times is not None and times.size and not is_maximum(kind):
        early, late = init - np.timedelta64(2, "D"), init + np.timedelta64(10, "D")
        if not ((times >= early) & (times <= late)).all():
            raise StructureMismatch(
                f"{kind} {init}: file times {times.min()}..{times.max()} are not near the "
                "cycle (a compact or unreadable time variable?)"
            )
    if is_maximum(kind):
        out = out.drop_vars([c for c in out.coords if c != "node"], errors="ignore")
        if times is not None:
            out = out.assign_coords(source_time=(("source_output",), times))
    else:
        out = out.drop_vars("time", errors="ignore").rename_dims(time="step")
        out = out.assign_coords(step=np.arange(times.size, dtype="int32"))
        out = out.assign_coords(valid_time=(("step",), times))
    out = out.expand_dims(init_time=[init])
    for name, dim in (("valid_time", "step"), ("source_time", "source_output")):
        if name in out.coords:
            out = out.assign_coords({name: (("init_time", dim), out[name].values.reshape(1, -1))})
    out = out.assign_coords(model_run_id=(("init_time",), np.array([run_id(ds)], dtype=object)))
    for node in (out, *out.variables.values()):
        safe = _safe_attrs(node.attrs)
        node.attrs.clear()
        node.attrs.update(safe)
    for name in ("init_time", "valid_time", "source_time"):
        if name in out.coords:
            out[name].encoding = dict(TIME_ENCODING)
    return out


def station_names(values) -> np.ndarray:
    """Station names as strings, from a character array ``(station, namelen[, 1])``."""
    names = np.asarray(values)
    if names.dtype.kind == "S" and names.dtype.itemsize == 1 and names.ndim > 1:
        rows = names.reshape(names.shape[0], -1)
        return np.array([b"".join(row).decode("ascii", "replace").strip() for row in rows])
    if names.dtype.kind == "S":
        return np.array([n.decode("ascii", "replace").strip() for n in names])
    return np.array([str(n).strip() for n in names])


def station_table(ds: xr.Dataset) -> xr.Dataset:
    """The station table of a points file (names as strings), for storing and comparing."""
    names = station_names(ds["station_name"].values)
    return xr.Dataset(
        {
            "station_name": (("station",), names.astype(str)),
            "station_x": (("station",), ds["x"].values.astype("float64")),
            "station_y": (("station",), ds["y"].values.astype("float64")),
        }
    )


def _group_attrs(version: Version, kind: str, sig: dict) -> dict:
    return {
        "title": f"{version.name} {kind} (virtual references)",
        "source_kind": kind,
        "source_pattern": f"{CONTAINER}{version.prefix}.YYYYMMDD/{version.prefix}.tCCz.{kind}.nc",
        "structure": json.dumps(sig, sort_keys=True),
        "step_note": (
            "step is the output index within the cycle, not a lead time; valid_time holds "
            "each output's time as the file states it"
        ),
    }


def root_attrs(version: Version) -> dict:
    """Store-level attributes of ``version``."""
    return {
        "title": f"NOAA {version.note} (virtual references)",
        "source": f"{CONTAINER} (NOAA Open Data Dissemination)",
        "source_url": "https://registry.opendata.aws/noaa-gestofs/",
        "license": LICENSE,
        "attribution": CITATION,
        "version": version.name,
        "version_first_cycle": str(init_time(version.first, version.first_cycle))[:16],
        "version_last_cycle": (
            str(init_time(version.last, version.last_cycle))[:16] if version.last else "current"
        ),
        "mesh_nodes": version.nodes,
        "virtual_source": f"chunks reference {CONTAINER} by byte range; no data copied",
        "masking": "none beyond the source; dry nodes keep the source's -99999",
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


def _digest(*arrays: np.ndarray) -> str:
    """SHA-256 of arrays' bytes, to compare meshes and station tables cheaply."""
    import hashlib

    h = hashlib.sha256()
    for array in arrays:
        h.update(np.ascontiguousarray(array).tobytes())
    return h.hexdigest()


#: Mesh variables a file must hold to be the mesh source: some kinds (ESTOFS v2's
#: ``fields.cwl``) carry only node positions.
MESH_REQUIRED = ("x", "y", "depth", "element")
#: Kinds tried, in order, for the mesh source of a version.
MESH_SOURCE_KINDS = ("fields.cwl.maxele", "fields.cwl", "fields.cwl.maxvel")


def write_mesh(repo, version: Version, url: str | Sequence[str], registry) -> bool:
    """Load the mesh of ``url`` into the ``mesh`` group once; returns whether written.

    ``url`` may be a list of candidates: the first holding every :data:`MESH_REQUIRED`
    variable is used.

    The mesh variables are loaded, not referenced, so compact or contiguous HDF5 layouts read
    back correctly. When the store has a mesh, ``url``'s is compared with it instead (node
    count and a digest of ``x`` and ``y``).

    Raises:
        StructureMismatch: when the node count is not the version's or the mesh differs
            from the stored one.
    """
    import icechunk

    session = repo.writable_session("main")
    held = _open_group(session, "mesh")
    candidates = [url] if isinstance(url, str) else list(url)
    ds = None
    for url in candidates:
        _with_retries(lambda: refuse_compact(url, "mesh"))
        ds = _with_retries(lambda: load_mesh(url))
        if all(name in ds.variables for name in MESH_REQUIRED):
            break
        logger.info(f"{url}: no full mesh ({sorted(ds.variables)}), trying the next file")
    else:
        raise StructureMismatch(f"no file of {candidates} holds the mesh {MESH_REQUIRED}")
    if int(ds.sizes["node"]) != version.nodes:
        raise StructureMismatch(f"{url}: {ds.sizes['node']} nodes, expected {version.nodes}")
    digest = _digest(ds["x"].values.astype("float64"), ds["y"].values.astype("float64"))
    if held is not None:
        if held.attrs.get("mesh_xy_sha256") != digest:
            raise StructureMismatch(
                f"{url}: mesh x/y differ from the stored mesh ({held.attrs.get('mesh_source')})"
            )
        return False
    mesh = ds
    mesh.attrs.update(
        {
            "title": f"{version.name} native mesh",
            "mesh_source": url,
            "mesh_nodes": int(ds.sizes["node"]),
            "mesh_xy_sha256": digest,
            "mesh_note": "loaded from the source file, not referenced",
        }
    )
    for var in mesh.variables.values():
        var.encoding = {}
    mesh.to_zarr(session.store, group="mesh", mode="w", consolidated=False, zarr_format=3)
    session.commit(f"{version.name}: mesh from {url}", rebase_with=icechunk.ConflictDetector())
    return True


def _ledger_id(entry: dict) -> tuple:
    return tuple(str(entry.get(k)) for k in ("init_time", "day", "key", "reason"))


def note_skipped(group, skipped: Iterable[dict], attr: str = "skipped_cycles") -> list[dict]:
    """Add ``skipped`` to the JSON list ``attr`` of ``group``, once per entry; returns the new.

    Entries are keyed on ``(init_time, day, key, reason)``, so a rerun over the same days
    adds nothing.
    """
    held = json.loads(group.attrs.get(attr, "[]"))
    seen = {_ledger_id(e) for e in held}
    new = []
    for entry in skipped:
        if _ledger_id(entry) not in seen:
            seen.add(_ledger_id(entry))
            new.append(entry)
    if new:
        group.attrs[attr] = json.dumps(held + new)
    return new


def encodings(session, base: str) -> list[dict]:
    """The encoding groups of kind group ``base``, oldest first (empty when none yet).

    Each entry is ``{"group": "e1", "first_init_time": ..., "structure": ...}``.
    """
    group = _open_group(session, base)
    if group is None:
        return []
    return json.loads(group.attrs.get("encodings", "[]"))


def committed_inits(session, path: str) -> np.ndarray:
    """``init_time`` values held by kind group ``path`` over all its encoding groups."""
    held = [np.array([], dtype="datetime64[ns]")]
    for entry in encodings(session, path):
        sub = f"{path}/{entry['group']}"
        if _open_group(session, sub) is not None:
            held.append(xr.open_zarr(session.store, group=sub, consolidated=False).init_time.values)
    return np.concatenate(held)


def _key(ds: xr.Dataset, kind: str) -> dict:
    """Everything that must be equal for two cycles to share an encoding group."""
    out = structure(ds)
    if kind.startswith("points"):
        table = station_table(ds)
        out["stations"] = table["station_name"].values.tolist()
        out["stations_xy_sha256"] = _digest(table["station_x"].values, table["station_y"].values)
    return out


def _write_run(
    session, version: Version, kind: str, path: str, parts: list, sig, table=None, listed_at=None
):
    """Write consecutive cycles of one encoding to group ``path``: create it or append.

    ``table`` is the station table of a points kind, stored when the group is created.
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
    ds.attrs = _group_attrs(
        version, kind, {k: v for k, v in sig.items() if not k.startswith("stations")}
    )
    if _open_group(session, path) is None:
        if table is not None:
            ds = ds.assign_coords(
                {name: (("station",), table[name].values) for name in table.data_vars}
            )
        ds.vz.to_icechunk(session.store, group=path, last_updated_at=listed_at)
        return
    held_coords = set(str(_open_group(session, path).attrs.get("coordinates", "")).split())
    static = [v for v in ds.variables if "init_time" not in ds[v].dims]
    ds.drop_vars(static).vz.to_icechunk(
        session.store, group=path, append_dim="init_time", last_updated_at=listed_at
    )
    # The append rewrites ``coordinates`` from the appended variables only.
    written = zarr.open_group(session.store, path=path, mode="a")
    written.attrs["coordinates"] = " ".join(sorted(held_coords | set(ds.coords)))


def _append_runs(
    session,
    version: Version,
    kind: str,
    base: str,
    items,
    registry,
    workers: int,
    batch: int,
    new: bool = False,
    listed_at=None,
) -> None:
    """Append cycles ``items`` (time-ordered, all after ``base``'s tail) to its encodings.

    ``new`` starts a new encoding group at the first cycle whatever its structure (late
    cycles that do not follow the latest group). Cycles are opened ``batch`` at a time, so
    at most ``batch`` cycles' manifests are in
    memory. A cycle whose structure differs from the latest encoding's starts the next one.
    Every cycle's files are checked for compact datasets (:func:`refuse_compact`) and, for
    ``fields`` kinds, against the stored mesh (:func:`_check_mesh_sample`).
    """
    import zarr

    root = zarr.open_group(session.store, path=base, mode="a")
    known = encodings(session, base)
    current = None if new else (known[-1] if known else None)
    for i in range(0, len(items), batch):
        chunk = items[i : i + batch]
        with ThreadPoolExecutor(workers) as pool:
            opened = list(
                pool.map(lambda tu: _with_retries(lambda: open_cycle(tu[1], kind, registry)), chunk)
            )
        parts: list = []
        table = None
        for (init, urls), ds in zip(chunk, opened):
            sig = json.loads(json.dumps(_key(ds, kind), sort_keys=True))
            nodes = sig["dims"].get("node")
            if nodes is not None and nodes != version.nodes:
                raise StructureMismatch(f"{urls[0]}: {nodes} nodes, not {version.nodes}")
            # Every cycle: loaded variables (station positions, times) have no manifest to
            # betray a compact dataset, so the files' layouts are read each time.
            for url in urls:
                _with_retries(lambda: refuse_compact(url, kind))
            _check_mesh_sample(session, urls[0], kind)
            if current is None or sig != current["structure"]:
                if parts:
                    path = f"{base}/{current['group']}"
                    _write_run(
                        session, version, kind, path, parts, current["structure"], table, listed_at
                    )
                _check_mesh(session, urls[0], sig)
                current = {
                    "group": f"e{len(known) + 1}",
                    "first_init_time": str(init)[:16],
                    "first_file": urls[0],
                    "structure": sig,
                }
                known.append(current)
                parts = []
                if len(known) > 1:
                    logger.warning(
                        f"{version.name} {base}: new encoding {current['group']} at {init}"
                    )
            if not parts:
                table = station_table(ds) if kind.startswith("points") else None
            parts.append(cycle_dataset(ds, kind, init))
        if parts:
            path = f"{base}/{current['group']}"
            _write_run(session, version, kind, path, parts, current["structure"], table, listed_at)
        del opened
    root.attrs["encodings"] = json.dumps(known)


def xy_digest(url: str) -> str:
    """Digest of a file's node positions, as :func:`write_mesh` stores it."""
    with _Source(url) as src:
        x = src.read("x").astype("float64")
        y = src.read("y").astype("float64")
    return _digest(x, y)


def _check_mesh(session, url: str, sig: dict) -> None:
    """Compare a mesh file's node positions with the stored mesh, when both exist.

    Run when a cycle starts a new encoding, so a mesh that moves while keeping its node
    count (a new grid under the same version) is refused rather than mixed in.
    """
    mesh = _open_group(session, "mesh")
    if mesh is None or "node" not in sig["dims"]:
        return
    with _Source(url) as src:
        if not (src.has("x") and src.has("y")):
            return
    if _with_retries(lambda: xy_digest(url)) != mesh.attrs.get("mesh_xy_sha256"):
        raise StructureMismatch(f"{url}: node positions differ from the stored mesh")


#: Nodes compared per cycle with the stored mesh at each end of the node axis.
MESH_SAMPLE = 1024
#: Further windows of :data:`MESH_WINDOW` nodes per cycle, at random places on the mesh.
MESH_WINDOWS = 8
MESH_WINDOW = 128


def _mesh_windows(url: str, n: int) -> list[slice]:
    """The node ranges :func:`_check_mesh_sample` compares for ``url``: both ends and windows.

    The windows' places come from the file's name, so each cycle checks other parts of the
    mesh and a rerun checks the same ones.
    """
    k = min(MESH_SAMPLE, n)
    parts = [slice(0, k), slice(n - k, n)]
    width = min(MESH_WINDOW, n)
    seed = int(hashlib.sha256(url.encode()).hexdigest()[:16], 16)
    starts = np.random.default_rng(seed).integers(0, n - width + 1, MESH_WINDOWS)
    return parts + [slice(int(a), int(a) + width) for a in sorted(starts)]


def _check_mesh_sample(session, url: str, kind: str) -> None:
    """Compare node positions of a ``fields`` file with the stored mesh, every cycle.

    Both ends of the node axis and :data:`MESH_WINDOWS` windows across it (see
    :func:`_mesh_windows`) are compared, so a mesh that moves within one encoding is refused.
    A file without ``x``/``y`` is not compared; the full digest of :func:`_check_mesh` runs
    at each new encoding.

    Raises:
        StructureMismatch: When positions differ, or no stored mesh (or its ``x``/``y``)
            exists to compare with: :func:`write_mesh` must run first.
    """
    if not kind.startswith("fields"):
        return
    mesh = _open_group(session, "mesh")
    if mesh is None or "x" not in mesh or "y" not in mesh:
        raise StructureMismatch(f"{url}: no stored mesh x/y to compare with; write the mesh first")
    parts = _mesh_windows(url, mesh["x"].shape[0])

    def read():
        with _Source(url) as src:
            if not (src.has("x") and src.has("y")):
                return None
            return [src.read(v, (part,)).astype("float64") for v in ("x", "y") for part in parts]

    got = _with_retries(read)
    if got is None:
        return
    want = [np.asarray(mesh[v][part], dtype="float64") for v in ("x", "y") for part in parts]
    if any(g.shape != w.shape or not np.array_equal(g, w) for g, w in zip(got, want)):
        raise StructureMismatch(f"{url}: node positions differ from the stored mesh")


def _ns(values) -> set[int]:
    return {int(v) for v in np.asarray(values).astype("datetime64[ns]").astype("int64")}


def append_cycles(
    repo,
    version: Version,
    kind: str,
    cycles: Sequence[tuple[np.datetime64, Sequence[str]]],
    registry,
    workers: int = 4,
    incomplete: Sequence[dict] = (),
    batch: int | None = None,
    listed_at: datetime.datetime | None = None,
) -> int:
    """Append the cycles ``[(init_time, urls), ...]`` of one kind; returns the cycles written.

    ``urls`` are a cycle's files in time order (see :meth:`Version.segments`). Only cycles the
    store already holds are skipped, so a rerun is a no-op. The main axis is never reordered:

    * cycles after the kind's last ``init_time`` are appended to the kind group, in one
      commit;
    * cycles not held but at or before that tail (a late upload, a gap filled) go to the
      sibling group ``<kind>/late``, time-sorted, in a second commit, each logged. When they
      do not follow ``late``'s latest group in time, they start a new group (``eN+1``), so
      every group's axis is sorted and nothing is discarded.

    Each group holds one subgroup per encoding (``e1``, ``e2`` ...), recorded in its
    ``encodings`` attribute, so no cycle is dropped and no array mixes encodings.
    ``incomplete`` lists cycles missing a file. Those not held are recorded once each in the
    kind group's ``skipped_cycles`` attribute with reason ``incomplete``.

    ``listed_at`` (when the files were listed, :attr:`Listing.listed_at`) is stored as every
    reference's checksum: reading a source object modified after it fails, which covers the
    minutes between listing and writing. Without it the write time is used.

    Raises:
        StructureMismatch: when a cycle is outside ``version`` or a file's mesh has a node
            count other than the version's.
        CompactDataset: when a file of a new encoding has a compact dataset.
        icechunk.ConflictError: when another writer committed to the same groups first. Nothing
            of this call is kept; rerun it, and it skips what the other writer wrote.
    """
    import icechunk
    import zarr

    for init, urls in cycles:
        if not version.holds(init):
            raise StructureMismatch(f"{urls[0]}: cycle {init} is outside {version.name}")
    base = group_name(kind)
    late_base = f"{base}/late"
    batch = batch or (OPEN_BATCH if kind.startswith("fields") else max(len(cycles), 1))
    session = repo.writable_session("main")
    main_held = committed_inits(session, base)
    late_held = committed_inits(session, late_base)
    held = _ns(main_held) | _ns(late_held)
    last = main_held.max() if main_held.size else None
    fresh = sorted(
        {int(np.datetime64(t, "ns").astype("int64")): (t, tuple(u)) for t, u in cycles}.items()
    )
    fresh = [c for n, c in fresh if n not in held]
    todo = [c for c in fresh if last is None or c[0] > last]
    late = [c for c in fresh if last is not None and c[0] <= last]
    gaps = [
        {**c, "reason": "incomplete"}
        for c in incomplete
        if int(np.datetime64(c["init_time"], "ns").astype("int64")) not in held
    ]
    written = 0
    if todo or gaps:
        if todo:
            _append_runs(
                session, version, kind, base, todo, registry, workers, batch, listed_at=listed_at
            )
        root = zarr.open_group(session.store, path=base, mode="a")
        if root.attrs.get("source_kind") != kind:
            root.attrs["source_kind"] = kind
        for item in note_skipped(root, gaps):
            logger.warning(f"{version.name} {kind}: incomplete cycle {item}")
        if session.has_uncommitted_changes:
            span = [str(t)[:13] for t, _ in todo] or [c["init_time"][:13] for c in gaps]
            session.commit(
                f"{version.name} {kind}: {span[0]}..{span[-1]} ({len(todo)} cycles, virtual)",
                rebase_with=icechunk.ConflictDetector(),
            )
        written += len(todo)
    if late:
        session = repo.writable_session("main")
        known = encodings(session, late_base)
        tail = None
        if known:
            last_group = f"{late_base}/{known[-1]['group']}"
            tail = xr.open_zarr(session.store, group=last_group, consolidated=False)[
                "init_time"
            ].values.max()
        fresh_group = tail is not None and late[0][0] <= tail
        for init, urls in late:
            logger.warning(f"{version.name} {kind}: late cycle {init} goes to {late_base}")
        _append_runs(
            session,
            version,
            kind,
            late_base,
            late,
            registry,
            workers,
            batch,
            new=fresh_group,
            listed_at=listed_at,
        )
        group = zarr.open_group(session.store, path=late_base, mode="a")
        group.attrs["late_note"] = (
            "cycles that arrived after later cycles were written, each run time-sorted in its "
            "own encoding group; the kind group's init_time is never reordered"
        )
        session.commit(
            f"{version.name} {kind}: {len(late)} late cycle(s), virtual",
            rebase_with=icechunk.ConflictDetector(),
        )
        written += len(late)
    return written


@dataclass
class Listing:
    """What :func:`list_cycles` found.

    Attributes:
        complete: Per kind, the cycles with every file, as ``[(init_time, urls), ...]``.
        partial: Per kind, the cycles missing a file:
            ``{"init_time", "missing": [file kinds], "present": [keys]}``.
        ledger: Store-level entries, one per key or day: ``{"day", "reason": "missing_day"}``
            for a day folder that does not exist, ``{"day", "key", "reason": "unknown_kind"}``
            for a file of no known kind.
        excluded: Per day, files counted per :data:`EXCLUDED` category (and ``rerun`` for
            rerun folders, ``other_version`` for cycles of the neighbouring version).
        listed_at: When the listing started (UTC, rounded up to the second), stored as the
            references' checksum.
    """

    complete: dict[str, list[tuple[np.datetime64, tuple[str, ...]]]]
    partial: dict[str, list[dict]]
    ledger: list[dict]
    excluded: dict[str, dict[str, int]]
    listed_at: datetime.datetime | None = None


def list_cycles(version: Version, start: datetime.date, end: datetime.date, fs=None) -> Listing:
    """Cycles of ``version`` on ``[start, end]``, complete and incomplete, per kind.

    A cycle is complete when every file of :meth:`Version.segments` is listed. Every other
    key of the day folders is accounted for in :class:`Listing`'s ``ledger`` or ``excluded``.
    """
    if fs is None:
        import s3fs

        fs = s3fs.S3FileSystem(
            anon=True,
            client_kwargs={"region_name": REGION},
            config_kwargs={"user_agent_extra": USER_AGENT},
        )
    listing_start = listing_time()  # just before listing; raised below to the newest object listed
    modified: list[datetime.datetime] = []
    start = max(start, version.first)
    end = min(end, version.last) if version.last else end
    pattern = re.compile(rf"^{re.escape(version.prefix)}\.t(?P<cycle>\d\d)z\.(?P<kind>.+)\.nc$")
    owner = {seg: kind for kind, segs in version.kinds for seg in segs}
    found_files: dict[str, dict[np.datetime64, dict[str, str]]] = {
        kind: {} for kind in version.kind_names
    }
    ledger: list[dict] = []
    excluded: dict[str, dict[str, int]] = {}
    for day in pd.date_range(start, end, freq="D").date:
        stamp = day.isoformat()
        folder = f"{BUCKET}/{version.prefix}.{day.strftime('%Y%m%d')}"
        try:
            entries = fs.ls(folder, detail=True)
        except FileNotFoundError:
            ledger.append({"day": stamp, "reason": "missing_day"})
            logger.warning(f"{version.name}: no day folder {folder}")
            continue
        counts = excluded.setdefault(stamp, {})
        for entry in entries:
            key = entry["name"] if isinstance(entry, dict) else entry
            name = key.rsplit("/", 1)[-1]
            if isinstance(entry, dict) and entry.get("type") == "directory":
                counts["rerun"] = counts.get("rerun", 0) + 1
                continue
            found = pattern.match(name)
            if found and found["kind"] in owner and found["cycle"] in CYCLES:
                init = init_time(day, found["cycle"])
                if not version.holds(init):
                    counts["other_version"] = counts.get("other_version", 0) + 1
                    continue
                kind = owner[found["kind"]]
                cycle = found_files[kind].setdefault(init, {})
                cycle[found["kind"]] = f"s3://{key}"
                if isinstance(entry, dict) and entry.get("LastModified"):
                    modified.append(entry["LastModified"])
                continue
            category = next((c for c, rx in EXCLUDED if rx.search(name)), None)
            if category:
                counts[category] = counts.get(category, 0) + 1
            else:
                ledger.append({"day": stamp, "key": f"s3://{key}", "reason": "unknown_kind"})
        if counts.get("other_version"):
            logger.info(
                f"{version.name}: {counts['other_version']} file(s) of {stamp} belong to "
                "the neighbouring version"
            )
    complete: dict[str, list[tuple[np.datetime64, tuple[str, ...]]]] = {}
    partial: dict[str, list[dict]] = {}
    for kind, cycles in found_files.items():
        segs = version.segments(kind)
        complete[kind], partial[kind] = [], []
        for init, files in sorted(cycles.items()):
            if all(seg in files for seg in segs):
                complete[kind].append((init, tuple(files[seg] for seg in segs)))
            else:
                missing = [seg for seg in segs if seg not in files]
                present = [files[seg] for seg in segs if seg in files]
                partial[kind].append(
                    {"init_time": str(init)[:16], "missing": missing, "present": present}
                )
    listed_at = checksum_time(max([listing_start, *(checksum_time(m) for m in modified)]))
    return Listing(complete, partial, ledger, excluded, listed_at)


def note_listing(repo, version: Version, listing: Listing) -> None:
    """Record a listing's store-level ledger and excluded counts in the root attributes."""
    import icechunk
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    for item in note_skipped(root, listing.ledger, attr="skipped_keys"):
        logger.warning(f"{version.name}: not referenced {item}")
    held = json.loads(root.attrs.get("excluded_files_per_day", "{}"))
    merged = {**held, **{day: c for day, c in listing.excluded.items() if c}}
    if merged != held:
        root.attrs["excluded_files_per_day"] = json.dumps(merged, sort_keys=True)
    if session.has_uncommitted_changes:
        session.commit(f"{version.name}: listing ledger", rebase_with=icechunk.ConflictDetector())


def resume_day(repo, version: Version) -> datetime.date:
    """Day to resume ``version`` from: the oldest last cycle of its kinds, or its start.

    Kinds with no cycles yet are left out (some kinds exist only in part of a version), so
    a kind that starts late is picked up only by a run that lists its days; run from
    ``version.first`` to backfill one.
    """
    session = repo.readonly_session("main")
    lasts = []
    for kind in version.kind_names:
        held = committed_inits(session, group_name(kind))
        if held.size:
            lasts.append(held.max())
    if not lasts:
        return version.first
    return min(lasts).astype("datetime64[D]").astype(datetime.date)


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
    relist_days: int = 3,
) -> dict[str, int]:
    """Append every kind's cycles of ``[start, end]``; returns cycles appended per kind.

    ``start=None`` resumes from :func:`resume_day`, less ``relist_days`` days, so files that
    arrived late for days already written are found (they go to the ``late`` groups). Run
    ``end`` at least a day behind the present: a cycle still being uploaded is recorded as
    incomplete, and appended to ``late`` once complete.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(version.store_prefix, config=virtual_config())
    registry = registry or make_registry()
    ensure_root(repo, version)
    if start is None:
        start = resume_day(repo, version) - datetime.timedelta(days=relist_days)
    listing = list_cycles(version, start, end, fs=fs)
    note_listing(repo, version, listing)
    listed, partial = listing.complete, listing.partial
    candidates = [listed[k][0][1][0] for k in MESH_SOURCE_KINDS if listed.get(k)]
    if candidates:
        write_mesh(repo, version, candidates, registry)
    totals = {}
    for kind in kinds or version.kind_names:
        items = listed.get(kind, [])
        total = 0
        for i in range(0, max(len(items), 1), chunk_cycles):
            batch = items[i : i + chunk_cycles]
            upto = batch[-1][0] if batch and i + chunk_cycles < len(items) else None
            gaps = [
                c
                for c in partial.get(kind, [])
                if upto is None or np.datetime64(c["init_time"]) <= upto
            ]
            partial[kind] = [c for c in partial.get(kind, []) if c not in gaps]
            total += append_cycles(
                repo,
                version,
                kind,
                batch,
                registry,
                workers,
                incomplete=gaps,
                listed_at=listing.listed_at,
            )
        totals[kind] = total
        logger.info(f"{version.name} {kind}: {total} cycle(s) appended")
    return totals


#: Error texts of transient failures: throttling, server errors, timeouts, dropped links.
TRANSIENT = re.compile(
    r"\b(429|50[0-4])\b|slow ?down|throttl|service ?unavailable|internal ?error|time[d ]?out|"
    r"connection|reset by peer|broken pipe|closed before message|temporarily",
    re.IGNORECASE,
)


def is_transient(exc: BaseException) -> bool:
    """Whether ``exc`` is worth retrying: throttling, 5xx, timeouts and connection errors.

    Missing objects (404, ``NotFound``), refused access and commit conflicts are not.
    """
    import icechunk
    from obstore.exceptions import NotFoundError, PermissionDeniedError

    if isinstance(exc, (icechunk.ConflictError, FileNotFoundError, NotFoundError)):
        return False
    if isinstance(exc, (PermissionError, PermissionDeniedError)):
        return False
    if isinstance(exc, (TimeoutError, ConnectionError)):
        return True
    text = f"{type(exc).__name__}: {exc}"
    if re.search(r"\b404\b|not ?found|no ?such ?key", text, re.IGNORECASE):
        return False
    return bool(TRANSIENT.search(text))


def _with_retries(read, attempts: int = 5, base: float = 1.0, cap: float = 30.0):
    """``read()``, retried with full-jitter backoff while :func:`is_transient` holds.

    Anything else, a 404 included, is raised at once.
    """
    import time

    for attempt in range(1, attempts + 1):
        try:
            return read()
        except Exception as exc:
            if attempt == attempts or not is_transient(exc):
                raise
            delay = random.uniform(0, min(cap, base * 2**attempt))
            logger.warning(f"read failed ({type(exc).__name__}: {exc}); retry {attempt}")
            time.sleep(delay)


class _Source:
    """One source file opened directly (h5py for netCDF-4, netCDF4 for classic netCDF)."""

    def __init__(self, url: str):
        self.url = url

    def __enter__(self):
        import h5py

        self._file = _fs_open(self.url)
        if self._file.read(4).startswith(b"\x89HDF"):
            self._file.seek(0)
            self._src = h5py.File(self._file, "r")
            self.hdf5 = True
        else:
            import netCDF4

            self._file.close()
            target = self.url
            if target.startswith("s3://"):
                bucket, key = target[5:].split("/", 1)
                target = f"https://{bucket}.s3.amazonaws.com/{key}#mode=bytes"
            elif target.startswith("file://"):
                target = target[7:]
            self._src = netCDF4.Dataset(target)
            self._src.set_auto_maskandscale(False)
            self.hdf5 = False
        return self

    def __exit__(self, *exc):
        self._src.close()
        if self.hdf5:
            self._file.close()

    def has(self, var: str) -> bool:
        return var in self._src.variables if not self.hdf5 else var in self._src

    def outputs(self) -> int:
        """Outputs (``time`` length) of the file."""
        if not self.has("time"):
            return 1
        return int(self._src["time"].shape[0])

    def read(self, var: str, index=()) -> np.ndarray:
        """Raw values of ``var[index]``: no scaling, no masking."""
        return np.asarray(self._src[var][index])

    def attr(self, var: str, name: str) -> str:
        value = self._src[var].attrs[name] if self.hdf5 else self._src[var].getncattr(name)
        return value.decode() if isinstance(value, bytes) else str(value)

    def times(self) -> np.ndarray:
        """The file's ``time`` decoded, as ``datetime64[ns]``."""
        from xarray.coding.times import decode_cf_datetime

        units = self.attr("time", "units")
        return np.asarray(decode_cf_datetime(self.read("time"), units)).astype("datetime64[ns]")


def _diff(mine: np.ndarray, theirs: np.ndarray) -> float:
    """Largest absolute difference of two arrays.

    NaN against NaN is equal; NaN against a value (a masked or missing store value), or a
    shape mismatch, is infinite.
    """
    mine, theirs = np.asarray(mine), np.asarray(theirs)
    if mine.shape != theirs.shape:
        return float("inf")
    if mine.dtype.kind in "OUSb" or theirs.dtype.kind in "OUSb":
        return float(np.sum(mine.astype(str) != theirs.astype(str)))
    if mine.dtype.kind == "M":
        mine, theirs = mine.astype("int64"), theirs.astype("int64")
        bad = mine != theirs
        return float(bad.sum())
    m, t = mine.astype("f8"), theirs.astype("f8")
    if not np.array_equal(np.isnan(m), np.isnan(t)):
        return float("inf")
    finite = ~np.isnan(m)
    return float(np.max(np.abs(m[finite] - t[finite]), initial=0))


def open_parts(store, kind: str, late: bool = False) -> list[tuple[str, xr.Dataset]]:
    """The encoding groups of ``kind`` (or of its ``late`` group) as ``[(path, dataset)]``."""
    import zarr

    base = group_name(kind) + ("/late" if late else "")
    try:
        root = zarr.open_group(store, path=base, mode="r")
    except (FileNotFoundError, KeyError, zarr.errors.GroupNotFoundError):
        return []
    entries = json.loads(root.attrs.get("encodings", "[]"))
    return [
        (
            f"{base}/{e['group']}",
            xr.open_zarr(store, group=f"{base}/{e['group']}", consolidated=False),
        )
        for e in entries
    ]


def readback(
    store,
    version: Version,
    samples: int = 3,
    seed: int = 0,
    width: int = 2000,
    source_root: str | None = None,
) -> list[dict]:
    """Compare what ``store`` reads with the source files read directly (not by reference).

    Checks, each a record with ``max_abs_diff`` (0 when equal; for times and names, the count
    of mismatches):

    * the mesh: ``width`` nodes of every mesh variable against the mesh's source file;
    * per group (late groups included), ``samples`` random cycles: one output step (or the
      maxima) of every variable over ``width`` nodes or every station, the cycle's
      ``valid_time`` (or ``source_time``) in full, and for points the station table.

    ``source_root`` replaces ``s3://<bucket>/`` (tests).
    """
    import zarr

    root_url = source_root or CONTAINER
    rng = np.random.default_rng(seed)
    out: list[dict] = []
    try:
        mesh = xr.open_zarr(
            store, group="mesh", consolidated=False, mask_and_scale=False, decode_times=False
        )
    except (FileNotFoundError, KeyError, zarr.errors.GroupNotFoundError):
        mesh = None
    if mesh is not None:
        url = mesh.attrs["mesh_source"]
        if source_root:
            url = source_root + url.split(CONTAINER, 1)[-1] if url.startswith(CONTAINER) else url
        with _Source(url) as src:
            for var in mesh.variables:
                dims = mesh[var].dims
                sel, index = {}, ()
                if "node" in dims and dims[0] == "node":
                    lo = int(rng.integers(max(mesh.sizes["node"] - width, 1)))
                    sel, index = {"node": slice(lo, lo + width)}, (slice(lo, lo + width),)
                mine = _with_retries(lambda: mesh[var].isel(sel).values)
                source_name = mesh[var].attrs.get("source_name", var)
                theirs = _with_retries(lambda: src.read(source_name, index))
                out.append(
                    {"group": "mesh", "var": var, "file": url, "max_abs_diff": _diff(mine, theirs)}
                )
    groups = [
        (kind, path, got)
        for kind in version.kind_names
        for late in (False, True)
        for path, got in open_parts(store, kind, late=late)
    ]
    if mesh is not None:
        out.extend(_mesh_against_cycles(mesh, groups, version, root_url, rng, width))
    for kind, path, got in groups:
        # Data are compared raw on both sides: fill values stay values, not NaN.
        raw = xr.open_zarr(
            store, group=path, consolidated=False, mask_and_scale=False, decode_times=False
        )
        for i in rng.choice(got.sizes["init_time"], min(samples, got.sizes["init_time"]), False):
            init = got.init_time.values[i]
            day = init.astype("datetime64[D]").astype(datetime.date)
            cycle = str(init)[11:13]
            urls = [root_url + version.key(day, cycle, seg) for seg in version.segments(kind)]
            step = int(rng.integers(got.sizes["step"])) if "step" in got.sizes else None
            record = {"group": path, "kind": kind, "init_time": str(init)[:16], "step": step}
            sources = [_with_retries(lambda: _Source(u).__enter__()) for u in urls]
            try:
                times = np.concatenate([s.times() for s in sources])
                for name in ("valid_time", "source_time"):
                    if name in got.coords:
                        mine = got[name].isel(init_time=i).values
                        out.append({**record, "var": name, "max_abs_diff": _diff(mine, times)})
                if kind.startswith("points"):
                    table = {
                        "station_name": station_names(sources[0].read("station_name")),
                        "station_x": sources[0].read("x").astype("float64"),
                        "station_y": sources[0].read("y").astype("float64"),
                    }
                    for name, theirs in table.items():
                        diff = _diff(got[name].values, theirs)
                        out.append({**record, "var": name, "max_abs_diff": diff})
                for var in got.data_vars:
                    if "init_time" not in got[var].dims:
                        continue
                    along = "node" if "node" in got[var].dims else "station"
                    lo = int(rng.integers(max(got.sizes[along] - width, 1)))
                    sel = {"init_time": i, along: slice(lo, lo + width)}
                    if step is not None:
                        sel["step"] = step
                    mine = _with_retries(lambda: raw[var].isel(sel).values)
                    offset, theirs, seg_url = step or 0, None, urls[0]
                    for src in sources:
                        if step is None:
                            theirs = src.read(var, (slice(lo, lo + width),))
                            seg_url = src.url
                            break
                        if offset < src.outputs():
                            theirs = src.read(var, (offset, slice(lo, lo + width)))
                            seg_url = src.url
                            break
                        offset -= src.outputs()
                    diff = float("inf") if theirs is None else _diff(mine, theirs)
                    out.append({**record, "var": var, "file": seg_url, "max_abs_diff": diff})
            finally:
                for src in sources:
                    src.__exit__(None, None, None)
    return out


def _mesh_against_cycles(mesh, groups, version: Version, root_url: str, rng, width: int):
    """The stored mesh's ``x``/``y`` against a random ``fields`` cycle's own file.

    The mesh check above reads the file the mesh was loaded from; this one reads another.
    """
    fields = [(kind, got) for kind, _, got in groups if kind.startswith("fields")]
    if not fields:
        return []
    kind, got = fields[int(rng.integers(len(fields)))]
    i = int(rng.integers(got.sizes["init_time"]))
    init = got.init_time.values[i]
    day = init.astype("datetime64[D]").astype(datetime.date)
    url = root_url + version.key(day, str(init)[11:13], version.segments(kind)[0])
    lo = int(rng.integers(max(mesh.sizes["node"] - width, 1)))
    rows = []
    with _Source(url) as src:
        for var in ("x", "y"):
            if var in mesh.variables and src.has(var):
                mine = mesh[var].isel(node=slice(lo, lo + width)).values
                theirs = src.read(var, (slice(lo, lo + width),))
                rows.append(
                    {"group": "mesh", "var": var, "file": url, "max_abs_diff": _diff(mine, theirs)}
                )
    return rows


class VerifyFailed(AssertionError):
    """A readback found values that differ from the source."""


def verify(store, version: Version, samples: int = 3, seed: int = 0, **kwargs) -> list[dict]:
    """:func:`readback`, raising :class:`VerifyFailed` on any difference or when nothing ran."""
    rows = readback(store, version, samples=samples, seed=seed, **kwargs)
    bad = [r for r in rows if r["max_abs_diff"] != 0]
    if not rows or bad:
        raise VerifyFailed(f"{len(bad)} of {len(rows)} checks differ: {bad[:5]}")
    logger.info(f"{version.name}: verify passed, {len(rows)} checks")
    return rows


def open_stofs_2d(version: str, kind: str = "fields.cwl", prefix: str | None = None):
    """Open one kind of a store lazily and anonymously; reads go to the NOAA bucket.

    Returns the kind's encoding groups as one dataset joined on ``init_time``: the groups
    differ in how the source encodes its chunks, which a lazy read does not see. Late cycles
    (``<kind>/late``) are not included; open them with :func:`open_parts`.
    ``kind="mesh"`` opens the mesh.

    Raises:
        ValueError: when the groups' station tables or output counts differ (open them one
            by one with :func:`open_parts` then), or ``init_time`` is not strictly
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
    if kind == "mesh":
        return xr.open_zarr(store, group="mesh", consolidated=False)
    return join_parts([ds for _, ds in open_parts(store, kind)], kind)


def join_parts(parts: list[xr.Dataset], kind: str) -> xr.Dataset:
    """Encoding groups joined on ``init_time``; see :func:`open_stofs_2d` for what raises."""
    if not parts:
        raise ValueError(f"{kind}: no groups")
    if len(parts) > 1:
        sizes = {(ds.sizes.get("station"), ds.sizes.get("step")) for ds in parts}
        if len(sizes) > 1:
            raise ValueError(f"{kind}: encoding groups differ in stations or outputs: {sizes}")
        for name in ("station_name", "station_x", "station_y"):
            if name in parts[0].coords:
                first = parts[0][name].values
                if any(not np.array_equal(ds[name].values, first) for ds in parts[1:]):
                    raise ValueError(f"{kind}: encoding groups differ in {name}")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            joined = xr.concat(parts, dim="init_time", join="exact", combine_attrs="drop_conflicts")
    else:
        joined = parts[0]
    inits = joined.init_time.values
    if inits.size > 1 and not (np.diff(inits.astype("int64")) > 0).all():
        raise ValueError(f"{kind}: init_time is not strictly increasing")
    return joined


def main(argv=None) -> None:
    """Append ``--start``..``--end`` of one version, ``--chunk-cycles`` per commit."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--version", required=True, choices=[v.name for v in VERSIONS])
    parser.add_argument("--start", type=datetime.date.fromisoformat, default=None)
    parser.add_argument("--end", type=datetime.date.fromisoformat, required=True)
    parser.add_argument("--kinds", nargs="*", default=None)
    parser.add_argument("--chunk-cycles", type=int, default=SPLIT_CYCLES)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument(
        "--verify",
        type=int,
        default=0,
        metavar="N",
        help="after the run, read back N random cycles per group against the source; "
        "exit non-zero on any difference",
    )
    args = parser.parse_args(argv)
    version = version_named(args.version)
    run(
        version,
        args.start,
        args.end,
        kinds=args.kinds,
        chunk_cycles=args.chunk_cycles,
        workers=args.workers,
    )
    if args.verify:
        import icechunk

        from planetary_datasets.config import get_config

        repo = icechunk.Repository.open(
            get_config().icechunk_storage(version.store_prefix),
            config=virtual_config(),
            authorize_virtual_chunk_access=icechunk.containers_credentials(
                {CONTAINER: icechunk.s3_anonymous_credentials()}
            ),
        )
        verify(repo.readonly_session("main").store, version, samples=args.verify)


if __name__ == "__main__":
    main()
