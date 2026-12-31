"""Virtual Icechunk stores of ODIM_H5 polar volumes (PVOL), sweep by sweep, read in place.

An ODIM_H5 polar volume is one HDF5 file per radar and volume time: ``/datasetN`` is one
sweep (``where``: ``elangle``, ``nrays``, ``nbins``, ``rscale``, ``rstart``, ``a1gate``;
``what``: start and end date/time; ``how``: per-ray ``startazA``/``stopazA``) and
``/datasetN/dataM`` one quantity of it (``what``: ``quantity``, ``gain``, ``offset``,
``nodata``, ``undetect``; ``data``: the ``(nrays, nbins)`` codes, chunked and deflated).

The codes stay in the source files. Every HDF5 chunk of every quantity becomes one virtual
chunk reference, so the store holds only references and small per-sweep metadata, and
reads fetch the source bytes with range GETs and decode them with the same filters HDF5
used (deflate, optionally after byte shuffle). Nothing is quantized, cropped or re-encoded.

One store per radar. Sweeps are grouped by nominal elevation and range resolution:

    /sweep_<elangle>_<rscale>m[_vN]/
        <QUANTITY>            (time, azimuth, range) source dtype, HDF5 chunking, codes
        <QUANTITY>_scale      (time, 4) float64: gain, offset, nodata, undetect; NaN where
                              the volume has no such quantity (its codes then read as fill)
        time, end_time        (time,) int64 seconds since 1970, sweep start and end
        volume_time           (time,) int64 seconds, the volume's nominal time
        elangle               (time,) float64 degrees
        a1gate                (time,) int32 index of the first ray recorded
        startazA, stopazA     (time, azimuth) float64 degrees, NaN if the file has none
        azimuth, range        coordinates: ray centres (degrees), gate centres (metres)
    /volumes/                 (volume,) time, key, size, last_modified, sweeps, problem,
                              odim_version: every volume considered, referenced or not
    /late/                    volumes that arrived behind a newer indexed one

A sweep whose ODIM version (``what/version``), ``nrays``, ``nbins``, ``rstart`` or a
quantity's dtype, chunking or filters differ from its group's gets the next variant group
``_v2`` .. ``_v{MAX_VARIANTS}``; the group's ``layout`` attribute records what it holds.
A quantity new to a group is added with earlier times left unreferenced (fill) and their
scale NaN.

Partial volumes (ORD): a radar may send one volume as several files, one per group of
quantities. :func:`group_partial_rows` groups files by nominal time and elevation set,
:func:`merge_volumes` merges their sweeps (each quantity references its own file) and the
merged sweeps go only to groups with exactly that quantity set (``exact_quantities`` in the
layout). The volume's ``/volumes`` key is its file keys joined by ``|``. Two scans (elevation
sets) at one nominal time are two volumes with separate groups (``series`` in the layout, the
elevations in the group's ``elevations`` attribute) and separate time axes; a file that
arrives after its volume was written is recorded in ``/late`` and never referenced.

The time axis of every group only grows: a volume at or before the store's newest is late
(``/late``, never referenced) and a volume whose sweep would not be after its group's
newest is recorded with the problem and not referenced. Each batch is one commit; a lost
commit race raises ``icechunk.ConflictError`` with nothing written, and a rerun of the
same rows writes them once.

Costs (FMI, 13 sweeps x 16 quantities, 20x20 chunks): about 70k references and 0.55 MB of
manifests per volume; a volume is downloaded once (about 25 MB) to read its chunk table.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd
from loguru import logger

#: Joins the keys of the files of one partial volume into its ``/volumes`` key.
KEY_SEP = "|"
SCALE_FIELDS = ("gain", "offset", "nodata", "undetect")
MAX_VARIANTS = 8
#: Variant groups of one sweep name for partial volumes, where every scan and quantity set
#: of a radar takes one. Past it a run fails (:class:`VariantLimitError`) and writes nothing.
MAX_SERIES_VARIANTS = 64
TIME_CHUNK = 512
#: HDF5 filter ids this reader turns into zarr codecs: deflate and shuffle.
DEFLATE, SHUFFLE = 1, 2
#: Pseudo filter id of a quantity whose chunk is a whole zip archive entry holding the file
#: (:mod:`planetary_datasets.providers.odim.rq0`); its codec reads the quantity out of it.
ZIP_MEMBER = 32100
VOLUME_ARRAYS = {
    "time": "int64",
    "key": str,
    "size": "int64",
    "last_modified": "int64",
    "sweeps": "int32",
    "problem": str,
    "odim_version": str,
}
#: The skip ledger: one row per key each time it is left out, with why.
SKIPPED_ARRAYS = {
    "time": "int64",
    "key": str,
    "kind": str,
    "reason": str,
    "seen": "int64",
}
LATE_ARRAYS = {
    "time": "int64",
    "key": str,
    "size": "int64",
    "last_modified": "int64",
    "reason": str,
    "arrival": "int64",
}


class VariantLimitError(RuntimeError):
    """A sweep needs more variant groups than :data:`MAX_SERIES_VARIANTS`.

    Raised, never recorded: the batch commits nothing and the files stay unreferenced, so a
    rerun after the limit is raised reads them again.
    """


class VolumeError(ValueError):
    """The file is not an ODIM_H5 polar volume this module can reference."""


@dataclass
class QuantityIndex:
    """Where the codes of one quantity of one sweep live in the file."""

    dtype: str
    chunks: tuple[int, int]
    filters: tuple[tuple[int, tuple[int, ...]], ...]
    fill_value: Any
    scale: tuple[float, float, float, float]
    refs: list[tuple[int, int, int, int]] = field(default_factory=list)
    #: The object holding the codes and its last-modified time, when the sweep's quantities
    #: come from several files (:func:`merge_volumes`); empty means the volume's own file.
    key: str = ""
    modified: Any = None

    @property
    def spec(self) -> dict:
        """What an array must share with this quantity to take its references."""
        return {
            "dtype": self.dtype,
            "chunks": list(self.chunks),
            "filters": [[fid, list(values)] for fid, values in self.filters],
            "fill_value": _fill_text(self.fill_value),
        }


@dataclass
class SweepIndex:
    """One ``/datasetN`` of a polar volume."""

    dataset: str
    elangle: float
    rscale: float
    rstart: float
    nrays: int
    nbins: int
    a1gate: int
    start: int
    end: int
    startaz: np.ndarray | None
    stopaz: np.ndarray | None
    quantities: dict[str, QuantityIndex]
    odim_version: str = ""
    #: Whether the group takes only sweeps with exactly this quantity set.
    exact_quantities: bool = False
    #: The elevation set of the volume's scan (text); a group takes one scan's sweeps only.
    series: str = ""
    #: The scan's nominal elevation this sweep belongs to (the group name uses it, the
    #: measured ``elangle`` stays in the group's ``elangle`` array); None: ``elangle``.
    nominal: float | None = None
    #: Which of the volume's sweeps at this elevation and range resolution this is (0 for
    #: the first); a later one goes to its own ``_n<nth>`` group (:func:`number_occurrences`).
    nth: int = 0
    #: The group name before any variant suffix, when set (:func:`name_by_shape`).
    name: str = ""

    @property
    def base(self) -> str:
        """The group name before any variant suffix."""
        if self.name:
            return self.name
        elevation = self.elangle if self.nominal is None else self.nominal
        suffix = f"_n{self.nth}" if self.nth else ""
        return f"sweep_{elevation:05.2f}_{self.rscale:g}m{suffix}"

    @property
    def layout(self) -> dict:
        """The group ``layout`` attribute this sweep needs."""
        layout = {
            "odim_version": self.odim_version,
            "nrays": self.nrays,
            "nbins": self.nbins,
            "rscale": self.rscale,
            "rstart": self.rstart,
            "quantities": {name: q.spec for name, q in self.quantities.items()},
        }
        if self.exact_quantities:
            layout["exact_quantities"] = True
        if self.series:
            layout["series"] = self.series
        return layout


@dataclass
class VolumeIndex:
    """The sweeps of one polar volume file."""

    version: str
    source: str
    lat: float
    lon: float
    height: float
    sweeps: list[SweepIndex]


def nominal_elevation(series: str, elangle: float) -> float:
    """The elevation of the scan ``series`` (``0.5_1_1.6``) nearest to ``elangle``."""
    return min((float(e) for e in series.split("_")), key=lambda e: abs(e - elangle))


def occurrence_numbers(sweeps: Sequence[SweepIndex], levels: Sequence[float], digits: int) -> list:
    """How many sweeps before each one, in file order, share its level and range resolution.

    ``levels`` is each sweep's elevation (the nominal one if it has one); two sweeps share a
    level when they agree to ``digits`` decimals. The one count behind both the sweep groups
    of :func:`number_occurrences` and the files merged by :func:`merge_volumes`.
    """
    seen: dict[tuple[float, float], int] = {}
    numbers = []
    for sweep, level in zip(sweeps, levels):
        key = (round(level, digits), sweep.rscale)
        numbers.append(seen.get(key, 0))
        seen[key] = numbers[-1] + 1
    return numbers


def number_occurrences(sweeps: Sequence[SweepIndex]) -> None:
    """Set ``nth`` on sweeps that repeat an elevation (group name, 2 decimals) and rscale.

    The count follows the file's dataset order, so a reader finds the same sweep again. A
    repeat goes to its own ``_n<nth>`` group; without this a volume that repeats an elevation
    is recorded with a problem (a group's times only grow).
    """
    levels = [s.elangle if s.nominal is None else s.nominal for s in sweeps]
    for sweep, number in zip(sweeps, occurrence_numbers(sweeps, levels, 2)):
        sweep.nth = number


def name_by_shape(sweeps: Sequence[SweepIndex]) -> None:
    """Name each sweep's group by its ray count, bins and range resolution only.

    For files whose elevations and sweep sets are not stable enough to form scans: every
    sweep keeps its measured elevation in the group's ``elangle`` array, in file order on
    the group's own time axis. The nth sweep of a file with the same shape goes to the
    group ``_n<nth>``, so sweeps of one file never share a time axis position.
    """
    seen: dict[str, int] = {}
    for sweep in sweeps:
        base = f"sweep_shape_{sweep.nrays}x{sweep.nbins}_{sweep.rscale:g}m"
        nth = seen.get(base, 0)
        seen[base] = nth + 1
        sweep.name = f"{base}_n{nth}" if nth else base


def index_per_file(raw: bytes) -> VolumeIndex:
    """:func:`index_volume` with every sweep named by its shape (:func:`name_by_shape`)."""
    index = index_volume(raw)
    name_by_shape(index.sweeps)
    return index


def _fill_text(value):
    """A fill value that compares equal to itself in a layout: NaN becomes ``"NaN"``."""
    value = _json_scalar(value)
    return "NaN" if isinstance(value, float) and np.isnan(value) else value


def _fill_value(spec_value):
    return np.nan if spec_value == "NaN" else spec_value


def _json_scalar(value):
    value = value.item() if hasattr(value, "item") else value
    return float(value) if isinstance(value, float) else int(value)


def _text(value) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def _odim_seconds(date, time) -> int:
    stamp = dt.datetime.strptime(_text(date) + _text(time), "%Y%m%d%H%M%S")
    return int(stamp.replace(tzinfo=dt.timezone.utc).timestamp())


def _filters(dataset) -> tuple[tuple[int, tuple[int, ...]], ...]:
    plist = dataset.id.get_create_plist()
    out = []
    for i in range(plist.get_nfilters()):
        fid, _flags, values = plist.get_filter(i)[:3]
        if fid not in (DEFLATE, SHUFFLE):
            raise VolumeError(f"{dataset.name}: HDF5 filter {fid} is not supported")
        out.append((int(fid), tuple(int(v) for v in values)))
    return tuple(out)


def _quantity(data, scale: tuple[float, ...], file_size: int) -> QuantityIndex:
    if data.ndim != 2:
        raise VolumeError(f"{data.name}: {data.ndim}-d data")
    import h5py

    dtype = data.dtype
    layout = data.id.get_create_plist().get_layout()
    if layout == h5py.h5d.COMPACT:
        raise VolumeError(
            f"{data.name}: compact storage (inside the object header) is not referenced"
        )
    if data.chunks is None:
        offset = data.id.get_offset()
        if offset is None:
            raise VolumeError(f"{data.name}: contiguous data with no storage")
        chunks = tuple(int(n) for n in data.shape)
        refs = [(0, 0, int(offset), int(data.id.get_storage_size()))]
        filters: tuple = ()
    else:
        chunks = tuple(int(n) for n in data.chunks)
        filters = _filters(data)
        refs = []
        for i in range(data.id.get_num_chunks()):
            info = data.id.get_chunk_info(i)
            if info.filter_mask:
                raise VolumeError(f"{data.name}: a chunk skips a filter")
            refs.append(
                (
                    info.chunk_offset[0] // chunks[0],
                    info.chunk_offset[1] // chunks[1],
                    int(info.byte_offset),
                    int(info.size),
                )
            )
    for _, _, offset, length in refs:
        if offset + length > file_size:
            raise VolumeError(f"{data.name}: a chunk runs past the end of the file")
    return QuantityIndex(
        dtype=dtype.str,
        chunks=chunks,
        filters=filters,
        fill_value=data.fillvalue,
        scale=scale,
        refs=refs,
    )


def _ray_angles(how, name: str, nrays: int) -> np.ndarray | None:
    if how is None or name not in how.attrs:
        return None
    values = np.asarray(how.attrs[name], dtype="float64")
    return values if values.shape == (nrays,) else None


def index_volume(raw: bytes) -> VolumeIndex:
    """Index an ODIM_H5 polar volume held in memory.

    Raises:
        VolumeError: The file is not a polar volume, or uses storage this module cannot
            reference (a filter other than deflate/shuffle, a chunk with a skipped filter).
        OSError: The bytes are not an HDF5 file.
    """
    import h5py

    with h5py.File(io.BytesIO(raw), "r") as h5:
        what, where = h5["what"].attrs, h5["where"].attrs
        if _text(what.get("object", b"")) not in ("PVOL", "SCAN"):
            raise VolumeError(f"object {_text(what.get('object', b''))!r} is not PVOL")
        names = sorted((k for k in h5 if re.fullmatch(r"dataset\d+", k)), key=lambda k: int(k[7:]))
        sweeps = []
        for name in names:
            group = h5[name]
            gwhere, gwhat = group["where"].attrs, group["what"].attrs
            nrays, nbins = int(gwhere["nrays"]), int(gwhere["nbins"])
            how = group.get("how")
            quantities = {}
            for data_name in sorted(k for k in group if re.fullmatch(r"data\d+", k)):
                attrs = group[data_name]["what"].attrs
                quantity = _text(attrs["quantity"])
                if quantity in quantities:
                    raise VolumeError(f"{name}: quantity {quantity} twice")
                data = group[data_name]["data"]
                if data.shape != (nrays, nbins):
                    raise VolumeError(f"{name}/{data_name}: shape {data.shape}")
                scale = tuple(float(attrs.get(f, np.nan)) for f in SCALE_FIELDS)
                quantities[quantity] = _quantity(data, scale, len(raw))
            sweeps.append(
                SweepIndex(
                    dataset=name,
                    elangle=float(gwhere["elangle"]),
                    rscale=float(gwhere["rscale"]),
                    rstart=float(gwhere.get("rstart", 0.0)),
                    nrays=nrays,
                    nbins=nbins,
                    a1gate=int(gwhere.get("a1gate", 0)),
                    start=_odim_seconds(gwhat["startdate"], gwhat["starttime"]),
                    end=_odim_seconds(gwhat["enddate"], gwhat["endtime"]),
                    startaz=_ray_angles(how, "startazA", nrays),
                    stopaz=_ray_angles(how, "stopazA", nrays),
                    quantities=quantities,
                    odim_version=_text(what.get("version", b"")),
                )
            )
        if not sweeps:
            raise VolumeError("no datasets")
        return VolumeIndex(
            version=_text(what.get("version", b"")),
            source=_text(what.get("source", b"")),
            lat=float(where["lat"]),
            lon=float(where["lon"]),
            height=float(where["height"]),
            sweeps=sweeps,
        )


@dataclass
class Indexed:
    """A listed volume and its index, or why it is not referenced."""

    row: Any
    index: VolumeIndex | None
    problem: str | None = None


class ReadError(RuntimeError):
    """A file could not be read whole (retries exhausted, or a short or changed object).

    Raised, never recorded: the batch commits nothing and a rerun reads the file again.
    """


def index_row(row, store, fetcher: Callable, index: Callable | None = None) -> Indexed:
    """Read and index one listed file with ``index(raw)`` (default :func:`index_volume`).

    A file that reads whole but does not index (not HDF5, an unsupported layout or filter)
    is the file's ``problem``, recorded in ``/volumes`` and ``/skipped``.

    Raises:
        ReadError: The read failed after its retries or returned other than the listed size.
    """
    try:
        raw = fetcher(row.key, store)
    except Exception as exc:
        raise ReadError(f"{row.key}: read failed: {type(exc).__name__}: {exc}"[:500]) from exc
    if len(raw) != int(row.size):
        raise ReadError(f"{row.key}: read {len(raw)} bytes, listing says {row.size}")
    try:
        return Indexed(row, (index or index_volume)(raw))
    except Exception as exc:  # noqa: BLE001 - recorded on the volume row
        return Indexed(row, None, f"index failed: {type(exc).__name__}: {exc}"[:500])


def _seconds(value) -> int:
    return int(pd.Timestamp(value).value // 10**9)


def start_text(start) -> str:
    """``start`` as the ``start`` root attribute writes it."""
    return pd.Timestamp(start).strftime("%Y-%m-%dT%H:%M:%SZ")


def refuse_start(root, start) -> str:
    """The text of ``start``; ValueError unless ``root`` records it or holds no volumes."""
    text = start_text(start)
    held = root.attrs.get("start")
    if held is None:
        volumes = root.get("volumes")
        if volumes is not None and "time" in volumes and volumes["time"].shape[0]:
            raise ValueError(f"the store holds volumes but records no start, not {text}")
    elif held != text:
        raise ValueError(f"the store starts at {held}, not {text}")
    return text


def _table(root, name: str, arrays: dict):
    if name in root:
        return root[name]
    group = root.create_group(name)
    for column, dtype in arrays.items():
        group.create_array(
            column,
            shape=(0,),
            chunks=(4096,),
            dtype=dtype,
            dimension_names=(name.rstrip("s") if name == "volumes" else name,),
            fill_value="" if dtype is str else 0,
        )
    return group


def _append(group, columns: dict) -> None:
    count = len(next(iter(columns.values())))
    if not count:
        return
    start = group["time"].shape[0]
    for column, values in columns.items():
        array = group[column]
        array.resize((start + count,))
        data = np.asarray(values)
        array[start:] = data if data.dtype.kind in "OTU" else data.astype(array.dtype)


def last_volume(repo) -> tuple[int, str] | None:
    """``(time, key)`` of the newest volume the store considered, or None."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")["volumes"]
    except (GroupNotFoundError, KeyError):
        return None
    count = group["time"].shape[0]
    if not count:
        return None
    return int(group["time"][count - 1]), str(group["key"][count - 1])


def require_series(repo) -> None:
    """Refuse a store whose ``/volumes`` holds rows but has no ``series`` column.

    Raises:
        ValueError: The store was written without scans, so a per-scan order check cannot
            be made on it.
    """
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")["volumes"]
    except (GroupNotFoundError, KeyError):
        return
    if group["time"].shape[0] and "series" not in group:
        raise ValueError(
            "the store's /volumes has no series column (written without scans); "
            "it cannot take partial volumes"
        )


def series_newest(repo) -> dict[str, int]:
    """Newest volume time per series (elevation set); ``""`` for stores without series."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")["volumes"]
    except (GroupNotFoundError, KeyError):
        return {}
    times = group["time"][:]
    if not len(times):
        return {}
    if "series" not in group:
        return {"": int(times.max())}
    out: dict[str, int] = {}
    for series in np.unique(group["series"][:]):
        out[str(series)] = int(times[group["series"][:] == series].max())
    return out


def _held_keys(repo) -> set[str]:
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return set()
    keys: set[str] = set()
    for name in ("volumes", "late"):
        if name in root and root[name]["key"].shape[0]:
            keys.update(part for k in root[name]["key"][:] for part in str(k).split(KEY_SEP))
    return keys


def late_volumes(repo) -> pd.DataFrame:
    """The ``/late`` table."""
    import zarr

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    if "late" not in root:
        return pd.DataFrame(columns=list(LATE_ARRAYS))
    return pd.DataFrame({c: root["late"][c][:] for c in LATE_ARRAYS})


def _compatible(layout: dict, wanted: dict) -> bool:
    """Whether a sweep of layout ``wanted`` can join a group of ``layout``.

    A group written before layouts carried ``odim_version`` matches any version; the
    first sweep appended to it stamps its version (:func:`_stamp_version`).
    """
    if any(layout[k] != wanted[k] for k in ("nrays", "nbins", "rscale", "rstart")):
        return False
    if "odim_version" in layout and layout["odim_version"] != wanted.get("odim_version"):
        return False
    if layout.get("exact_quantities", False) != wanted.get("exact_quantities", False):
        return False
    if layout.get("series", "") != wanted.get("series", ""):
        return False
    held = layout["quantities"]
    if wanted.get("exact_quantities") and set(held) != set(wanted["quantities"]):
        return False
    return all(held.get(q, spec) == spec for q, spec in wanted["quantities"].items())


def _codecs(spec: dict):
    from zarr.codecs import BytesCodec
    from zarr.codecs.numcodecs import Shuffle, Zlib

    itemsize = np.dtype(spec["dtype"]).itemsize
    endian = None if itemsize == 1 else ("big" if spec["dtype"][0] == ">" else "little")
    compressors = []
    for fid, values in spec["filters"]:
        if fid == SHUFFLE:
            compressors.append(Shuffle(elementsize=itemsize))
        else:
            compressors.append(Zlib(level=values[0] if values else 6))
    return BytesCodec(endian=endian), compressors


class _Pending:
    """The sweeps a batch appends to one group."""

    def __init__(self, layout: dict):
        self.layout = layout
        self.sweeps: list[tuple[SweepIndex, int, str, Any]] = []

    def newest(self, held: int) -> int:
        return max([held, *(s.start for s, *_ in self.sweeps)])


def _create_group(root, name: str, layout: dict):
    group = root.create_group(name)
    nrays, nbins = layout["nrays"], layout["nbins"]
    for array, dtype, dims, unit in (
        ("time", "int64", ("time",), "seconds since 1970-01-01"),
        ("end_time", "int64", ("time",), "seconds since 1970-01-01"),
        ("volume_time", "int64", ("time",), "seconds since 1970-01-01"),
        ("elangle", "float64", ("time",), "degrees"),
        ("a1gate", "int32", ("time",), "1"),
        ("startazA", "float64", ("time", "azimuth"), "degrees"),
        ("stopazA", "float64", ("time", "azimuth"), "degrees"),
    ):
        shape = (0,) if len(dims) == 1 else (0, nrays)
        chunks = (TIME_CHUNK,) if len(dims) == 1 else (TIME_CHUNK, nrays)
        fill = np.nan if dtype == "float64" else 0
        created = group.create_array(
            array, shape=shape, chunks=chunks, dtype=dtype, dimension_names=dims, fill_value=fill
        )
        created.attrs["units"] = unit
    azimuth = group.create_array(
        "azimuth", shape=(nrays,), dtype="float64", dimension_names=("azimuth",)
    )
    azimuth[:] = (np.arange(nrays) + 0.5) * 360.0 / nrays
    azimuth.attrs["units"] = "degrees"
    gates = group.create_array("range", shape=(nbins,), dtype="float64", dimension_names=("range",))
    gates[:] = layout["rstart"] * 1000.0 + (np.arange(nbins) + 0.5) * layout["rscale"]
    gates.attrs["units"] = "metres"
    group.attrs["layout"] = json.loads(json.dumps({**layout, "quantities": {}}))
    if layout.get("series"):
        group.attrs["elevations"] = [float(e) for e in layout["series"].split("_")]
    return group


def _add_quantity(group, quantity: str, spec: dict, count: int) -> None:
    layout = dict(group.attrs["layout"])
    nrays, nbins = layout["nrays"], layout["nbins"]
    if any(fid == ZIP_MEMBER for fid, _ in spec["filters"]):
        from planetary_datasets.providers.odim import rq0

        serializer, compressors = rq0.member_codec(group.basename, quantity, layout), []
    else:
        serializer, compressors = _codecs(spec)
    codes = group.create_array(
        quantity,
        shape=(count, nrays, nbins),
        chunks=(1, *spec["chunks"]),
        dtype=spec["dtype"],
        serializer=serializer,
        compressors=compressors,
        fill_value=_fill_value(spec["fill_value"]),
        dimension_names=("time", "azimuth", "range"),
    )
    codes.attrs["coordinates"] = "time azimuth range"
    scale = group.create_array(
        f"{quantity}_scale",
        shape=(count, len(SCALE_FIELDS)),
        chunks=(TIME_CHUNK, len(SCALE_FIELDS)),
        dtype="float64",
        fill_value=np.nan,
        dimension_names=("time", "scale"),
    )
    scale.attrs["fields"] = list(SCALE_FIELDS)
    layout["quantities"] = {**layout["quantities"], quantity: spec}
    group.attrs["layout"] = layout


def _place(root, sweep: SweepIndex, newest: dict, planned: dict):
    """The group name a sweep goes to, or ``(None, problem)``; plans a new group if needed."""
    wanted = sweep.layout
    limit = MAX_SERIES_VARIANTS if sweep.series else MAX_VARIANTS
    for n in range(1, limit + 1):
        name = sweep.base if n == 1 else f"{sweep.base}_v{n}"
        if name in planned:
            layout = planned[name].layout
        elif name in root:
            layout = dict(root[name].attrs["layout"])
        else:
            planned[name] = _Pending(wanted)
            return name, None
        if _compatible(layout, wanted):
            if name not in planned:
                planned[name] = _Pending(layout)
            held = newest.setdefault(name, _newest(root, name))
            if sweep.start <= planned[name].newest(held):
                return None, f"{sweep.dataset} ({name}) is not after the group's newest sweep"
            return name, None
    message = f"{sweep.dataset}: more than {limit} layouts of {sweep.base}"
    if sweep.series:
        raise VariantLimitError(message)
    return None, message


def _newest(root, name: str) -> int:
    if name not in root or not root[name]["time"].shape[0]:
        return -(2**62)
    return int(root[name]["time"][-1])


def write_batch(
    repo,
    batch: Sequence[Indexed],
    source: str,
    message: str,
    start=None,
    now=None,
    locate: Callable[[str], str] | None = None,
) -> dict:
    """Append one batch of indexed volumes, after the store's newest, in one commit.

    ``source`` is the URL prefix (``s3://bucket/``) the keys are relative to; it must be a
    virtual chunk container of the store. With ``start`` the store records it in its root
    attributes; a store with another start, or with volumes and no start, is refused.
    ``locate(key)`` gives the object of a composite key (for a source whose files are
    members of an archive); without it a key containing ``#`` is refused.

    Raises:
        ValueError: ``start`` does not match the store, a row is not after the newest, or a
            key holds ``#`` and there is no ``locate``.
        icechunk.ConflictError: Another writer committed first; nothing is written.
    """
    import icechunk
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    if start is not None:
        root.attrs["start"] = refuse_start(root, start)
    partial = bool(batch) and hasattr(batch[0].row, "series")
    if partial:
        require_series(repo)
    floors = series_newest(repo)
    held_files = _held_keys(repo) if partial else set()
    planned: dict[str, _Pending] = {}
    newest: dict[str, int] = {}
    arrays = {**VOLUME_ARRAYS, "series": str} if partial else VOLUME_ARRAYS
    rows: dict[str, list] = {c: [] for c in arrays}
    referenced = refs_total = 0
    kept = []
    for item in batch:
        files = set(item.row.key.split(KEY_SEP)) if partial else set()
        if files and files <= held_files:
            continue
        if files & held_files:
            raise ValueError(f"{item.row.key}: some of its files are already in the store")
        kept.append(item)
    batch = kept
    if not batch:
        return {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "groups": 0}
    for item in batch:
        row = item.row
        volume_time = _seconds(row.time)
        series = getattr(row, "series", "")
        if volume_time <= floors.get(series, -(2**62)):
            raise ValueError(f"{row.key} is not after the store's newest volume")
        floors[series] = volume_time
        if partial:
            rows["series"].append(series)
        problem, placed = item.problem, []
        if item.index is not None:
            trial = {k: _Pending(v.layout) for k, v in planned.items()}
            for k, v in planned.items():
                trial[k].sweeps = list(v.sweeps)
            for sweep in item.index.sweeps:
                name, problem = _place(root, sweep, newest, trial)
                if problem:
                    break
                entry = trial[name]
                specs = {**entry.layout["quantities"], **sweep.layout["quantities"]}
                entry.layout = {
                    "odim_version": sweep.odim_version,
                    **entry.layout,
                    "quantities": specs,
                }
                entry.sweeps.append((sweep, volume_time, row.key, row.last_modified))
                placed.append(name)
            if problem:
                placed = []
            else:
                planned = trial
                referenced += 1
            if not root.attrs.get("lat"):
                root.attrs.update(
                    {
                        "lat": item.index.lat,
                        "lon": item.index.lon,
                        "height": item.index.height,
                        "odim_source": item.index.source,
                    }
                )
        rows["time"].append(volume_time)
        rows["key"].append(row.key)
        rows["size"].append(int(row.size))
        rows["last_modified"].append(_seconds(row.last_modified))
        rows["sweeps"].append(len(placed))
        rows["problem"].append(problem or "")
        rows["odim_version"].append(item.index.version if item.index else "")
    for name, entry in planned.items():
        if not entry.sweeps:
            continue
        group = root[name] if name in root else _create_group(root, name, entry.layout)
        _stamp_version(group, entry.layout)
        refs_total += _append_sweeps(icechunk, session, group, name, entry, source, locate)
    _append(_table(root, "volumes", arrays), rows)
    _log_skipped(root, rows, now)
    session.commit(message)
    return {
        "volumes": len(batch),
        "referenced": referenced,
        "sweeps": sum(rows["sweeps"]),
        "refs": refs_total,
        "groups": sum(1 for e in planned.values() if e.sweeps),
    }


def _stamp_version(group, layout: dict) -> None:
    """Record the ODIM version in a group layout written before layouts carried it."""
    held = dict(group.attrs["layout"])
    if "odim_version" not in held and "odim_version" in layout:
        group.attrs["layout"] = {"odim_version": layout["odim_version"], **held}


def _location(key: str, locate: Callable[[str], str] | None) -> str:
    """The object a key's chunks are in: the key itself, or ``locate(key)`` for composite keys.

    Raises:
        ValueError: The key holds ``#`` and the source gave no ``locate`` for it.
    """
    if locate is not None:
        return locate(key)
    if "#" in key:
        raise ValueError(f"{key}: a key with '#' needs the source's locate function")
    return key


def _append_sweeps(
    icechunk, session, group, name: str, entry: _Pending, source: str, locate=None
) -> int:
    count = group["time"].shape[0]
    added = len(entry.sweeps)
    sweeps = [s for s, *_ in entry.sweeps]
    columns = {
        "time": [s.start for s in sweeps],
        "end_time": [s.end for s in sweeps],
        "volume_time": [vt for _, vt, _, _ in entry.sweeps],
        "elangle": [s.elangle for s in sweeps],
        "a1gate": [s.a1gate for s in sweeps],
    }
    for column, values in columns.items():
        group[column].resize((count + added,))
        group[column][count:] = np.asarray(values, dtype=group[column].dtype)
    nrays = group.attrs["layout"]["nrays"]
    for column, attr in (("startazA", "startaz"), ("stopazA", "stopaz")):
        values = np.full((added, nrays), np.nan)
        for i, s in enumerate(sweeps):
            if getattr(s, attr) is not None:
                values[i] = getattr(s, attr)
        group[column].resize((count + added, nrays))
        group[column][count:] = values
    quantities = sorted({q for s in sweeps for q in s.quantities})
    for quantity in quantities:
        if quantity not in group:
            spec = next(s.quantities[quantity].spec for s in sweeps if quantity in s.quantities)
            _add_quantity(group, quantity, spec, count)
    total = 0
    for quantity in [q for q in group.attrs["layout"]["quantities"]]:
        codes, scale = group[quantity], group[f"{quantity}_scale"]
        codes.resize((count + added, *codes.shape[1:]))
        scale.resize((count + added, len(SCALE_FIELDS)))
        scales = np.full((added, len(SCALE_FIELDS)), np.nan)
        specs = []
        for i, (sweep, _, key, modified) in enumerate(entry.sweeps):
            held = sweep.quantities.get(quantity)
            if held is None:
                continue
            scales[i] = held.scale
            checksum = pd.Timestamp(held.modified or modified).tz_localize(
                "UTC"
            ).to_pydatetime() + dt.timedelta(seconds=1)
            specs.extend(
                icechunk.VirtualChunkSpec(
                    index=[count + i, row, col],
                    location=f"{source}{_location(held.key or key, locate)}",
                    offset=offset,
                    length=length,
                    last_updated_at_checksum=checksum,
                )
                for row, col, offset, length in held.refs
            )
        scale[count:] = scales
        if specs:
            failed = session.store.set_virtual_refs(
                f"{name}/{quantity}", specs, validate_containers=True
            )
            if failed:
                raise RuntimeError(f"{name}/{quantity}: {source} is not a container of the store")
        total += len(specs)
    return total


def _now_seconds(now=None) -> int:
    now = now or dt.datetime.now(dt.timezone.utc)
    return int(now.timestamp())


def _log_skipped(root, rows: dict, now=None, kind: str = "problem") -> None:
    """Append the rows of a ``/volumes`` batch that carry a problem to ``/skipped``."""
    picked = [i for i, problem in enumerate(rows["problem"]) if problem]
    if not picked:
        return
    _append(
        _table(root, "skipped", SKIPPED_ARRAYS),
        {
            "time": [rows["time"][i] for i in picked],
            "key": [rows["key"][i] for i in picked],
            "kind": [kind] * len(picked),
            "reason": [rows["problem"][i] for i in picked],
            "seen": [_now_seconds(now)] * len(picked),
        },
    )


def skipped(repo) -> pd.DataFrame:
    """The skip ledger: every key left out, why, and when it was seen."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return pd.DataFrame(columns=list(SKIPPED_ARRAYS))
    if "skipped" not in root:
        return pd.DataFrame(columns=list(SKIPPED_ARRAYS))
    return pd.DataFrame({c: root["skipped"][c][:] for c in SKIPPED_ARRAYS})


def skip_counts(repo) -> dict[str, int]:
    """How many distinct keys the skip ledger holds, by kind."""
    table = skipped(repo)
    return {str(k): int(n) for k, n in table.groupby("kind")["key"].nunique().items()}


def _record_before_start(repo, rows: pd.DataFrame, start, now=None) -> int:
    """Log the keys before ``start`` the skip ledger does not hold yet, in one commit."""
    import zarr

    if not len(rows):
        return 0
    held = set(skipped(repo)["key"])
    new = rows[~rows["key"].isin(held)]
    if not len(new):
        return 0
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    _append(
        _table(root, "skipped", SKIPPED_ARRAYS),
        {
            "time": [_seconds(t) for t in new["time"]],
            "key": list(new["key"]),
            "kind": ["before_start"] * len(new),
            "reason": [f"before the store's start {start_text(start)}"] * len(new),
            "seen": [_now_seconds(now)] * len(new),
        },
    )
    session.commit(f"{len(new)} volumes before the start")
    return len(new)


def _late_keys(repo) -> set[str]:
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return set()
    if "late" not in root or not root["late"]["key"].shape[0]:
        return set()
    return {str(k) for k in root["late"]["key"][:]}


def _problem_keys(repo) -> set[str]:
    """Keys recorded with a problem that no retry has resolved (none in ``/late``)."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return set()
    if "volumes" not in root or not root["volumes"]["key"].shape[0]:
        return set()
    keys, problems = root["volumes"]["key"][:], root["volumes"]["problem"][:]
    table = skipped(repo)
    resolved = set(table[table["kind"] == "retried"]["key"]) | _late_keys(repo)
    return {str(k) for k, p in zip(keys, problems, strict=True) if p} - resolved


def retry_problem_rows(
    repo,
    rows: pd.DataFrame,
    store,
    fetcher: Callable,
    indexer=None,
    now=None,
    problems: bool = True,
    read_failed: bool = False,
    exclude: set | frozenset = frozenset(),
):
    """Read the listed volumes recorded with an unresolved problem again, in one commit.

    ``problems`` retries volumes recorded with a problem, ``read_failed`` the ones skipped
    after :data:`READ_TRIES` failed reads (:func:`record_read_failures`), so a key capped by
    transient errors is recovered rather than lost. A read that fails again is a still
    failing retry, not an error. Keys in ``exclude`` are left for the caller (files newer
    than the time axis, which :func:`ingest_rows` puts on the axis).

    A volume that now indexes cannot join the time axis behind newer volumes: it is written
    to ``/late`` (unless held there already) and logged once in ``/skipped`` as
    ``retried``, which resolves it, so later runs skip it. One that still fails stays a
    problem and gets a ``retry_failed`` row only if that key has not failed for the same
    reason before. Rerunning changes nothing new.

    Returns:
        ``{"retried", "still_failing", "now_index"}``.
    """
    import zarr

    keys = (_problem_keys(repo) if problems else set()) | (
        _open_read_failed_keys(repo) if read_failed else set()
    )
    keys -= set(exclude)
    again = rows[rows["key"].isin(keys)]
    if not len(again):
        return {"retried": 0, "still_failing": 0, "now_index": 0}
    results = []
    for row in again.itertuples(index=False):
        result = _attempt(indexer, row, store, fetcher)
        if isinstance(result, ReadError):
            result = Indexed(row=row, index=None, problem=str(result)[:500])
        results.append(result)
    failing = [r for r in results if r.problem]
    late_held = _late_keys(repo)
    fixed = [r for r in results if not r.problem and r.row.key not in late_held]
    table = skipped(repo)
    logged = set(
        zip(
            table[table["kind"] == "retry_failed"]["key"],
            table[table["kind"] == "retry_failed"]["reason"],
            strict=True,
        )
    )
    new_failing = [r for r in failing if (r.row.key, r.problem) not in logged]
    if not fixed and not new_failing:
        return {"retried": len(results), "still_failing": len(failing), "now_index": 0}
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    seen = _now_seconds(now)
    logged_rows = [
        (r, "retried", "indexes on retry; behind the time axis, recorded in /late") for r in fixed
    ]
    logged_rows += [(r, "retry_failed", r.problem) for r in new_failing]
    _append(
        _table(root, "skipped", SKIPPED_ARRAYS),
        {
            "time": [_seconds(r.row.time) for r, _, _ in logged_rows],
            "key": [r.row.key for r, _, _ in logged_rows],
            "kind": [kind for _, kind, _ in logged_rows],
            "reason": [reason for _, _, reason in logged_rows],
            "seen": [seen] * len(logged_rows),
        },
    )
    if fixed:
        _append(
            _table(root, "late", LATE_ARRAYS),
            {
                "time": [_seconds(r.row.time) for r in fixed],
                "key": [r.row.key for r in fixed],
                "size": [int(r.row.size) for r in fixed],
                "last_modified": [_seconds(r.row.last_modified) for r in fixed],
                "reason": ["indexes on retry after a recorded problem"] * len(fixed),
                "arrival": [seen] * len(fixed),
            },
        )
    session.commit(f"retried {len(results)} problem volumes")
    return {"retried": len(results), "still_failing": len(failing), "now_index": len(fixed)}


def split_late(
    repo, rows: pd.DataFrame, by_time: bool = False
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Rows after the store's newest volume, and the late ones it does not hold yet.

    A row is after the newest volume by ``(time, key)``, or with ``by_time`` (partial
    volumes, whose files share a time) by time alone within the row's ``series``: a file
    at or before the newest volume of its series is late.
    """
    last = last_volume(repo)
    if last is None or not len(rows):
        return rows, rows.iloc[:0]
    seconds = np.array([_seconds(t) for t in rows["time"]], dtype="int64")
    floors = series_newest(repo)
    series = rows["series"] if "series" in rows else [""] * len(rows)
    newer = np.array(
        [
            int(t) > floors.get(str(sr), -(2**62)) if by_time else (int(t), k) > last
            for t, k, sr in zip(seconds, rows["key"], series, strict=True)
        ],
        dtype=bool,
    )
    behind = rows[~newer]
    held = _held_keys(repo)
    return rows[newer], behind[~behind["key"].isin(held)]


def record_late(
    repo,
    late: pd.DataFrame,
    now=None,
    reason: str = "arrived after the newer volume was indexed",
) -> int:
    """Append late rows to ``/late`` in one commit; the number written."""
    import zarr

    if not len(late):
        return 0
    now = now or dt.datetime.now(dt.timezone.utc)
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    late = late.sort_values(["time", "key"])
    _append(
        _table(root, "late", LATE_ARRAYS),
        {
            "time": [_seconds(t) for t in late["time"]],
            "key": list(late["key"]),
            "size": [int(s) for s in late["size"]],
            "last_modified": [_seconds(t) for t in late["last_modified"]],
            "reason": [reason] * len(late),
            "arrival": [_seconds(now.astimezone(dt.timezone.utc).replace(tzinfo=None))] * len(late),
        },
    )
    session.commit(f"{len(late)} late volumes")
    return len(late)


#: Runs in which a key may fail to read whole before it is skipped as ``read_failed``.
READ_TRIES = 5


def _read_failed_keys(repo) -> set[str]:
    table = skipped(repo)
    return set(table[table["kind"] == "read_failed"]["key"])


def _open_read_failed_keys(repo) -> set[str]:
    """Keys skipped as ``read_failed`` that no retry has resolved (none in ``/late``)."""
    table = skipped(repo)
    resolved = set(table[table["kind"] == "retried"]["key"]) | _late_keys(repo)
    return _read_failed_keys(repo) - resolved


def record_read_failures(repo, errors: list, read_tries: int = READ_TRIES, now=None) -> set:
    """Log one failed read of each key in ``errors``, and skip keys out of tries.

    Each run in which a key fails to read whole adds a ``read_try`` row to ``/skipped``.
    The run that brings a key to ``read_tries`` also adds ``read_failed``; later runs leave
    the key out, so a permanently short object does not hold back the days after it.

    Returns:
        The keys that reached ``read_tries`` in this call.
    """
    import zarr

    table = skipped(repo)
    tries = table[table["kind"] == "read_try"].groupby("key").size().to_dict()
    columns: dict[str, list] = {c: [] for c in SKIPPED_ARRAYS}
    capped = set()
    for row, exc in errors:
        entries = [("read_try", str(exc)[:500])]
        if tries.get(row.key, 0) + 1 >= read_tries:
            capped.add(row.key)
            entries.append(("read_failed", f"{read_tries} runs failed to read it whole"))
        for kind, reason in entries:
            columns["time"].append(_seconds(row.time))
            columns["key"].append(row.key)
            columns["kind"].append(kind)
            columns["reason"].append(reason)
            columns["seen"].append(_now_seconds(now))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    _append(_table(root, "skipped", SKIPPED_ARRAYS), columns)
    session.commit(f"{len(errors)} failed reads, {len(capped)} skipped")
    for key in capped:
        logger.warning(f"{key}: skipped after {read_tries} failed reads")
    return capped


def ingest_rows(
    rows: pd.DataFrame,
    repo,
    source: str,
    store,
    fetcher: Callable,
    start=None,
    batch_volumes: int | None = 288,
    workers: int = 4,
    now=None,
    indexer: Callable | None = None,
    writer: Callable | None = None,
    retry_problems: bool = False,
    read_tries: int = READ_TRIES,
    retry_read_failed: bool = False,
    grouper: Callable | None = None,
) -> dict:
    """Index and reference listed volumes after the store's newest, one commit per batch.

    With ``grouper(rows) -> volumes`` the rows are files and a volume can be several of
    them (:func:`group_partial_rows`): one row per volume with its files in ``files`` and
    its scan in ``series``. Files at or before the newest volume of their series are late,
    whatever their key.

    ``indexer(row, store, fetcher)`` and ``writer(repo, batch, source, message, start=)``
    default to :func:`index_row` and :func:`write_batch`; other ODIM objects pass theirs.
    With ``retry_problems`` the listed volumes recorded with a problem are read again
    (:func:`retry_problem_rows`); without it they stay skipped. ``retry_read_failed`` does
    the same for listed volumes skipped as ``read_failed``. Every skip is in ``/skipped``.

    ``rows`` has ``key``, ``time`` (naive UTC), ``size`` and ``last_modified``. Rows before
    ``start`` are left out (``before_start``), rows behind the newest go to ``/late``. A
    batch is ``batch_volumes`` volumes, or with ``batch_volumes=None`` one UTC day of
    volumes, so each commit adds a day to the manifests instead of rewriting them.

    A file that cannot be read whole stops its batch, which commits nothing; after
    ``read_tries`` such runs the file is skipped as ``read_failed``
    (:func:`record_read_failures`) and its batch goes ahead without it.

    Raises:
        ValueError: ``start`` does not match the store.
        ReadError: A file could not be read whole and has tries left; its batch commits
            nothing.
        icechunk.ConflictError: A commit lost a race; a rerun picks up after the newest.
    """
    from concurrent.futures import ThreadPoolExecutor

    import zarr
    from zarr.errors import GroupNotFoundError

    totals = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "late": 0}
    totals["read_failed"] = 0
    before = 0
    if start is not None:
        try:
            refuse_start(zarr.open_group(repo.readonly_session("main").store, mode="r"), start)
        except GroupNotFoundError:
            pass
        first = pd.Timestamp(start)
        first = first.tz_convert("UTC").tz_localize(None) if first.tz is not None else first
        keep = rows["time"] >= first
        before = int((~keep).sum())
        _record_before_start(repo, rows[~keep], start, now=now)
        rows = rows[keep]
    rows = rows.sort_values(["time", "key"]).reset_index(drop=True)
    if grouper is not None:
        require_series(repo)
    volumes = grouper(rows) if grouper is not None else rows
    fresh = _newer_read_failed(repo, volumes) if retry_read_failed else set()
    if retry_problems or retry_read_failed:
        totals["retry"] = retry_problem_rows(
            repo,
            volumes,
            store,
            fetcher,
            indexer,
            now=now,
            problems=retry_problems,
            read_failed=retry_read_failed,
            exclude=fresh,
        )
    if grouper is not None:
        rows = grouper(rows)
        rows, late = split_late(repo, rows, by_time=True)
        late = _explode_files(late)
        late = late[~late["key"].isin(_held_keys(repo))]
        totals["late"] = record_late(repo, late, now=now)
        skip = _read_failed_keys(repo) - fresh
        rows = rows[~rows["key"].isin(skip)].reset_index(drop=True)
    else:
        skip = _read_failed_keys(repo) - fresh
        rows = rows[~rows["key"].isin(skip)].reset_index(drop=True)
        rows, late = split_late(repo, rows)
        totals["late"] = record_late(repo, late, now=now)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        if batch_volumes is None:
            days = rows["time"].dt.floor("D")
            batches = [rows[days == day] for day in days.unique()]
        else:
            batches = [rows.iloc[i : i + batch_volumes] for i in range(0, len(rows), batch_volumes)]
        for batch in batches:
            chunk = list(batch.itertuples(index=False))
            indexed = list(pool.map(lambda r: _attempt(indexer, r, store, fetcher), chunk))
            errors = [(r, e) for r, e in zip(chunk, indexed) if isinstance(e, ReadError)]
            if errors:
                capped = record_read_failures(repo, errors, read_tries, now=now)
                for row, exc in errors:
                    if row.key not in capped:
                        raise exc
                totals["read_failed"] += len(capped)
                chunk = [r for r, i in zip(chunk, indexed) if not isinstance(i, ReadError)]
                indexed = [i for i in indexed if not isinstance(i, ReadError)]
                if not chunk:
                    continue
            message = f"{len(chunk)} volumes {chunk[0].time}..{chunk[-1].time}"
            out = (writer or write_batch)(repo, indexed, source, message, start=start)
            for key in ("volumes", "referenced", "sweeps", "refs"):
                totals[key] += out[key]
            totals["late"] += out.get("late", 0)
            _resolve_read_failed(repo, [r for r in chunk if r.key in fresh], now=now)
            logger.info(f"{chunk[-1].time}: {out}")
    totals["before_start"] = before
    return totals


def _newer_read_failed(repo, rows: pd.DataFrame) -> set[str]:
    """Listed ``read_failed`` keys newer than the newest volume (of their series, if any)."""
    keys = _open_read_failed_keys(repo)
    last = last_volume(repo)
    floors = series_newest(repo)
    series = rows["series"] if "series" in rows else [None] * len(rows)
    return {
        key
        for key, time, sr in zip(rows["key"], rows["time"], series, strict=True)
        if key in keys
        and (
            last is None
            or (
                _seconds(time) > floors.get(str(sr), -(2**62))
                if sr is not None
                else (_seconds(time), key) > last
            )
        )
    }


def _resolve_read_failed(repo, rows: list, now=None) -> None:
    """Log ``read_failed`` keys a retry put on the time axis as ``retried``."""
    import zarr

    if not rows:
        return
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    _append(
        _table(root, "skipped", SKIPPED_ARRAYS),
        {
            "time": [_seconds(r.time) for r in rows],
            "key": [r.key for r in rows],
            "kind": ["retried"] * len(rows),
            "reason": ["read on retry; on the time axis"] * len(rows),
            "seen": [_now_seconds(now)] * len(rows),
        },
    )
    session.commit(f"{len(rows)} read_failed volumes read on retry")


PARTIAL_COLUMNS = ["key", "time", "size", "last_modified", "files", "series"]


def group_partial_rows(rows: pd.DataFrame, elevations: Callable[[str], str]) -> pd.DataFrame:
    """Group listed files into partial volumes by nominal time and elevation set.

    A radar can publish one volume as several files (one per group of quantities), all with
    the volume's nominal time and elevation set (``elevations(key)``, text). Files of one
    time and elevation set are one volume; its ``/volumes`` key is their keys joined by
    :data:`KEY_SEP`, ``files`` holds ``(key, size, last_modified)`` of each and ``series``
    is the elevation set. Scans of different elevation sets at one time (a reflectivity
    and a Doppler scan) are separate volumes, each with its own time axis.

    Returns:
        One row per volume: ``key``, ``time``, ``size`` summed, ``last_modified`` newest,
        ``files``, ``series``.
    """
    volumes = []
    if len(rows):
        rows = rows.assign(_set=[elevations(k) for k in rows["key"]])
        for (time, series), part in rows.groupby(["time", "_set"], sort=True):
            part = part.sort_values("key")
            volumes.append(
                {
                    "key": KEY_SEP.join(part["key"]),
                    "time": time,
                    "size": int(part["size"].sum()),
                    "last_modified": part["last_modified"].max(),
                    "files": [
                        (k, int(n), m)
                        for k, n, m in zip(
                            part["key"], part["size"], part["last_modified"], strict=True
                        )
                    ],
                    "series": series,
                }
            )
    return pd.DataFrame(
        {
            "key": pd.Series([v["key"] for v in volumes], dtype=object),
            "time": pd.Series([v["time"] for v in volumes], dtype="datetime64[ns]"),
            "size": pd.Series([v["size"] for v in volumes], dtype="int64"),
            "last_modified": pd.Series(
                [v["last_modified"] for v in volumes], dtype="datetime64[ns]"
            ),
            "files": pd.Series([v["files"] for v in volumes], dtype=object),
            "series": pd.Series([v["series"] for v in volumes], dtype=object),
        }
    )


def merge_volumes(
    parts: Sequence[tuple[str, Any, VolumeIndex]], series: str = "", tolerance: float | None = None
) -> VolumeIndex:
    """Merge the indexes of the files of one partial volume into one volume.

    Sweeps of different files that agree on elevation, range grid, ray count and times are
    one sweep, which then holds the quantities of every file (each quantity keeps its own
    file in ``key`` and ``modified``). The merged sweeps take only sweeps with this exact
    quantity set (``exact_quantities``): volumes with another set start a ``_vN`` group.

    Args:
        parts: ``(key, last_modified, index)`` per file.
        series: The volume's elevation set; its sweeps go only to groups of that set, named
            by the set's nominal elevation nearest to each sweep's measured one.
        tolerance: With ``series``, the farthest a sweep's elevation may be from its
            nominal one, in degrees; None requires an exact match.

    Raises:
        VolumeError: The files disagree on the radar, or hold one quantity of a sweep twice.
    """
    first = parts[0][2]
    merged: dict[tuple, SweepIndex] = {}
    for key, modified, index in parts:
        if (index.lat, index.lon, index.height) != (first.lat, first.lon, first.height):
            raise VolumeError(f"{key}: another radar position than {parts[0][0]}")
        nominals = [nominal_elevation(series, s.elangle) if series else None for s in index.sweeps]
        levels = [round(s.elangle, 4) if n is None else n for s, n in zip(index.sweeps, nominals)]
        counts = occurrence_numbers(index.sweeps, levels, 4)
        for sweep, nominal, level, nth in zip(index.sweeps, nominals, levels, counts):
            if nominal is not None:
                allowed = 1e-9 if tolerance is None else tolerance
                if abs(nominal - sweep.elangle) > allowed:
                    raise VolumeError(
                        f"{key} {sweep.dataset}: elevation {sweep.elangle} is not within "
                        f"{allowed} degrees of the scan's {nominal}"
                    )
            sig = (
                level,
                nth,
                sweep.rscale,
                sweep.rstart,
                sweep.nrays,
                sweep.nbins,
                sweep.start,
                sweep.end,
                sweep.a1gate,
                sweep.odim_version,
            )
            for quantity in sweep.quantities.values():
                quantity.key, quantity.modified = key, modified
            if sig not in merged:
                merged[sig] = SweepIndex(
                    **{**sweep.__dict__, "quantities": dict(sweep.quantities), "nominal": nominal}
                )
                continue
            held = merged[sig]
            twice = sorted(set(held.quantities) & set(sweep.quantities))
            if twice:
                raise VolumeError(f"{key}: {twice} already in another file at {sweep.dataset}")
            held.quantities.update(sweep.quantities)
    sweeps = sorted(merged.values(), key=lambda s: (s.start, s.elangle))
    for sweep in sweeps:
        sweep.exact_quantities = True
        sweep.series = series
    return VolumeIndex(first.version, first.source, first.lat, first.lon, first.height, sweeps)


def index_partial(row, store, fetcher: Callable, tolerance: float | None = None) -> Indexed:
    """Read and index every file of a partial volume row, merged (:func:`merge_volumes`).

    A file that does not index, or files that do not merge, are the volume's ``problem``.

    Raises:
        ReadError: A file could not be read whole.
    """
    from types import SimpleNamespace

    parts = []
    for key, size, modified in row.files:
        got = index_row(
            SimpleNamespace(key=key, size=size, last_modified=modified, time=row.time),
            store,
            fetcher,
        )
        if got.problem:
            return Indexed(row, None, f"{key}: {got.problem}"[:500])
        parts.append((key, modified, got.index))
    try:
        return Indexed(row, merge_volumes(parts, getattr(row, "series", ""), tolerance))
    except VolumeError as exc:
        return Indexed(row, None, f"merge failed: {exc}"[:500])


def _explode_files(volumes: pd.DataFrame) -> pd.DataFrame:
    """One row per file of the ``files`` of volume rows."""
    rows = [
        {"key": k, "time": v.time, "size": n, "last_modified": m}
        for v in volumes.itertuples(index=False)
        for k, n, m in v.files
    ]
    return pd.DataFrame(rows, columns=["key", "time", "size", "last_modified"])


class WriterError(RuntimeError):
    """Another writer holds the store."""


def unique_writer(label: str) -> str:
    """A writer name no other process shares: ``label@host:pid:token``.

    A second live process with the same label gets its own name, so :func:`claim_writer`
    refuses it while the first holds the store. A holder that died keeps its claim until
    :func:`release_writer` is given its exact name (checked dead by the caller).
    """
    import os
    import socket
    import uuid

    return f"{label}@{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


def claim_writer(repo, name: str) -> None:
    """Record ``name`` as the store's one writer (root attribute ``writer``).

    Raises:
        WriterError: Another writer's name is recorded; release it first.
        icechunk.ConflictError: Another writer claimed it at the same time.
    """
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    held = root.attrs.get("writer")
    if held and held != name:
        raise WriterError(f"the store's writer is {held!r}, not {name!r}")
    if held != name:
        root.attrs["writer"] = name
        session.commit(f"writer {name}")


def release_writer(repo, name: str) -> None:
    """Clear the store's writer if it is ``name``."""
    import zarr
    from zarr.errors import GroupNotFoundError

    session = repo.writable_session("main")
    try:
        root = zarr.open_group(session.store, mode="r+")
    except GroupNotFoundError:
        return
    if root.attrs.get("writer") == name:
        root.attrs["writer"] = ""
        session.commit(f"writer {name} released")


@contextlib.contextmanager
def writer_claim(repo, name: str):
    """Hold the store's writer claim as ``name`` for the block, then release it.

    A failure to release is logged and never hides an exception from the block.
    """
    claim_writer(repo, name)
    try:
        yield
    except BaseException:
        try:
            release_writer(repo, name)
        except Exception as exc:  # noqa: BLE001 - the block's exception is the one to raise
            logger.error(f"releasing writer {name}: {type(exc).__name__}: {exc}")
        raise
    release_writer(repo, name)


def _attempt(indexer, row, store, fetcher):
    try:
        return (indexer or index_row)(row, store, fetcher)
    except ReadError as exc:
        return exc


def physical(group, quantity: str, index: int) -> np.ndarray:
    """Sweep ``index`` of a quantity as float64 physical values.

    Codes equal to ``nodata`` or ``undetect`` and times without the quantity read as NaN.
    """
    gain, offset, nodata, undetect = group[f"{quantity}_scale"][index]
    if np.isnan(gain):
        return np.full(group[quantity].shape[1:], np.nan)
    codes = np.asarray(group[quantity][index])
    values = codes.astype("float64") * gain + offset
    values[(codes == nodata) | (codes == undetect)] = np.nan
    return values


def readback(
    repo,
    rows: pd.DataFrame,
    store,
    fetcher: Callable,
    per_volume: int | None = None,
    number_sweeps: bool = False,
    by_shape: bool = False,
) -> dict:
    """Compare the store's codes and scales of ``rows`` with h5py reads of the source files.

    Rows from :func:`group_partial_rows` are read file by file (their ``files``).
    ``per_volume`` limits the check to that many evenly spaced quantity-sweeps of each
    file (all of them by default), for stores where every read costs a whole volume.
    ``number_sweeps`` numbers repeated elevations as :func:`number_occurrences` does;
    ``by_shape`` names the groups as :func:`name_by_shape` does.

    Returns:
        ``{"volumes", "quantities", "mismatches": [...]}``.
    """
    import zarr

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    keys = list(root["volumes"]["key"][:])
    groups = [name for name in root.group_keys() if name.startswith("sweep_")]
    times = {name: list(root[name]["time"][:]) for name in groups}
    vtimes = {name: list(root[name]["volume_time"][:]) for name in groups}
    scans = {name: root[name].attrs["layout"].get("series", "") for name in groups}
    mismatches: list[str] = []
    checked = 0
    for row in rows.itertuples(index=False):
        if row.key not in keys:
            mismatches.append(f"{row.key}: not in /volumes")
            continue
        files = [f[0] for f in row.files] if hasattr(row, "files") else [row.key]
        for file_key in files:
            checked += _readback_file(
                (root, times, vtimes, scans),
                mismatches,
                file_key,
                (_seconds(row.time), getattr(row, "series", "")),
                store,
                fetcher,
                (per_volume, number_sweeps, by_shape),
            )
    return {"volumes": len(rows), "quantities": checked, "mismatches": mismatches}


def _readback_file(held, mismatches, key, volume, store, fetcher, options) -> int:
    import h5py

    root, times, vtimes, scans = held
    volume_time, series = volume

    per_volume, number_sweeps, by_shape = options
    checked = 0
    raw = fetcher(key, store)
    index = index_volume(raw)
    if series:
        for sweep in index.sweeps:
            sweep.nominal = nominal_elevation(series, sweep.elangle)
    if number_sweeps:
        number_occurrences(index.sweeps)
    if by_shape:
        name_by_shape(index.sweeps)
    wanted = [(s.dataset, q) for s in index.sweeps for q in s.quantities]
    if per_volume is not None and len(wanted) > per_volume:
        wanted = [wanted[int(i * len(wanted) / per_volume)] for i in range(per_volume)]
    with h5py.File(io.BytesIO(raw), "r") as h5:
        for sweep in index.sweeps:
            found = [
                (name, i)
                for name, values in times.items()
                if name.split("_v")[0] == sweep.base and scans[name] == series
                for i, t in enumerate(values)
                if t == sweep.start and vtimes[name][i] == volume_time
            ]
            if len(found) != 1:
                mismatches.append(f"{key} {sweep.dataset}: {len(found)} store sweeps")
                continue
            name, i = found[0]
            group = root[name]
            for quantity, held in sweep.quantities.items():
                if (sweep.dataset, quantity) not in wanted:
                    continue
                data_name = next(
                    k
                    for k in h5[sweep.dataset]
                    if k.startswith("data")
                    and _text(h5[sweep.dataset][k]["what"].attrs["quantity"]) == quantity
                )
                expected = h5[sweep.dataset][data_name]["data"][:]
                got = group[quantity][i]
                checked += 1
                if got.dtype != expected.dtype or not np.array_equal(got, expected):
                    mismatches.append(f"{key} {sweep.dataset} {quantity}: codes differ")
                scale = group[f"{quantity}_scale"][i]
                if not np.array_equal(scale, np.asarray(held.scale), equal_nan=True):
                    mismatches.append(f"{key} {sweep.dataset} {quantity}: scale differs")
    return checked
