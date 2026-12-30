r"""Virtual Icechunk stores of the OPERA single-radar data in EUMETSAT's monthly archive.

Nothing is copied. Every chunk is a byte-range reference to a chunk of an ODIM HDF5 file in
the permanent monthly buckets (never the rolling ``openradar-24h`` cache)::

    https://s3.r1.cloud.eumetsat.int/openradar-archive-YYYYMM/
        YYYY/MM/DD/<CC>/<radar>/{SCAN,PVOL}/<radar>@YYYYMMDDTHHMM@<elevations>@<quantities>.h5

``SCAN`` files hold one sweep, ``PVOL`` files a volume of sweeps; ``<elevations>`` lists the
file's sweeps in order (``0.5_1.5_2.5``) and ``<quantities>`` its moments (``DBZH_TH_VRADH``).
Unlike the composites, these HDF5 files are readable anonymously. The archive holds them for
2021, 2024-01 to 2024-06, 2025-01 to 2025-05 and from 2026-01 (about 149 radars in 21
countries, 330,000 files and 80 GB a day at the end of 2026); 2022 and 2023 hold composites
only. Files under ``Unknown/`` are skipped.

Stores. One per country, ``bkr/precipradar/opera_radar/<cc>.icechunk``, so countries can be
written by separate lanes and no commit has to touch every radar.

Groups. One per radar and sweep, ``/<radar>/<sweep>``, ``<sweep>`` being the elevation as the
file name spells it (``0.5``, ``-0.2``, ``90.0``). A sweep's geometry (rays, bins, range
gate size and start) and each moment's storage (dtype, HDF5 chunking, filters) are its group's
*signature*. A sweep that arrives with another signature (a radar's scan strategy changed)
goes to a sibling generation, ``/<radar>/<sweep>~2``, ``~3``...; readers concatenate the
generations of a sweep along ``time``. A moment the group has not seen yet is added to it,
its earlier rows reading as nodata.

Each group holds, along ``time`` (the file name's stamp, the nominal time of the volume or
scan; files of one stamp, e.g. the separate DBZH, TH and VRADH files of a German scan, are
one row):

* one array per moment, ``(time, azimuth, range)``, in the file's own integer (or float)
  encoding; chunks are the files' HDF5 chunks (usually a whole sweep);
* ``meta`` ``(time, field)`` float64, the row's per-file metadata, the ``fields`` attribute
  naming its columns: ``start_time``, ``end_time`` (epoch seconds), ``elangle`` (the measured
  elevation), ``a1gate`` (the ray scanned first), ``lat``, ``lon``, ``height``, and for each
  moment ``<Q>:gain``, ``<Q>:offset``, ``<Q>:nodata``, ``<Q>:undetect``. Gains change from
  file to file (velocity scales with the Nyquist interval), so they are rows, not attributes.
  NaN means the row has no such moment;
* ``azimuth`` (ray centres, degrees: ray *i* covers ``i * 360 / nrays`` onwards, as ODIM
  orders rays from north whichever was scanned first) and ``range`` (gate centres, metres).

Physical values are ``raw * gain + offset``; raw ``nodata`` is no data, raw ``undetect`` is
"no echo". :func:`open_sweep` decodes them, lazily.

Writing reads each file whole (the files are small, 0.24 MB on average, and h5py holds a
global lock, so reading metadata by many small ranged reads was 50 times slower), indexes it
with h5py in memory and writes the chunk references. Resume as in
:mod:`~planetary_datasets.providers.virtualized.opera`: the store root's ``listed_through``
day is listed again and only rows newer than each group's newest are appended. A file that
cannot be referenced (compact datasets, filters other than deflate and shuffle) is recorded
in the root ``refused`` attribute.

Forbidden files. Some objects list but answer ``403 AccessDenied`` to anonymous reads (in
2026-12: 2024-01-01 to 2024-06-04 and 2026-01-01 to 2026-11-10, every country). Before
downloading a country-day, a few of its files are fetched; when all of them are forbidden the
day is skipped without fetching the rest, otherwise forbidden files are skipped one by one.
Either way the day goes into the root ``forbidden`` attribute, ``{day: {"files": forbidden,
"listed": listed, "checked": day checked}}``. When following, ledgered days are tried again
weekly; files that have become readable are appended then, out of time order, and the group
is marked ``unsorted`` (:func:`open_sweep` sorts it). A day's rows already in the store are
not touched, so a stamp that was written with some of its files missing stays incomplete. ::

    python -m planetary_datasets.providers.virtualized.opera_radar --countries DE \
        --start 2026-01-01 [--end ...] [--batch-days 1] [--follow]

License CC BY 4.0, EUMETNET OPERA and the national meteorological services.
"""

from __future__ import annotations

import argparse
import asyncio
import dataclasses
import datetime
import io
import re
import sys
import time
from typing import TYPE_CHECKING, Any, Sequence

import numpy as np
from loguru import logger

from planetary_datasets.config import DEFAULT_BUCKET, DEFAULT_REGION, get_config
from planetary_datasets.providers.virtualized.opera import SOURCE_URL, Source, bucket_of
from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

if TYPE_CHECKING:
    import icechunk
    import xarray as xr

STORE_BASE = "bkr/precipradar/opera_radar"
#: Countries seen in the archive (2021-2026).
COUNTRIES = (
    "BE", "CH", "CZ", "DE", "DK", "EE", "ES", "FI", "FR", "HR", "HU", "IE", "IS", "LT", "MT",
    "NL", "NO", "PL", "RO", "SE", "SK",
)  # fmt: skip
#: Days the archive has single-radar data for, as inclusive ``(first, last)`` windows.
COVERAGE = (
    (datetime.date(2021, 1, 1), datetime.date(2021, 12, 31)),
    (datetime.date(2024, 1, 1), datetime.date(2024, 6, 28)),
    (datetime.date(2025, 1, 1), datetime.date(2025, 6, 1)),
    (datetime.date(2026, 1, 1), datetime.date(2099, 12, 31)),
)
BASE_FIELDS = ("start_time", "end_time", "elangle", "a1gate", "lat", "lon", "height")
MOMENT_FIELDS = ("gain", "offset", "nodata", "undetect")
#: Rows per chunk of ``meta`` and ``time``: a day of 5-minute scans.
ROW_CHUNK = 288
FIELD_CHUNK = 64
LEDGER_CAP = 1000
#: Files fetched to tell whether a country-day is forbidden as a whole.
PROBE_FILES = 5
#: How often a forbidden day is tried again when following.
RECHECK = datetime.timedelta(days=7)
#: Forbidden days tried again in one pass over a country, at most.
RECHECK_DAYS = 31
EPOCH_UNITS = "seconds since 1970-01-01T00:00:00"
#: HDF5 filter ids.
_DEFLATE, _SHUFFLE = 1, 2

_KEY = re.compile(
    r"^(?P<day>\d{4}/\d{2}/\d{2})/(?P<cc>[A-Z]{2})/(?P<radar>[a-z0-9]+)/(?P<object>PVOL|SCAN)/"
    r"(?P=radar)@(?P<stamp>\d{8}T\d{4})@(?P<elevations>[^@]+)@(?P<quantities>[A-Z_]+)\.h5$"
)


class Unreferenceable(ValueError):
    """A file, or a dataset in it, that cannot be referenced as stored."""


@dataclasses.dataclass(frozen=True)
class RadarFile:
    """One listed single-radar file."""

    country: str
    radar: str
    time: np.datetime64
    bucket: str
    key: str
    size: int
    elevations: tuple[str, ...]


@dataclasses.dataclass(frozen=True)
class Moment:
    """One moment of one sweep: its storage, scaling and chunk references."""

    quantity: str
    dtype: str  # numpy dtype string with byte order, e.g. "|u1", "<u2"
    chunks: tuple[int, int]
    shuffle: bool
    gain: float
    offset: float
    nodata: float
    undetect: float
    #: ``(chunk_row, chunk_col, offset, length)`` of every stored chunk.
    refs: tuple[tuple[int, int, int, int], ...]

    @property
    def signature(self) -> tuple:
        """What an array of this moment must agree on."""
        return (self.dtype, self.chunks, self.shuffle)


@dataclasses.dataclass(frozen=True)
class Sweep:
    """One sweep of a file."""

    name: str
    nrays: int
    nbins: int
    rscale: float
    rstart: float
    fields: dict[str, float]
    moments: tuple[Moment, ...]

    @property
    def geometry(self) -> tuple:
        """What a group's rays and gates must agree on."""
        return (self.nrays, self.nbins, self.rscale, self.rstart)


def forbidden(exc: BaseException) -> bool:
    """Whether a read failed because the object is not readable anonymously (403)."""
    from obstore.exceptions import PermissionDeniedError

    return isinstance(exc, PermissionError | PermissionDeniedError) or (
        "403" in str(exc) and "AccessDenied" in str(exc)
    )


def store_prefix(country: str) -> str:
    """The store of one country."""
    return f"{STORE_BASE}/{country.lower()}.icechunk"


def covered(day: datetime.date) -> bool:
    """Whether the archive has single-radar data on ``day``."""
    return any(a <= day <= b for a, b in COVERAGE)


def list_day(source: Source, day: datetime.date, country: str) -> list[RadarFile]:
    """The single-radar files of one country on ``day``, in time order."""
    import obstore

    bucket = bucket_of(day)
    store = source.store(bucket)
    if store is None:
        return []
    files = []
    try:
        for batch in obstore.list(store, prefix=f"{day:%Y/%m/%d}/{country}/", chunk_size=1000):
            for meta in batch:
                match = _KEY.match(meta["path"])
                if not match:
                    continue
                stamp = datetime.datetime.strptime(match["stamp"], "%Y%m%dT%H%M")
                files.append(
                    RadarFile(
                        country=match["cc"],
                        radar=match["radar"],
                        time=np.datetime64(stamp, "s"),
                        bucket=bucket,
                        key=meta["path"],
                        size=int(meta["size"]),
                        elevations=tuple(match["elevations"].split("_")),
                    )
                )
    except FileNotFoundError:
        return []
    except Exception as exc:  # noqa: BLE001 - a month without a bucket lists as an error
        if "404" in str(exc) or "NoSuchBucket" in str(exc):
            return []
        raise
    return sorted(files, key=lambda f: (f.radar, f.time, f.key))


def _text(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def _epoch(date: Any, clock: Any) -> float:
    if date is None or clock is None:
        return float("nan")
    stamp = datetime.datetime.strptime(_text(date) + _text(clock)[:6].ljust(6, "0"), "%Y%m%d%H%M%S")
    return float(stamp.replace(tzinfo=datetime.timezone.utc).timestamp())


def _moment(name: str, dset: Any, what: Any) -> Moment:
    """Index one ``dataN/data`` dataset."""
    import h5py

    plist = dset.id.get_create_plist()
    layout = plist.get_layout()
    if layout == h5py.h5d.COMPACT:
        raise Unreferenceable(f"{name}: compact dataset")
    filters = [plist.get_filter(i)[0] for i in range(plist.get_nfilters())]
    if any(f not in (_DEFLATE, _SHUFFLE) for f in filters):
        raise Unreferenceable(f"{name}: HDF5 filters {filters}")
    if layout == h5py.h5d.CONTIGUOUS:
        if filters:
            raise Unreferenceable(f"{name}: filters on a contiguous dataset")
        chunks = tuple(int(n) for n in dset.shape)
        offset = dset.id.get_offset()
        if offset is None:
            raise Unreferenceable(f"{name}: contiguous dataset with no storage")
        refs = ((0, 0, int(offset), int(dset.id.get_storage_size())),)
    else:
        chunks = tuple(int(n) for n in dset.chunks)
        found = []
        for i in range(dset.id.get_num_chunks()):
            info = dset.id.get_chunk_info(i)
            if info.byte_offset is None or info.filter_mask:
                raise Unreferenceable(f"{name}: chunk {i} unallocated or partially filtered")
            row, col = (int(o) // c for o, c in zip(info.chunk_offset, chunks))
            found.append((row, col, int(info.byte_offset), int(info.size)))
        refs = tuple(found)
    if filters and filters[-1] != _DEFLATE:
        raise Unreferenceable(f"{name}: filter order {filters}")
    dtype = dset.dtype
    if dtype.kind not in "uif":
        raise Unreferenceable(f"{name}: dtype {dtype}")
    return Moment(
        quantity=_text(what["quantity"]),
        dtype=dtype.str,
        chunks=(chunks[0], chunks[1]),
        shuffle=_SHUFFLE in filters,
        gain=float(what.get("gain", 1.0)),
        offset=float(what.get("offset", 0.0)),
        nodata=float(what.get("nodata", np.nan)),
        undetect=float(what.get("undetect", np.nan)),
        refs=refs,
    )


def parse_file(data: bytes, file: RadarFile) -> tuple[list[Sweep], list[str]]:
    """Index every sweep of an ODIM file held in memory.

    Returns:
        The sweeps, and a reason for each dataset that could not be referenced.
    """
    import h5py

    sweeps: list[Sweep] = []
    refused: list[str] = []
    with h5py.File(io.BytesIO(data), "r") as h5:
        where = h5["where"].attrs if "where" in h5 else {}
        site = {
            k: float(where[k]) if k in where else float("nan") for k in ("lat", "lon", "height")
        }
        names = sorted((k for k in h5 if k.startswith("dataset")), key=lambda k: int(k[7:]))
        seen: dict[str, int] = {}
        for index, ds_name in enumerate(names):
            group = h5[ds_name]
            gw, gwhat = group["where"].attrs, group["what"].attrs
            if index < len(file.elevations) and len(names) == len(file.elevations):
                sweep = file.elevations[index]
            else:
                sweep = f"{float(gw.get('elangle', np.nan)):.2f}"
            seen[sweep] = seen.get(sweep, 0) + 1
            if seen[sweep] > 1:
                sweep = f"{sweep}_{seen[sweep]}"
            moments = []
            for data_name in sorted(
                (k for k in group if k.startswith("data")), key=lambda k: int(k[4:])
            ):
                path = f"{ds_name}/{data_name}"
                try:
                    if "data" not in group[data_name] or "what" not in group[data_name]:
                        raise Unreferenceable(f"{path}: no data or what")
                    moments.append(
                        _moment(path, group[data_name]["data"], group[data_name]["what"].attrs)
                    )
                except Unreferenceable as exc:
                    refused.append(f"{file.key}: {exc}")
            if not moments:
                continue
            shape = group[sorted(k for k in group if k.startswith("data"))[0]]["data"].shape
            fields = {
                "start_time": _epoch(gwhat.get("startdate"), gwhat.get("starttime")),
                "end_time": _epoch(gwhat.get("enddate"), gwhat.get("endtime")),
                "elangle": float(gw.get("elangle", np.nan)),
                "a1gate": float(gw.get("a1gate", np.nan)),
                **site,
            }
            sweeps.append(
                Sweep(
                    name=sweep,
                    nrays=int(gw.get("nrays", shape[0])),
                    nbins=int(gw.get("nbins", shape[1])),
                    rscale=float(gw.get("rscale", np.nan)),
                    rstart=float(gw.get("rstart", 0.0)),
                    fields=fields,
                    moments=tuple(moments),
                )
            )
    return sweeps, refused


async def _get(source: Source, file: RadarFile) -> bytes:
    """One file, whole."""
    import obstore

    result = await obstore.get_async(source.store(file.bucket), file.key)
    return bytes(await result.bytes_async())


async def fetch_files(
    source: Source, files: Sequence[RadarFile], concurrency: int = 128
) -> list[bytes | Exception]:
    """Download ``files`` whole, a few at a time, retrying network errors.

    A missing or forbidden file is returned as its exception at once, not retried.
    """
    gate = asyncio.Semaphore(concurrency)

    async def one(file: RadarFile) -> bytes | Exception:
        async with gate:
            last: Exception | None = None
            for attempt in range(5):
                try:
                    return await _get(source, file)
                except FileNotFoundError as exc:
                    return exc
                except Exception as exc:  # noqa: BLE001 - network errors are retried
                    if forbidden(exc):
                        return exc
                    last = exc
                    await asyncio.sleep(2**attempt)
            assert last is not None
            return last

    return list(await asyncio.gather(*(one(f) for f in files)))


# --- the store -------------------------------------------------------------------------------


def _codecs(moment: Moment) -> dict[str, Any]:
    from zarr.codecs import BytesCodec
    from zarr.codecs.numcodecs import Shuffle, Zlib

    dtype = np.dtype(moment.dtype)
    endian = "big" if dtype.byteorder == ">" else "little"
    compressors: list[Any] = []
    if moment.shuffle:
        compressors.append(Shuffle(elementsize=dtype.itemsize))
    compressors.append(Zlib(level=6))
    return {"serializer": BytesCodec(endian=endian), "compressors": compressors}


def _signature(geometry: Any, moments: dict[str, Any]) -> dict[str, Any]:
    return {"geometry": list(geometry), "moments": dict(moments)}


def _fits(signature: dict[str, Any], sweep: Sweep) -> bool:
    """Whether ``sweep`` agrees with a group's signature: same geometry, same moment storage."""
    if list(signature["geometry"]) != list(sweep.geometry):
        return False
    return all(
        signature["moments"].get(m.quantity, _jsonable(m.signature)) == _jsonable(m.signature)
        for m in sweep.moments
    )


def _jsonable(signature: tuple) -> list:
    return [list(v) if isinstance(v, tuple) else v for v in signature]


def generation_path(
    root: Any, radar: str, sweep: Sweep, pending: dict[str, dict[str, Any]] | None = None
) -> str:
    """The group a sweep goes to: the first generation it fits, or a new one.

    Args:
        root: The store's root group.
        radar: Radar id.
        sweep: The sweep to place.
        pending: Signatures of groups (new or growing) that rows are queued for but not yet
            written, updated here with ``sweep``'s moments.
    """
    pending = {} if pending is None else pending
    base = f"{radar}/{sweep.name}"
    n = 1
    while True:
        path = base if n == 1 else f"{base}~{n}"
        if path not in pending and path in root:
            attrs = root[path].attrs
            pending[path] = _signature(attrs["geometry"], attrs.get("moments", {}))
        signature = pending.get(path)
        if signature is None or _fits(signature, sweep):
            if signature is None:
                signature = pending[path] = _signature(sweep.geometry, {})
            for m in sweep.moments:
                signature["moments"].setdefault(m.quantity, _jsonable(m.signature))
            return path
        n += 1


def ensure_group(root: Any, path: str, radar: str, sweep: Sweep) -> Any:
    """Create a sweep group, with its coordinates and empty row arrays, if it is not there."""
    if path in root:
        return root[path]
    group = root.require_group(path)
    group.attrs.update(
        {
            "radar": radar,
            "sweep": sweep.name,
            "geometry": list(sweep.geometry),
            "nrays": sweep.nrays,
            "nbins": sweep.nbins,
            "rscale": sweep.rscale,
            "rstart_km": sweep.rstart,
            "moments": {},
            "fields": list(BASE_FIELDS),
        }
    )
    az = (np.arange(sweep.nrays) + 0.5) * 360.0 / sweep.nrays
    rng = sweep.rstart * 1000.0 + (np.arange(sweep.nbins) + 0.5) * sweep.rscale
    group.create_array(
        "azimuth",
        data=az,
        dimension_names=("azimuth",),
        attributes={"units": "degrees", "long_name": "ray centre azimuth"},
    )
    group.create_array(
        "range",
        data=rng,
        dimension_names=("range",),
        attributes={"units": "m", "long_name": "gate centre range"},
    )
    group.create_array(
        "time",
        shape=(0,),
        chunks=(ROW_CHUNK,),
        dtype="int64",
        fill_value=0,
        dimension_names=("time",),
        attributes={
            "units": EPOCH_UNITS,
            "calendar": "proleptic_gregorian",
            "long_name": "nominal time (file name)",
        },
    )
    group.create_array(
        "meta",
        shape=(0, len(BASE_FIELDS)),
        chunks=(ROW_CHUNK, FIELD_CHUNK),
        dtype="float64",
        fill_value=float("nan"),
        dimension_names=("time", "field"),
        attributes={"long_name": "per-row metadata; columns in the group's fields"},
    )
    return group


class _Handles:
    """Open zarr handles of the groups one session writes.

    Every zarr lookup through a session costs milliseconds, and a country-day touches each
    group thousands of times, so groups, arrays and attributes are read once a session.
    """

    def __init__(self, root: Any):
        self.root = root
        self.groups: dict[str, tuple[Any, dict[str, Any], dict[str, Any]]] = {}

    def get(
        self, path: str, radar: str, sweep: Sweep
    ) -> tuple[Any, dict[str, Any], dict[str, Any]]:
        """``(group, arrays by name, attributes)`` of a sweep group, created if need be."""
        if path not in self.groups:
            group = ensure_group(self.root, path, radar, sweep)
            self.groups[path] = (group, dict(group.arrays()), dict(group.attrs))
        return self.groups[path]


def _ensure_moment(
    group: Any, arrays: dict[str, Any], attrs: dict[str, Any], moment: Moment, sweep: Sweep
) -> None:
    """Add a moment's array to a group, sized to its rows so far, if it is not there."""
    if moment.quantity in arrays:
        return
    rows = arrays["time"].shape[0]
    dtype = np.dtype(moment.dtype)
    fill = moment.nodata if np.isfinite(moment.nodata) else 0
    if dtype.kind in "ui":
        info = np.iinfo(dtype)
        fill = int(fill) if info.min <= fill <= info.max else 0
    arrays[moment.quantity] = group.create_array(
        moment.quantity,
        shape=(rows, sweep.nrays, sweep.nbins),
        chunks=(1, *moment.chunks),
        dtype=dtype.newbyteorder("="),
        fill_value=fill,
        dimension_names=("time", "azimuth", "range"),
        attributes={
            "long_name": f"ODIM {moment.quantity}, raw",
            "comment": "physical = raw * gain + offset; gain, offset, nodata, undetect per "
            "row in meta",
        },
        **_codecs(moment),
    )
    moments = dict(attrs.get("moments", {}))
    moments[moment.quantity] = _jsonable(moment.signature)
    fields = list(attrs["fields"]) + [f"{moment.quantity}:{f}" for f in MOMENT_FIELDS]
    attrs.update({"moments": moments, "fields": fields})
    group.attrs.update({"moments": moments, "fields": fields})
    meta = arrays["meta"]
    if meta.shape[1] < len(fields):
        meta.resize((meta.shape[0], len(fields)))


@dataclasses.dataclass
class Row:
    """The contents of one row: everything of one stamp for one sweep group."""

    time: np.datetime64
    fields: dict[str, float]
    moments: dict[str, tuple[Moment, str]]  # quantity -> (moment, location)
    sweep: Sweep


def append_rows(session: Any, handles: _Handles, path: str, radar: str, rows: Sequence[Row]) -> int:
    """Append time-ordered rows to a sweep group."""
    import icechunk

    group, arrays, attrs = handles.get(path, radar, rows[0].sweep)
    n = arrays["time"].shape[0]
    k = len(rows)
    for row in rows:
        for moment, _ in row.moments.values():
            _ensure_moment(group, arrays, attrs, moment, row.sweep)
    for array in arrays.values():
        if array.ndim == 3:
            array.resize((n + k, *array.shape[1:]))
    specs: dict[str, list] = {}
    for i, row in enumerate(rows):
        for quantity, (moment, location) in row.moments.items():
            for r, c, offset, length in moment.refs:
                specs.setdefault(quantity, []).append(
                    icechunk.VirtualChunkSpec(
                        index=[n + i, r, c], location=location, offset=offset, length=length
                    )
                )
    for quantity, chunk_specs in specs.items():
        failed = session.store.set_virtual_refs(
            f"/{path}/{quantity}", chunk_specs, validate_containers=True
        )
        if failed:
            raise RuntimeError(f"{len(failed)} reference(s) outside every container: {failed[:3]}")
    column = {name: i for i, name in enumerate(attrs["fields"])}
    table = np.full((k, arrays["meta"].shape[1]), np.nan)
    for i, row in enumerate(rows):
        for name, value in row.fields.items():
            table[i, column[name]] = value
        for quantity, (moment, _) in row.moments.items():
            for f in MOMENT_FIELDS:
                table[i, column[f"{quantity}:{f}"]] = getattr(moment, f)
    arrays["time"].resize((n + k,))
    arrays["time"][n:] = np.array([np.datetime64(r.time, "s").astype("int64") for r in rows])
    arrays["meta"].resize((n + k, arrays["meta"].shape[1]))
    arrays["meta"][n:] = table
    return k


@dataclasses.dataclass
class DayResult:
    """What referencing one country-day did."""

    files: int = 0
    rows: int = 0
    refused: int = 0
    late: int = 0
    duplicates: int = 0
    skipped: int = 0
    listed: int = 0
    #: Files not readable anonymously (403); all of the day's when ``whole``.
    forbidden: int = 0
    whole: bool = False


def _by_stamp(files: Sequence[RadarFile]) -> list[list[RadarFile]]:
    """Time-ordered files of one radar, grouped by stamp."""
    out: list[list[RadarFile]] = []
    for f in files:
        if out and out[-1][0].time == f.time:
            out[-1].append(f)
        else:
            out.append([f])
    return out


def _newest_of(group: Any) -> int | None:
    """A group's newest row (epoch seconds), or None when it has no rows."""
    times = group["time"]
    if not times.shape[0]:
        return None
    return int(np.max(times[:])) if group.attrs.get("unsorted") else int(times[-1])


def _group_newest(root: Any, path: str) -> np.datetime64 | None:
    """A group's newest row, or None when the group is absent or empty."""
    if path not in root:
        return None
    last = _newest_of(root[path])
    return None if last is None else np.datetime64(last, "s")


def _radar_newest(root: Any, radar: str, newest: dict[str, np.datetime64]) -> np.datetime64 | None:
    """The newest row of any of a radar's groups (cached in ``newest`` under ``@radar``)."""
    mark = f"@{radar}"
    if mark not in newest:
        times = [
            t
            for _, group in (root[radar].groups() if radar in root else [])
            if (t := _newest_of(group)) is not None
        ]
        newest[mark] = np.datetime64(max(times), "s") if times else None
    return newest[mark]


def _radar_times(root: Any, radar: str) -> set[np.datetime64]:
    """Every stamp any of a radar's groups has a row for."""
    if radar not in root:
        return set()
    return {
        np.datetime64(int(t), "s") for _, group in root[radar].groups() for t in group["time"][:]
    }


def _probe(source: Source, files: Sequence[RadarFile], concurrency: int) -> bool:
    """Whether every one of a few of ``files``, spread over the day, is forbidden."""
    if not files:
        return False
    n = len(files)
    sample = [
        files[i]
        for i in sorted({round(k * (n - 1) / (PROBE_FILES - 1)) for k in range(PROBE_FILES)})
    ]
    payloads = asyncio.run(fetch_files(source, sample, concurrency))
    return all(isinstance(p, Exception) and forbidden(p) for p in payloads)


def reference_day(
    session: Any,
    root: Any,
    source: Source,
    day: datetime.date,
    country: str,
    *,
    until: np.datetime64 | None = None,
    concurrency: int = 128,
    batch_files: int = 2000,
    newest: dict[str, np.datetime64] | None = None,
    signatures: dict[str, dict[str, Any]] | None = None,
    handles: _Handles | None = None,
    refill: bool = False,
    today: datetime.date | None = None,
) -> DayResult:
    """Reference one country's new files of ``day`` into an open writable session.

    Args:
        session: Writable session.
        root: The session's root group.
        source: Where the buckets are.
        day: Day to list.
        country: Country code, e.g. ``DE``.
        until: Newest file time to reference.
        concurrency: Files downloaded at once.
        batch_files: Files held in memory at once.
        newest: Each group's newest stored row, kept up to date here.
        signatures: Each group's signature (see :func:`generation_path`), kept here.
        handles: The session's open groups; a new set when not given.
        refill: Try a ledgered forbidden day again: reference the files of stamps the
            radar has no row for, older than its newest or not, instead of only newer ones.
        today: The date written to the ``forbidden`` ledger as checked (default today).
    """
    newest = {} if newest is None else newest
    signatures = {} if signatures is None else signatures
    handles = handles or _Handles(root)
    result = DayResult()
    files = list_day(source, day, country)
    if until is not None:
        files = [f for f in files if f.time <= until]
    # Rows of a radar are only complete once all its files of the stamp are read, so batch
    # by radar.
    by_radar: dict[str, list[RadarFile]] = {}
    for f in files:
        by_radar.setdefault(f.radar, []).append(f)
    # Days are referenced whole and in order, so a file no newer than its radar's newest row
    # was handled by an earlier commit (or was published late): it is not downloaded again.
    # A refill instead skips the stamps the radar already has.
    present: dict[str, set[np.datetime64]] = {}
    for radar in list(by_radar):
        if refill:
            present[radar] = _radar_times(root, radar)
            keep = [f for f in by_radar[radar] if f.time not in present[radar]]
        else:
            last = _radar_newest(root, radar, newest)
            keep = (
                by_radar[radar] if last is None else [f for f in by_radar[radar] if f.time > last]
            )
        result.skipped += len(by_radar[radar]) - len(keep)
        by_radar[radar] = keep
    refused: dict[str, str] = dict(root.attrs.get("refused", {}))
    ledger: dict[str, dict[str, Any]] = dict(root.attrs.get("forbidden", {}))
    todo = [f for radar_files in by_radar.values() for f in radar_files]
    result.listed = len(todo)
    pending: list[RadarFile] = []

    def record() -> None:
        # A refill saw every file of the day the store lacks, so its count replaces the
        # entry; a normal listing (a resumed day listed again) only sees the newer files.
        key = day.isoformat()
        entry = None if refill else ledger.get(key)
        if result.forbidden:
            checked = (today or datetime.date.today()).isoformat()
            ledger[key] = {
                "files": max(result.forbidden, entry["files"] if entry else 0),
                "listed": max(result.listed, entry["listed"] if entry else 0),
                "checked": checked,
            }
        elif refill:
            ledger.pop(key, None)
        if ledger != dict(root.attrs.get("forbidden", {})):
            root.attrs["forbidden"] = ledger

    if _probe(source, todo, concurrency):
        result.forbidden, result.whole = len(todo), True
        record()
        return result

    def flush(batch: list[RadarFile]) -> None:
        payloads = asyncio.run(fetch_files(source, batch, concurrency))
        denied = sum(isinstance(p, Exception) and forbidden(p) for p in payloads)
        result.forbidden += denied
        network = [
            (f, p)
            for f, p in zip(batch, payloads)
            if isinstance(p, Exception)
            and not isinstance(p, FileNotFoundError)
            and not forbidden(p)
        ]
        if network:
            f, exc = network[0]
            raise RuntimeError(
                f"opera_radar: {len(network)} file(s) unreadable on {day}, e.g. "
                f"{f.key}: {type(exc).__name__}: {exc}"
            )
        rows: dict[str, dict[np.datetime64, Row]] = {}
        for file, payload in zip(batch, payloads):
            if isinstance(payload, Exception):
                continue
            result.files += 1
            try:
                sweeps, problems = parse_file(payload, file)
            except Exception as exc:  # noqa: BLE001 - one corrupt file must not stop the day
                problems, sweeps = [f"{file.key}: {type(exc).__name__}: {exc}"], []
            for problem in problems:
                result.refused += 1
                if len(refused) < LEDGER_CAP:
                    refused[problem.split(": ", 1)[0] + f"#{len(refused)}"] = problem
            location = source.location(file.bucket, file.key)
            for sweep in sweeps:
                path = generation_path(root, file.radar, sweep, signatures)
                # Rows of the same stamp already queued for another generation do not matter;
                # each generation keeps its own time axis.
                if path not in newest:
                    newest[path] = _group_newest(root, path)
                last = newest[path]
                if refill:
                    if file.time in present.get(file.radar, ()):
                        result.late += 1
                        continue
                elif last is not None and file.time <= last:
                    result.late += 1
                    continue
                row = rows.setdefault(path, {}).get(file.time)
                if row is None:
                    row = Row(file.time, dict(sweep.fields), {}, sweep)
                    rows[path][file.time] = row
                for moment in sweep.moments:
                    if moment.quantity in row.moments:
                        result.duplicates += 1
                        continue
                    row.moments[moment.quantity] = (moment, location)
            del payload
        for path, by_time in rows.items():
            ordered = [by_time[t] for t in sorted(by_time)]
            radar = path.split("/")[0]
            if newest[path] is not None and ordered[0].time < newest[path]:
                group, _, attrs = handles.get(path, radar, ordered[0].sweep)
                if not attrs.get("unsorted"):
                    attrs["unsorted"] = True
                    group.attrs["unsorted"] = True
            result.rows += append_rows(session, handles, path, radar, ordered)
            last = newest[path]
            newest[path] = ordered[-1].time if last is None else max(last, ordered[-1].time)
            mark = f"@{radar}"
            prev = _radar_newest(root, radar, newest)
            newest[mark] = ordered[-1].time if prev is None else max(prev, ordered[-1].time)

    # A batch never splits the files of one stamp of a radar, so its rows are complete.
    for radar_files in by_radar.values():
        for stamp_files in _by_stamp(radar_files):
            if pending and len(pending) + len(stamp_files) > batch_files:
                flush(pending)
                pending = []
            pending += stamp_files
    if pending:
        flush(pending)
    if refused != dict(root.attrs.get("refused", {})):
        root.attrs["refused"] = refused
    if result.forbidden or day.isoformat() in ledger:
        record()
    return result


def open_writer(country: str, source: Source | None = None) -> "icechunk.Repository":
    """Open (or create) a country's store for writing, the source container authorised.

    Manifests split along ``time`` by a week of 5-minute rows.
    """
    url = (source or Source.eumetsat()).url
    return open_virtual_repo(
        store_prefix(country), virtual_buckets=url, split_dim="time", split_size=7 * 288
    )


def open_reader(
    country: str, bucket: str = DEFAULT_BUCKET, region: str = DEFAULT_REGION
) -> "icechunk.Repository":
    """Open a published country store read-only and anonymously, EUMETSAT authorised."""
    import icechunk

    storage = icechunk.s3_storage(
        bucket=bucket, prefix=store_prefix(country), region=region, anonymous=True
    )
    return icechunk.Repository.open(
        storage,
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {SOURCE_URL: icechunk.Credentials.HttpAccess()}
        ),
    )


def open_sweep(
    repo: "icechunk.Repository",
    radar: str,
    sweep: str,
    *,
    decode: bool = True,
    branch: str = "main",
) -> "xr.Dataset":
    """One sweep group as a Dataset, lazily.

    Args:
        repo: The country's store.
        radar: Radar id, e.g. ``deasb``.
        sweep: Sweep group name, e.g. ``0.5`` (or a generation, ``0.5~2``).
        decode: Return physical values (``raw * gain + offset``, NaN for nodata, and a
            boolean ``<Q>_undetect`` for "no echo"); otherwise the raw arrays and ``meta``.
        branch: Branch to read.
    """
    import xarray as xr

    ds = xr.open_zarr(
        repo.readonly_session(branch).store,
        group=f"{radar}/{sweep}",
        consolidated=False,
        chunks={},
        mask_and_scale=False,
    )
    ds["time"] = ("time", ds["time"].values.astype("datetime64[s]").astype("datetime64[ns]"))
    if ds.attrs.get("unsorted"):  # rows of a forbidden day appended later
        ds = ds.sortby("time")
    fields = list(ds.attrs["fields"])
    meta = ds["meta"].assign_coords(field=fields)
    if not decode:
        return ds.assign(meta=meta)
    out = xr.Dataset(
        coords={"time": ds.time, "azimuth": ds.azimuth, "range": ds.range}, attrs=ds.attrs
    )
    for name in ("start_time", "end_time"):
        values = meta.sel(field=name).values
        out.coords[name] = (
            "time",
            np.where(np.isfinite(values), values, 0).astype("int64").astype("datetime64[s]"),
        )
    for name in ("elangle", "a1gate"):
        out.coords[name] = ("time", meta.sel(field=name).values)
    for quantity in ds.attrs.get("moments", {}):
        raw = ds[quantity]
        gain = xr.DataArray(meta.sel(field=f"{quantity}:gain").values, dims="time")
        offset = xr.DataArray(meta.sel(field=f"{quantity}:offset").values, dims="time")
        nodata = xr.DataArray(meta.sel(field=f"{quantity}:nodata").values, dims="time")
        undetect = xr.DataArray(meta.sel(field=f"{quantity}:undetect").values, dims="time")
        value = raw.astype("float64") * gain + offset
        out[quantity] = value.where((raw != nodata) & (raw != undetect) & gain.notnull())
        out[f"{quantity}_undetect"] = raw == undetect
    return out


def read_listed_through(root: Any) -> datetime.date | None:
    """The last day whose listing was referenced in full, or None."""
    value = root.attrs.get("listed_through") if root is not None else None
    return datetime.date.fromisoformat(value) if value else None


def _read_root(repo: "icechunk.Repository", branch: str) -> Any:
    import zarr

    try:
        return zarr.open_group(repo.readonly_session(branch).store, mode="r")
    except Exception:  # noqa: BLE001 - a store with no commits has no root group yet
        return None


@dataclasses.dataclass
class PassStats:
    """Counts of one pass over one country."""

    days: int = 0
    files: int = 0
    rows: int = 0
    refused: int = 0
    late: int = 0
    duplicates: int = 0
    skipped: int = 0
    #: Files not readable anonymously, and the days with any.
    forbidden: int = 0
    forbidden_days: int = 0
    #: Rows appended to ledgered days that were tried again.
    refilled: int = 0
    commits: int = 0
    seconds: float = 0.0


def _warn_forbidden(country: str, day: datetime.date, result: DayResult, again: bool) -> None:
    how = "the whole day skipped" if result.whole else "skipped, the rest referenced"
    logger.warning(
        f"opera_radar {country} {day}: {result.forbidden:,} of {result.listed:,} file(s) "
        f"forbidden (403 AccessDenied), {how}; {'still ' if again else ''}ledgered in the "
        f"store's forbidden attribute"
    )


def recheck_forbidden(
    repo: "icechunk.Repository",
    source: Source,
    country: str,
    stats: PassStats,
    *,
    every: datetime.timedelta = RECHECK,
    limit: int = RECHECK_DAYS,
    concurrency: int = 128,
    today: datetime.date | None = None,
    newest: dict[str, np.datetime64] | None = None,
    signatures: dict[str, dict[str, Any]] | None = None,
    branch: str = "main",
) -> None:
    """Try ledgered forbidden days again, the longest unchecked first, one commit a day.

    Files that have become readable are referenced; days whose files all are readable now
    leave the ledger, the others are marked checked ``today``.
    """
    import icechunk
    import zarr

    today = today or datetime.date.today()
    root = _read_root(repo, branch)
    ledger = dict(root.attrs.get("forbidden", {})) if root is not None else {}
    due = sorted(
        (entry["checked"], day)
        for day, entry in ledger.items()
        if datetime.date.fromisoformat(entry["checked"]) + every <= today
    )[:limit]
    for _, key in due:
        day = datetime.date.fromisoformat(key)
        session = repo.writable_session(branch)
        root = zarr.open_group(session.store, mode="a")
        result = reference_day(
            session,
            root,
            source,
            day,
            country,
            concurrency=concurrency,
            newest=newest,
            signatures=signatures,
            refill=True,
            today=today,
        )
        stats.refilled += result.rows
        if result.forbidden:
            _warn_forbidden(country, day, result, again=True)
        else:
            logger.warning(
                f"opera_radar {country} {day}: readable now, {result.rows:,} row(s) from "
                f"{result.files:,} file(s) appended out of time order; day left the ledger"
            )
        if session.has_uncommitted_changes:
            session.commit(
                f"OPERA {country}: {day} tried again, {result.rows} row(s), "
                f"{result.forbidden} file(s) still forbidden",
                rebase_with=icechunk.ConflictDetector(),
                rebase_tries=5,
            )
            stats.commits += 1


def run_pass(
    repo: "icechunk.Repository",
    source: Source,
    country: str,
    start: datetime.date,
    end: datetime.date,
    *,
    batch_days: int = 1,
    settle: datetime.timedelta = datetime.timedelta(hours=3),
    concurrency: int = 128,
    now: datetime.datetime | None = None,
    branch: str = "main",
    recheck: datetime.timedelta | None = None,
) -> PassStats:
    """Reference a country's files from ``start`` to ``end`` that are not stored yet.

    Days outside :data:`COVERAGE` are skipped without listing. Resumes from the store's
    ``listed_through`` day when that is later than ``start``. Forbidden files are skipped and
    ledgered (see the module docstring); with ``recheck``, ledgered days last checked that
    long ago are tried again first (:func:`recheck_forbidden`).
    """
    import icechunk
    import zarr

    started = time.monotonic()
    stats = PassStats()
    now = now or datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    until = np.datetime64(now - settle, "s")
    end = min(end, (now - settle).date())
    done = read_listed_through(_read_root(repo, branch))
    day = max(start, done) if done else start
    newest: dict[str, np.datetime64] = {}
    signatures: dict[str, dict[str, Any]] = {}
    if recheck is not None:
        recheck_forbidden(
            repo,
            source,
            country,
            stats,
            every=recheck,
            concurrency=concurrency,
            today=now.date(),
            newest=newest,
            signatures=signatures,
            branch=branch,
        )
    while day <= end:
        session = repo.writable_session(branch)
        root = zarr.open_group(session.store, mode="a")
        handles = _Handles(root)
        first, files, rows, last_full = day, 0, 0, None
        for _ in range(batch_days):
            if day > end:
                break
            if covered(day):
                result = reference_day(
                    session,
                    root,
                    source,
                    day,
                    country,
                    until=until,
                    concurrency=concurrency,
                    newest=newest,
                    signatures=signatures,
                    handles=handles,
                    today=now.date(),
                )
                if result.forbidden:
                    _warn_forbidden(country, day, result, again=False)
                    stats.forbidden += result.forbidden
                    stats.forbidden_days += 1
                files += result.files
                rows += result.rows
                stats.refused += result.refused
                stats.late += result.late
                stats.duplicates += result.duplicates
                stats.skipped += result.skipped
                stats.days += 1
            if day < until.astype(datetime.datetime).date():
                last_full = day
            day += datetime.timedelta(days=1)
        if last_full and (read_listed_through(root) or datetime.date.min) < last_full:
            root.attrs["listed_through"] = last_full.isoformat()
        if session.has_uncommitted_changes:
            session.commit(
                f"OPERA {country}: {files} file(s), {rows} row(s), {first} to "
                f"{day - datetime.timedelta(days=1)}",
                rebase_with=icechunk.ConflictDetector(),
                rebase_tries=5,
            )
            stats.commits += 1
        stats.files += files
        stats.rows += rows
        rate = stats.files / max(time.monotonic() - started, 1e-9)
        logger.info(
            f"opera_radar {country}: through {day - datetime.timedelta(days=1)}: "
            f"{files} file(s), {rows} row(s) ({stats.files:,} this pass, {rate:.1f}/s)"
        )
    stats.seconds = time.monotonic() - started
    return stats


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: reference countries over a date range once, or keep following."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument(
        "--countries",
        nargs="+",
        default=list(COUNTRIES),
        type=str.upper,
        help="country codes (default all)",
    )
    parser.add_argument("--start", type=datetime.date.fromisoformat, default=COVERAGE[0][0])
    parser.add_argument("--end", type=datetime.date.fromisoformat, help="last day (default today)")
    parser.add_argument("--source-dir", help="a directory of bucket directories (tests, trials)")
    parser.add_argument("--batch-days", type=int, default=1, help="days per commit")
    parser.add_argument("--concurrency", type=int, default=128, help="files downloaded at once")
    parser.add_argument("--settle-hours", type=float, default=3.0)
    parser.add_argument("--follow", action="store_true", help="keep passing")
    parser.add_argument("--pause", type=int, default=900, help="seconds between passes")
    parser.add_argument(
        "--recheck-days",
        type=float,
        default=RECHECK.days,
        help="when following, try ledgered forbidden days again after this many days",
    )
    args = parser.parse_args(argv)
    recheck = datetime.timedelta(days=args.recheck_days) if args.follow else None

    source = Source.local(args.source_dir) if args.source_dir else Source.eumetsat()
    logger.info(f"opera_radar: {get_config().store_path(STORE_BASE)}, {args.countries}")
    while True:
        end = args.end or datetime.datetime.now(datetime.timezone.utc).date()
        for country in args.countries:
            try:
                repo = open_writer(country, source)
                stats = run_pass(
                    repo,
                    source,
                    country,
                    args.start,
                    end,
                    batch_days=args.batch_days,
                    concurrency=args.concurrency,
                    settle=datetime.timedelta(hours=args.settle_hours),
                    recheck=recheck,
                )
                logger.info(
                    f"opera_radar {country}: pass done: {stats.files:,} file(s), "
                    f"{stats.rows:,} row(s), {stats.refused} refused, {stats.late} late, "
                    f"{stats.duplicates} duplicate(s), {stats.forbidden:,} forbidden on "
                    f"{stats.forbidden_days} day(s), {stats.refilled:,} row(s) refilled, "
                    f"{stats.commits} commit(s), "
                    f"{stats.seconds:.0f} s"
                )
            except Exception as exc:  # noqa: BLE001 - following: retry at the next pass
                if not args.follow:
                    raise
                logger.exception(f"opera_radar {country}: pass failed: {type(exc).__name__}: {exc}")
        if not args.follow:
            return 0
        time.sleep(args.pause)


if __name__ == "__main__":
    sys.exit(main())
