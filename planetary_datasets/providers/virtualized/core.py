"""NOAA NCEP CORe (Conventional Observation Reanalysis, 1950 to now) as virtual Icechunk stores.

Source: ``gs://noaa-nws-ncep-core`` (anonymous, also ``https://storage.googleapis.com/``), the NOAA
Open Data Dissemination copy of NCEP's CORe: an ensemble-mean analysis from the FV3GFS-based
reanalysis that assimilates conventional observations only, every three hours from 1950-01-01.
``grib/3hour/{pgb,flx}/<YYYY>/<MM>/{pgb,flx}.<YYYYMMDDHH>.grb`` are plain GRIB2 on a regular
Gaussian grid (template 3.40, 512 x 256, 0.703 degrees), complex packing with spatial
differencing (template 5.3), with a wgrib2 index ``<name>.idx`` (the ``.grb`` replaced) beside
each. ``pgb`` (about 35 MB, 436 messages) are the post-processed pressure-level analyses; ``flx``
(about 10 MB, 104 messages) are surface, soil and flux fields, analyses and three-hour averages,
accumulations and extremes. ``grib/day`` and ``grib/month`` hold aggregates and are not used.
Documentation: ``codes/get_core.txt`` in the bucket.

Stores: VirtualiZarr references to the messages by byte range (no data copied), one store per
product, ``bkr/gfs/virtualized/core_3hr_pgb.icechunk`` and ``core_3hr_flx.icechunk``. Every
message is one chunk, decoded at read time by the ``eccodes_grib`` zarr codec of
:mod:`~planetary_datasets.providers.virtualized.grib_refs` (importing that module registers it;
ecCodes must be installed). gribberish, which the GEFS stores use, cannot read these files: it
supports only latitude-longitude grids and the files are on a Gaussian grid.

Layout. One group per vertical coordinate kind (``isobaric_hpa``, ``m_above_ground``,
``surface``, ``tropopause``, ``layer_m_below_ground`` ...), each variable an array
``(time, [level,] latitude, longitude)`` named by its NCEP short name (``TMP``, ``UGRD``), with a
suffix for a non-analysis timing (``PRATE_ave3h``). ``level`` is the first number of the level and
``level_end`` the second of a layer. A variable not on every level of its group has missing
chunks, which read as NaN. ``time`` is the reference time of the file; three-hour averages and
accumulations cover the three hours after it. Latitudes run north to south, as in the files.

Appending: files are written oldest first, ``time`` unique and increasing; a file older than the
newest stored goes to ``late/<group>`` (unique, in the order found). A file whose layout differs
from the store's is not written and reported. A file that will not open after retries raises
before anything newer is committed. One writer claim covers the whole run, and the run ends with
a readback of the first, middle and last file against the source decoded directly by ecCodes.

Licence: from ``codes/get_core.txt``, "The analyses from CORe are in the public domain." NWS fair
usage suggests attribution (given in the store attributes).

    python -m planetary_datasets.providers.virtualized.core --kind pgb flx \
        --start 2024-12-01 --end 2024-12-01
"""

from __future__ import annotations

import argparse
import hashlib
import re
import struct
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Dict, List, Sequence, Tuple

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.providers.virtualized import grib_refs
from planetary_datasets.providers.virtualized.aiwp_mlwp import _stored_group as stored_group
from planetary_datasets.providers.virtualized.aiwp_mlwp import with_retries

BUCKET = "noaa-nws-ncep-core"
BASE_URL = f"https://storage.googleapis.com/{BUCKET}"
USER_AGENT = "planetary-datasets (core)"
STORE_BASE = "bkr/gfs/virtualized"
KINDS = ("pgb", "flx")
STORE_PREFIXES = {kind: f"{STORE_BASE}/core_3hr_{kind}.icechunk" for kind in KINDS}
FIRST = pd.Timestamp("1950-01-01")
STEP = pd.Timedelta("3h")
LATE = "late"
LICENSE = (
    "Public domain: 'The analyses from CORe are in the public domain.' "
    f"({BASE_URL}/codes/get_core.txt)"
)
CITATION = (
    "NOAA/NCEP Conventional Observation Reanalysis (CORe), NOAA Open Data Dissemination, "
    f"{BASE_URL}/codes/get_core.txt; attribution to NOAA NWS NCEP is requested"
)
#: Names of vertical kinds given a readable group name; others use :func:`grib_refs.slug`.
GROUP_NAMES = {"# mb": "isobaric_hpa"}
_NAME = re.compile(r"^(?P<kind>pgb|flx)\.(?P<time>\d{10})\.(?P<ext>grb|idx)$")
_WINDOW = re.compile(r"^(\d+)-(\d+) hour (\w+) fcst$")
#: Messages of a file whose headers are read (evenly spaced); 0 reads them all.
HEADER_SAMPLE = 3


class Mismatch(Exception):
    """A file that definitely differs from its name or the store's layout: left out, reported."""


class Problems(RuntimeError):
    """Raised by a run that left files out or found a gap, after everything else was written."""


@dataclass(frozen=True)
class Source:
    """One three-hourly file: product, reference time and the URL of the ``.grb``."""

    kind: str
    time: pd.Timestamp
    url: str


# ---------------------------------------------------------------------------- listing


def source_url(kind: str, time_: pd.Timestamp) -> str:
    """URL of the file of ``kind`` at reference time ``time_``."""
    return f"{BASE_URL}/grib/3hour/{kind}/{time_:%Y/%m}/{kind}.{time_:%Y%m%d%H}.grb"


def make_registry(store=None):
    """Registry over the bucket's public HTTPS URL (or ``store``, in tests)."""
    return grib_refs.http_registry(BASE_URL, USER_AGENT, store=store)


def _listing_store():
    from obstore.store import GCSStore

    return GCSStore(
        BUCKET,
        skip_signature=True,
        client_options={"timeout": timedelta(seconds=60), "user_agent": USER_AGENT},
        retry_config={
            "max_retries": 8,
            "backoff": {
                "init_backoff": timedelta(seconds=1),
                "max_backoff": timedelta(seconds=60),
                "base": 2,
            },
            "retry_timeout": timedelta(minutes=5),
        },
    )


def list_files(
    kind: str,
    start: pd.Timestamp,
    end: pd.Timestamp,
    store=None,
    problems: List[str] | None = None,
) -> List[Source]:
    """The files of ``kind`` with reference times in ``[start, end]``, oldest first.

    A name that is not ``<kind>.<YYYYMMDDHH>.grb`` or ``.idx``, a time that is not on the
    three-hour step, a ``.grb`` without its ``.idx``, a zero-byte ``.grb`` and a three-hour step
    missing between the first and last file found are appended to ``problems`` (and logged);
    the first three kinds and the empty file are left out of the result.
    """
    import obstore

    problems = [] if problems is None else problems
    store = store or _listing_store()
    found: Dict[pd.Timestamp, Tuple[int, bool]] = {}
    months = pd.period_range(max(start, FIRST), end, freq="M")
    for month in months:
        prefix = f"grib/3hour/{kind}/{month.strftime('%Y/%m')}/"
        listed = with_retries(
            lambda: [i for batch in obstore.list(store, prefix=prefix) for i in batch],
            f"listing {prefix}",
        )
        idx = set()
        for item in listed:
            name = item["path"].rsplit("/", 1)[-1]
            match = _NAME.match(name)
            if not match or match["kind"] != kind:
                problems.append(f"{kind}: unexpected file name {name}")
                continue
            stamp = pd.Timestamp(datetime.strptime(match["time"], "%Y%m%d%H"))
            if stamp.hour % 3 or stamp.minute:
                problems.append(f"{kind}: {name} is not on the three-hour step")
            elif match["ext"] == "idx":
                idx.add(stamp)
            else:
                found[stamp] = (int(item["size"]), False)
        for stamp in idx:
            if stamp in found:
                found[stamp] = (found[stamp][0], True)
    out = []
    for stamp in sorted(found):
        size, has_index = found[stamp]
        if not start <= stamp <= end:
            continue
        if size == 0:
            problems.append(f"{kind}: {stamp:%Y%m%d%H} is a zero-byte file")
        elif not has_index:
            problems.append(f"{kind}: {stamp:%Y%m%d%H} has no .idx")
        else:
            out.append(Source(kind, stamp, source_url(kind, stamp)))
    if found:
        expected = pd.date_range(min(found), max(found), freq=STEP)
        gone = [t for t in expected if t not in found and start <= t <= end]
        if gone:
            problems.append(f"{kind}: {len(gone)} missing 3-hour steps, first {gone[0]:%Y%m%d%H}")
    for line in problems:
        logger.warning(line)
    return out


# ---------------------------------------------------------------------------- layout


def field_names(text: str) -> Dict[str, Tuple[str, str]]:
    """``{NCEP name: (long name, units)}`` from the field lists of ``get_core.txt``."""
    out = {}
    for line in text.splitlines():
        match = re.match(r"^(\S+)\s+(.+?) \[(.*)\]\s*$", line)
        if match:
            out.setdefault(match[1], (match[2].strip(), match[3]))
    return out


def timing_suffix(forecast_time: str | None) -> str:
    """Array-name suffix of a wgrib2 timing: none for ``anl``, ``_ave3h`` for ``0-3 hour ave``."""
    text = (forecast_time or "anl").strip()
    if text == "anl":
        return ""
    match = _WINDOW.match(text)
    if match:
        return f"_{match[3]}{int(match[2]) - int(match[1])}h"
    return f"_{grib_refs.slug(text)}"


@dataclass(frozen=True)
class Slot:
    """Where one message goes: group, array, level values and the attributes it implies."""

    group: str
    array: str
    level: Tuple[float, ...]
    attrs: tuple


def slot_of(entry, names: Dict[str, Tuple[str, str]]) -> Slot:
    """The :class:`Slot` of an ``.idx`` entry."""
    kind, values = grib_refs.split_level(entry.level)
    group = GROUP_NAMES.get(kind) or grib_refs.slug(kind) or "level"
    base = str(entry.var)
    long_name, units = names.get(base, (None, None))
    attrs = {
        "ncep_name": base,
        "level_kind": kind,
        "timing": (entry.forecast_time or "anl").strip(),
    }
    if long_name:
        attrs.update({"long_name": long_name, "units": units})
    extra = ", ".join(str(x) for x in (entry.extra or ()) if x)
    if extra:
        attrs["statistic"] = extra
    return Slot(group, base + timing_suffix(entry.forecast_time), values, tuple(attrs.items()))


@dataclass
class Layout:
    """What one file holds: its slots per message (in index order) and per-group levels."""

    slots: List[Slot]
    levels: Dict[str, List[Tuple[float, ...]]]
    grid_hash: str

    @property
    def signature(self) -> str:
        """A digest of the groups, arrays, levels and grid: two files stack when it is equal."""
        keys = sorted((s.group, s.array, s.level) for s in self.slots)
        return hashlib.sha1(repr((keys, self.grid_hash)).encode()).hexdigest()


def make_layout(entries: Sequence, names: Dict[str, Tuple[str, str]], grid_hash: str) -> Layout:
    """The layout an index implies.

    Raises:
        ValueError: Two messages go to the same cell.
    """
    slots = [slot_of(e, names) for e in entries]
    seen = set()
    for slot in slots:
        key = (slot.group, slot.array, slot.level)
        if key in seen:
            raise ValueError(f"two messages for {key}")
        seen.add(key)
    levels: Dict[str, set] = {}
    for slot in slots:
        levels.setdefault(slot.group, set()).add(slot.level)
    return Layout(slots, {g: sorted(v) for g, v in levels.items()}, grid_hash)


# ---------------------------------------------------------------------------- reading a file


@dataclass
class FileRefs:
    """A file's messages located and checked, ready to be placed in arrays."""

    source: Source
    entries: list
    layout: Layout
    grid: Tuple[int, int]
    parse_seconds: float = 0.0


def open_file(
    source: Source,
    registry,
    names: Dict[str, Tuple[str, str]],
    sample: int = HEADER_SAMPLE,
    pause: float | None = None,
) -> FileRefs:
    """Locate the messages of a file by its index and check a sample of their headers.

    Raises:
        Mismatch: The file does not match its name or is not a regular-grid CORe file.
        Exception: the last failure of reading or parsing once the retries are used up.
    """

    def read():
        started = time.perf_counter()
        entries = grib_refs.index_entries(registry, source.url, index_path=_index_path)
        if not entries or any(e.length is None for e in entries):
            raise ValueError(f"{source.url}: empty or unlengthed index")
        picks = (
            list(entries)
            if sample == 0
            else [
                entries[i]
                for i in sorted({int(i) for i in np.linspace(0, len(entries) - 1, sample)})
            ]
        )
        return entries, grib_refs.fetch_headers(registry, source.url, picks), started

    # Read and parse failures (a truncated header, an empty index) are not a verdict on the
    # file: they are retried and then raised. Only the checks below leave a file out.
    entries, headers, started = with_retries(read, f"opening {source.url}", pause)
    for header in headers:
        if pd.Timestamp(header.reference_time) != source.time:
            raise Mismatch(f"{source.url}: reference time {header.reference_time}")
        if header.grid_section != headers[0].grid_section:
            raise Mismatch(f"{source.url}: messages on different grids")
    grid = headers[0].grid_shape
    if headers[0].grid_template not in (0, 40) or grid[0] * grid[1] != headers[0].grid_points:
        raise Mismatch(f"{source.url}: grid template {headers[0].grid_template}")
    grid_hash = hashlib.sha1(headers[0].grid_section).hexdigest()
    try:
        layout = make_layout(entries, names, grid_hash)
    except ValueError as exc:
        raise Mismatch(f"{source.url}: {exc}") from exc
    return FileRefs(source, entries, layout, grid, time.perf_counter() - started)


def _index_path(path: str) -> str:
    """``.../pgb.2024120103.grb`` -> ``.../pgb.2024120103.idx``."""
    return path.removesuffix(".grb") + ".idx"


def coordinates(registry, file: FileRefs) -> Tuple[np.ndarray, np.ndarray]:
    """Latitudes (north first) and longitudes of the file's grid, read by ecCodes.

    Raises:
        ValueError: The grid is not regular (one latitude per row, one longitude per column).
    """
    import obstore

    store, path = registry.resolve(file.source.url)
    first = file.entries[0]
    message = with_retries(
        lambda: obstore.get_range(
            store, path, start=first.offset, length=int(first.length)
        ).to_bytes(),
        f"reading {file.source.url}",
    )
    return grid_coordinates(message, file.grid, file.source.url)


def grid_coordinates(message: bytes, grid: Tuple[int, int], what: str = "") -> Tuple:
    """Latitudes and longitudes of a regular grid from one message, read by ecCodes."""
    import eccodes

    with grib_refs.ECCODES_LOCK:
        handle = eccodes.codes_new_from_message(message)
        try:
            kind = eccodes.codes_get(handle, "gridType")
            scan = eccodes.codes_get(handle, "scanningMode")
            lats = eccodes.codes_get_array(handle, "latitudes")
            lons = eccodes.codes_get_array(handle, "longitudes")
        finally:
            eccodes.codes_release(handle)
    nj, ni = grid
    if kind not in ("regular_gg", "regular_ll") or scan != 0:
        raise ValueError(f"{what}: grid {kind}, scanning mode {scan}")
    return lats.reshape(nj, ni)[:, 0], lons.reshape(nj, ni)[0, :]


# ---------------------------------------------------------------------------- datasets


def group_datasets(
    files: Sequence[FileRefs], latitude: np.ndarray, longitude: np.ndarray
) -> Dict[str, xr.Dataset]:
    """One virtual dataset per group, the files stacked on ``time`` (they share one layout)."""
    layout = files[0].layout
    times = pd.DatetimeIndex([f.source.time for f in files])
    n = len(files)
    out: Dict[str, xr.Dataset] = {}
    arrays: Dict[str, Dict[str, list]] = {}
    for position, slot in enumerate(layout.slots):
        arrays.setdefault(slot.group, {}).setdefault(slot.array, []).append((position, slot))
    for group, members in arrays.items():
        levels = layout.levels[group]
        has_level = bool(levels[0])
        coords: dict = {
            "time": ("time", times.values.astype("datetime64[ns]")),
            "latitude": ("latitude", latitude, {"units": "degrees_north"}),
            "longitude": ("longitude", longitude, {"units": "degrees_east"}),
        }
        if has_level:
            coords["level"] = ("level", np.array([v[0] for v in levels]))
            if len(levels[0]) == 2:
                coords["level_end"] = ("level", np.array([v[1] for v in levels]))
        data = {}
        for name, placed in members.items():
            shape = (n, len(levels)) if has_level else (n,)
            present = np.zeros(shape, dtype=bool)
            offsets = np.zeros(shape, dtype=np.uint64)
            lengths = np.zeros(shape, dtype=np.uint64)
            urls = np.empty(shape, dtype=object)
            for position, slot in placed:
                column = levels.index(slot.level) if has_level else None
                for i, file in enumerate(files):
                    entry = file.entries[position]
                    index = (i, column) if has_level else (i,)
                    present[index] = True
                    offsets[index] = entry.offset
                    lengths[index] = entry.length
                    urls[index] = file.source.url
            attrs = dict(placed[0][1].attrs)
            dims = (
                ("time", "level", "latitude", "longitude")
                if has_level
                else (
                    "time",
                    "latitude",
                    "longitude",
                )
            )
            array = grib_refs.message_array(
                grib_refs.MessageRefs(present, offsets, lengths, urls),
                dims,
                files[0].grid,
                attrs,
            )
            data[name] = xr.Variable(dims, array, attrs)
        ds = xr.Dataset(data, coords=coords)
        ds["time"].encoding = {"units": "hours since 1950-01-01", "dtype": "int64"}
        ds.attrs.update(
            {
                "title": f"NOAA NCEP CORe {files[0].source.kind} analysis, {group}, 3-hourly",
                "source": f"{BASE_URL}/grib/3hour/{files[0].source.kind}/",
                "license": LICENSE,
                "attribution": CITATION,
                "virtual_source": f"chunks reference {BASE_URL}/ by byte range; no data copied",
            }
        )
        out[group] = ds
    return out


# ---------------------------------------------------------------------------- appending


def _stamp_root(session, kind: str, layout: Layout) -> None:
    import zarr

    root = zarr.open_group(session.store, mode="a")
    root.attrs.update(
        {
            "product": kind,
            "license": LICENSE,
            "attribution": CITATION,
            "layout_signature": layout.signature,
            "groups": sorted(layout.levels),
        }
    )


def stored_state(session) -> Tuple[str | None, List[str], np.ndarray]:
    """``(layout signature, groups, times)`` of the store: all times of the first group."""
    import zarr

    try:
        attrs = dict(zarr.open_group(session.store, mode="r").attrs)
    except (FileNotFoundError, zarr.errors.GroupNotFoundError):
        return None, [], np.array([], dtype="datetime64[ns]")
    groups = list(attrs.get("groups", []))
    times = []
    for prefix in ("", f"{LATE}/"):
        ds = stored_group(session, prefix + groups[0]) if groups else None
        if ds is not None:
            times.append(ds.time.values)
    return (
        attrs.get("layout_signature"),
        groups,
        np.concatenate(times) if times else np.array([], dtype="datetime64[ns]"),
    )


def build_batch(
    sources: Sequence[Source],
    registry,
    names: Dict[str, Tuple[str, str]],
    signature: str | None,
    workers: int,
    pause: float | None,
) -> Tuple[List[FileRefs], List[Tuple[Source, str]]]:
    """Open ``sources``; the files that stack, and the ``(source, reason)`` of those that do not.

    The reference signature is ``signature`` (the store's) or that of the first file that opens.
    A file that will not open after retries raises, so nothing newer is written past it.
    """

    def attempt(source: Source):
        try:
            return open_file(source, registry, names, pause=pause)
        except Mismatch as exc:
            return exc

    with ThreadPoolExecutor(workers) as pool:
        opened = list(pool.map(attempt, sources))
    kept: List[FileRefs] = []
    skipped: List[Tuple[Source, str]] = []
    for source, got in zip(sources, opened):
        if isinstance(got, Mismatch):
            skipped.append((source, f"{type(got).__name__}: {got}"))
            continue
        signature = signature or got.layout.signature
        if got.layout.signature != signature:
            skipped.append((source, "layout (variables, levels or grid) differs from the store's"))
        else:
            kept.append(got)
    return kept, skipped


def append_batch(
    repo,
    kind: str,
    sources: Sequence[Source],
    registry,
    names: Dict[str, Tuple[str, str]],
    workers: int = 4,
    pause: float | None = None,
    coords: Dict[str, Tuple[np.ndarray, np.ndarray]] | None = None,
) -> dict:
    """Append the files not yet stored (newer to ``<group>``, older to ``late/<group>``).

    The caller holds the writer claim. A file that will not open raises before any commit of
    this call.

    Returns:
        ``{"appended": n, "late": n, "skipped": [(url, reason)], "seconds": parse seconds}``.
    """
    coords = {} if coords is None else coords
    out: dict = {"appended": 0, "late": 0, "skipped": [], "seconds": 0.0}
    session = repo.writable_session("main")
    signature, _, stored = stored_state(session)
    have = {np.datetime64(t, "ns") for t in stored}
    todo = [s for s in sorted(sources, key=lambda s: s.time) if s.time.to_datetime64() not in have]
    newest = stored.max() if len(stored) else None
    fresh = [s for s in todo if newest is None or s.time.to_datetime64() > newest]
    late = [s for s in todo if s not in fresh]
    built = []
    for batch, prefix, key in ((fresh, "", "appended"), (late, f"{LATE}/", "late")):
        if not batch:
            continue
        files, skipped = build_batch(batch, registry, names, signature, workers, pause)
        out["skipped"] += [(s.url, why) for s, why in skipped]
        out["seconds"] += sum(f.parse_seconds for f in files)
        if files:
            signature = signature or files[0].layout.signature
            built.append((files, prefix, key))
    for files, prefix, key in built:
        layout = files[0].layout
        if layout.grid_hash not in coords:
            coords[layout.grid_hash] = coordinates(registry, files[0])
        datasets = group_datasets(files, *coords[layout.grid_hash])
        session = repo.writable_session("main")
        for group, ds in datasets.items():
            existing = stored_group(session, prefix + group) is not None
            ds.vz.to_icechunk(
                session.store,
                group=prefix + group,
                **({"append_dim": "time"} if existing else {}),
            )
        _stamp_root(session, kind, layout)
        first, last = files[0].source.time, files[-1].source.time
        session.commit(f"core {kind} {prefix}{first:%Y%m%d%H}..{last:%Y%m%d%H} (virtual)")
        out[key] += len(files)
    for url, why in out["skipped"]:
        logger.warning(f"not written {url}: {why}")
    return out


def load_names(registry, url: str = f"{BASE_URL}/codes/get_core.txt") -> Dict[str, Tuple[str, str]]:
    """The long names and units of ``codes/get_core.txt`` (empty when it cannot be read)."""
    import obstore

    try:
        store, path = registry.resolve(url)
        text = with_retries(
            lambda: obstore.get(store, path).bytes().to_bytes().decode("utf-8", "replace"),
            "reading get_core.txt",
        )
    except Exception as exc:  # noqa: BLE001 - names are documentation, not data
        logger.warning(f"field names unavailable: {exc}")
        return {}
    return field_names(text)


# ---------------------------------------------------------------------------- readback


def open_group(kind: str, group: str, late: bool = False, prefix: str | None = None) -> xr.Dataset:
    """Open one group of a store lazily and anonymously; reads go to the NOAA bucket.

    Needs :mod:`~planetary_datasets.providers.virtualized.grib_refs` imported (it is, by this
    module) for the ``eccodes_grib`` codec, and ecCodes installed.
    """
    import icechunk

    container = f"{BASE_URL}/"
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(container, icechunk.http_store())
    )
    repo = icechunk.Repository.open(
        icechunk.s3_storage(
            bucket="us-west-2.opendata.source.coop",
            prefix=prefix or STORE_PREFIXES[kind],
            region="us-west-2",
            anonymous=True,
        ),
        config=config,
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {container: icechunk.Credentials.HttpAccess()}
        ),
    )
    path = f"{LATE}/{group}" if late else group
    return xr.open_zarr(repo.readonly_session("main").store, group=path, consolidated=False)


def decode_source(source: Source, registry, entries: Sequence | None = None) -> List[np.ndarray]:
    """Every message of the source file decoded directly by ecCodes, in file order.

    The file is read whole and walked by ecCodes itself, so neither the index offsets nor the
    references written are involved. When ``entries`` are given, the offset of each message
    must equal the index's.

    Raises:
        AssertionError: A message offset differs from the index entry.
    """
    import obstore

    store, path = registry.resolve(source.url)
    blob = with_retries(
        lambda: obstore.get(store, path).bytes().to_bytes(), f"reading {source.url}"
    )
    out = []
    position = 0
    while position < len(blob):
        length = struct.unpack(">Q", blob[position + 8 : position + 16])[0]
        if entries is not None:
            assert entries[len(out)].offset == position, f"{source.url}: index offset differs"
        message = blob[position : position + length]
        nj, ni = grib_refs.message_grid(message)
        out.append(grib_refs.decode_message(message, (nj, ni)))
        position += length
    if entries is not None:
        assert len(out) == len(entries), f"{source.url}: {len(out)} messages, index {len(entries)}"
    return out


def readback(
    repo,
    kind: str,
    sources: Sequence[Source],
    registry,
    names: Dict[str, Tuple[str, str]],
) -> int:
    """Check the stored times and values against the source files decoded directly.

    In ``<group>`` and ``late/<group>`` of the store the first, middle and last of the
    ``sources`` stored there are compared, every message, with the values ecCodes decodes from
    the source file. ``time`` must be unique and, in the main groups, increasing. The tolerance
    is eight float32 epsilons relative, as the stored array is float32.

    Returns:
        The number of files compared.

    Raises:
        AssertionError: on a missing time, a bad order or a differing value.
    """
    session = repo.readonly_session("main")
    _, groups, _ = stored_state(session)
    checked = 0
    for prefix in ("", f"{LATE}/"):
        datasets = {g: stored_group(session, prefix + g) for g in groups}
        datasets = {g: d for g, d in datasets.items() if d is not None}
        if not datasets:
            continue
        index = next(iter(datasets.values())).indexes["time"]
        assert index.is_unique, f"{prefix}: time repeats"
        if not prefix:
            assert index.is_monotonic_increasing, "time not increasing"
        here = [s for s in sources if s.time in index]
        if not here:
            continue
        for source in {s.time: s for s in (here[0], here[len(here) // 2], here[-1])}.values():
            entries = grib_refs.index_entries(registry, source.url, index_path=_index_path)
            want = decode_source(source, registry, entries)
            layout = make_layout(entries, names, "")
            row = index.get_loc(source.time)
            by_group = {}
            for position, slot in enumerate(layout.slots):
                by_group.setdefault(slot.group, []).append((position, slot))
            first = entries[0]
            store, path = registry.resolve(source.url)
            import obstore

            message = obstore.get_range(
                store, path, start=first.offset, length=int(first.length)
            ).to_bytes()
            lat, lon = grid_coordinates(message, grib_refs.message_grid(message), source.url)
            for group, members in by_group.items():
                ds = datasets[group].isel(time=row).load()
                levels = layout.levels[group]
                np.testing.assert_array_equal(ds.latitude.values, lat)
                np.testing.assert_array_equal(ds.longitude.values, lon)
                assert set(ds.data_vars) == {slot.array for _, slot in members}, (
                    f"{group}: arrays differ from the index"
                )
                if levels[0]:
                    np.testing.assert_array_equal(ds.level.values, [v[0] for v in levels])
                    present = {(slot.array, slot.level) for _, slot in members}
                    for name in ds.data_vars:
                        for column, level in enumerate(levels):
                            if (name, level) not in present:
                                assert np.isnan(ds[name].isel(level=column).values).all(), (
                                    f"{group}/{name} {level}: a cell absent from the index holds data"
                                )
                for position, slot in members:
                    cell = ds[slot.array]
                    if slot.level:
                        cell = cell.isel(level=levels.index(slot.level))
                        assert float(cell.level) == slot.level[0], f"{group}: level axis differs"
                    expect = want[position].astype("f4")
                    rtol = 8 * np.finfo(np.float32).eps
                    np.testing.assert_allclose(
                        cell.values,
                        expect,
                        rtol=rtol,
                        atol=0,
                        equal_nan=True,
                        err_msg=f"{source.url} {group}/{slot.array} {slot.level}",
                    )
            checked += 1
    assert checked or not sources, f"{kind}: none of the files is stored"
    return checked


# ---------------------------------------------------------------------------- run


def run(
    repo,
    kind: str,
    files: Sequence[Source],
    registry,
    batch: int = 80,
    workers: int = 4,
    pause: float | None = None,
    name: str | None = None,
    problems: List[str] | None = None,
    check: bool = True,
) -> dict:
    """Append ``files`` batch by batch under one writer claim, then read them back.

    Args:
        repo: The store's repository.
        kind: ``pgb`` or ``flx``.
        files: Sources, any order.
        registry: Registry over the bucket.
        batch: Files per commit.
        workers: Threads opening files.
        pause: First retry pause in seconds (tests).
        name: Writer name; unique per process by default.
        problems: Listing problems already found; left-out files are appended to it.
        check: Run the readback (always on for a real run).

    Returns:
        ``{"appended": n, "late": n, "skipped": [...], "checked": n, "seconds": parse seconds}``.

    Raises:
        AssertionError: when the readback disagrees with the source files.
    """
    from planetary_datasets.providers.odim.pvol import unique_writer, writer_claim

    names = load_names(registry)
    total: dict = {"appended": 0, "late": 0, "skipped": [], "checked": 0, "seconds": 0.0}
    ordered = sorted(files, key=lambda s: s.time)
    coords: dict = {}
    with writer_claim(repo, name or unique_writer(f"core-{kind}")):
        for i in range(0, len(ordered), batch):
            got = append_batch(
                repo, kind, ordered[i : i + batch], registry, names, workers, pause, coords
            )
            for key in ("appended", "late", "seconds"):
                total[key] += got[key]
            total["skipped"] += got["skipped"]
            logger.info(f"core {kind}: {i + len(ordered[i : i + batch])}/{len(ordered)} {total}")
        if check:
            total["checked"] = readback(repo, kind, ordered, registry, names)
    if problems is not None:
        problems += [f"{url}: {why}" for url, why in total["skipped"]]
    return total


def main(argv=None) -> int:
    """Append the files of ``--start``..``--end`` of each ``--kind``, then read them back.

    Returns:
        0 when everything was written and read back, 1 when anything was left out or missing.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--kind", nargs="+", choices=KINDS, default=list(KINDS))
    parser.add_argument("--start", type=pd.Timestamp, required=True, help="YYYY-MM-DD[THH]")
    parser.add_argument("--end", type=pd.Timestamp, required=True, help="inclusive, YYYY-MM-DD")
    parser.add_argument("--batch", type=int, default=80, help="files per commit")
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args(argv)
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    end = args.end + pd.Timedelta("23h59min") if args.end.hour == 0 else args.end
    registry = make_registry()
    problems: List[str] = []
    for kind in args.kind:
        files = list_files(kind, args.start, end, problems=problems)
        repo = open_virtual_repo(
            STORE_PREFIXES[kind],
            virtual_buckets=BASE_URL,
            split_size=240,
            split_dim="time",
        )
        total = run(repo, kind, files, registry, args.batch, args.workers, problems=problems)
        logger.info(f"core {kind}: done {total}")
    if problems:
        logger.error(f"{len(problems)} problem(s), e.g. {problems[0]}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
