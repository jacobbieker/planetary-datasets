"""Virtual Icechunk stores of the NOAA GEFS v12 reforecast (2000 to 2019).

``s3://noaa-gefs-retrospective/GEFSv12/reforecast`` (anonymous, us-east-1) holds the 20-year
reforecast of the Global Ensemble Forecast System v12: one run a day at 00 UTC from 2000-01-01
to 2019-12-31, five members (``c00``, ``p01``..``p04``) and, on Wednesdays, eleven
(``c00``, ``p01``..``p10``), as one GRIB2 file per variable, member and forecast range. No GRIB is
copied. Each store holds *references* to the GRIB2 messages, written by gribberish's VirtualiZarr
parser: every message is one chunk, decoded at read time by the ``gribberish`` zarr codec, so the
whole archive costs a manifest rather than the data.

Two stores, one per grid, under ``bkr/gfs/virtualized``:

* ``gefsv12_reforecast_0p25`` is the 0.25 degree grid (721 x 1440): the ``Days:1-10`` files at
  forecast hours 3 to 240, every three hours.
* ``gefsv12_reforecast_0p50`` is the 0.5 degree grid (361 x 720): ``Days:10-16`` (hours 246 to
  384) and, on Wednesdays, ``Days:10-35`` (hours 246 to 840), every six hours, plus the
  ``*_abv700mb`` pressure-level files that ``Days:1-10`` carries on this coarser grid (hours 3
  to 240, every three hours). A file is routed to a store by the grid it holds, so no store
  mixes grids.

Layout. Inside a store, variables sit in gribberish's content-independent groups, by level type
then product kind (``/isobar/instant``, ``/sfc/avg6h``, ``/hybid/instant`` ...). Each array is
``(init_time, member, step, [level], latitude, longitude)``, with ``member`` 0 for ``c00`` and
1 to 10 for ``p01`` to ``p10``. The ``member``, ``step`` and level axes are fixed; a member that
a run does not have (non-Wednesdays stop at ``p04``), a step a range does not reach, and a field
a run lacks are *missing chunks*, which read back as NaN at no cost.

Averages and accumulations of the source come as both three- and six-hour windows (0-3, 0-6,
6-9, 6-12 ...). gribberish keys a message on its window start, so a file parsed whole keeps the
six-hour window and drops the three-hour one. Each file is therefore parsed in two passes, one
over the three-hour windows (groups ``avg3h``, ``acc3h``) and one over everything else
(``avg6h``, ``acc6h``, ``instant`` ...), so every message is referenced.

Bookkeeping. The root attributes list the runs held (:data:`LEDGER_ATTR`), the runs with no
source files, the source files set aside, a ``revisions`` log of structural changes, and a
``reconciliation`` ledger per year: for every file the messages in its ``.idx`` are counted
against the references written, and each message not written is counted under a named category
(an identical duplicate of one in a higher-priority range, or an index entry repeating an
earlier message of its own file byte for byte). A batch whose counts do not balance
is not committed. Commits are batches of consecutive days, oldest first, append-only; a batch
holds one variable's manifest in memory at a time.

Source and licence: https://registry.opendata.aws/noaa-gefs-reforecast/ , "NOAA data
disseminated through NODD are open to the public and can be used as desired." Cite: Hamill, T. M.
et al., 2022: The Reanalysis-based GEFS v12 reforecast (NOAA/PSL), Mon. Wea. Rev., 150, 1-24.
"""

from __future__ import annotations

import datetime as dt
import functools
import hashlib
import random
import re
import resource
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any, Dict, Iterable, List, Sequence, Tuple

import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.common.ref_checksums import checksum_time, listing_time
from planetary_datasets.config import Config, get_config
from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

BUCKET = "noaa-gefs-retrospective"
ROOT = "GEFSv12/reforecast"
STORE_BASE = "bkr/gfs/virtualized"
LEDGER_ATTR = "ingested_runs"
ABSENT_ATTR = "absent_runs"
RECONCILIATION_ATTR = "reconciliation"
SKIPPED_ATTR = "skipped_files"
RUN_FILES_ATTR = "run_files"
PARTIAL_ATTR = "partial_runs"
SKIPPED_ARRAYS = ("skipped_files_key", "skipped_files_reason")
#: Dimension of the two sidecar arrays (without it xarray cannot open the store).
SKIPPED_DIM = "skipped_file"
#: The ``skipped_files`` attribute keeps this many example keys; the sidecar arrays hold all.
SKIPPED_EXAMPLES = 20
UNPARSED_ATTR = "unparsed_files"
REVISIONS_ATTR = "revisions"

START = pd.Timestamp("2000-01-01")
END = pd.Timestamp("2019-12-31")
#: A folder outside the 2000-2019 archive (``2020/2010070100``): not part of it, never read.
STRAY_FOLDERS = ("2020/2010070100",)
#: Control member first, so ``member`` 0 is ``c00`` and ``p01`` to ``p10`` are 1 to 10.
MEMBERS: Tuple[str, ...] = ("c00", *(f"p{i:02d}" for i in range(1, 11)))
#: Forecast ranges, in the order their messages win where two ranges hold the same one.
RANGES: Tuple[str, ...] = ("Days:10-35", "Days:10-16", "Days:1-10")
SPATIAL = ("latitude", "longitude")
#: Dimensions of a parsed variable that are not levels.
_NOT_LEVELS = ("time", "number", *SPATIAL)
#: Attributes gribberish sets per file, which would mislabel every other run of a store.
_RUN_SPECIFIC_ATTRS = ("reference_date", "forecast_date", "forecast_end_date")
#: NCEP local parameters gribberish reports by number: the names the source files give them.
#: Files known not to parse (path suffixes); set aside and listed in the store attributes.
KNOWN_UNPARSEABLE: Tuple[str, ...] = ()
RENAMES = {"var0_5_192": "dlwrf", "var0_5_193": "ulwrf"}

CITATION = (
    "Hamill, T. M., et al., 2022: The Reanalysis-based Global Ensemble Forecast System (GEFS) "
    "v12 reforecast. NOAA Open Data Dissemination Program, "
    "https://registry.opendata.aws/noaa-gefs-reforecast/."
)
LICENSE = (
    "NOAA data disseminated through the NOAA Open Data Dissemination (NODD) program are open to "
    "the public and can be used as desired (AWS Open Data registry, noaa-gefs-reforecast)."
)
ROOT_ATTRS = {
    "source": f"NOAA GEFS v12 reforecast, s3://{BUCKET}/{ROOT}",
    "source_url": "https://registry.opendata.aws/noaa-gefs-reforecast/",
    "license": LICENSE,
    "attribution": CITATION,
    "excluded": "stray folder 2020/2010070100 (outside 2000-01-01..2019-12-31)",
    "levels": (
        "depth_bls is the top of each soil layer in m (0 = 0-0.1 m, 0.1 = 0.1-0.4 m, "
        "0.4 = 0.4-1 m, 1 = 1-2 m); isentropic is potential temperature in K"
    ),
    "windows": "three-hour (avg3h, acc3h) and six-hour (avg6h, acc6h) windows are both referenced",
}


#: How ``init_time`` is stored in every batch: fixed, so appends never disagree on units, and
#: with an explicit missing value instead of xarray's default choice.
INIT_TIME_ENCODING = {
    "units": "seconds since 1970-01-01 00:00:00",
    "calendar": "proleptic_gregorian",
    "dtype": "int64",
    "_FillValue": int(np.iinfo(np.int64).min),
}


@dataclass(frozen=True)
class GefsProduct:
    """One store: a grid and the forecast steps (hours) its arrays carry."""

    name: str
    grid: Tuple[int, int]  # (latitude, longitude) points
    steps: Tuple[int, ...]
    #: Manifest rows per split along ``init_time``: one batch of runs.
    split_size: int = 16

    @property
    def store_prefix(self) -> str:
        return f"{STORE_BASE}/gefsv12_reforecast_{self.name}.icechunk"


_THREE_HOURLY = tuple(range(3, 241, 3))
PRODUCTS: Dict[str, GefsProduct] = {
    "0p25": GefsProduct("0p25", (721, 1440), _THREE_HOURLY),
    "0p50": GefsProduct("0p50", (361, 720), _THREE_HOURLY + tuple(range(246, 841, 6))),
}


class SchemaDrift(RuntimeError):
    """A run holds levels a stored variable has no slot for."""


class LateFilesError(RuntimeError):
    """A run already stored (or recorded as absent) now lists different files."""


class PartialRunError(RuntimeError):
    """A run's files look half-published; nothing is written for it."""


class ListingChangedError(RuntimeError):
    """A run's files changed between two listings of one batch; rerun the batch."""


class ReconciliationError(RuntimeError):
    """Messages of the source files are unaccounted for: nothing is committed."""


# ---------------------------------------------------------------------------- listing


USER_AGENT = "planetary-datasets (gefsv12-reforecast)"
_RETRYABLE_STATUS = re.compile(r"\b(429|500|502|503|504)\b")
_RETRYABLE_TEXT = (
    "slowdown",
    "throttl",
    "timed out",
    "timeout",
    "connection reset",
    "connection closed",
    "connection error",
    "temporarily unavailable",
    "service unavailable",
)


def _retryable(exc: BaseException) -> bool:
    """Whether an S3 error is worth another try: throttling, 5xx and timeouts; never a 404."""
    if isinstance(exc, FileNotFoundError):
        return False
    text = str(exc).lower()
    if "404" in text or "not found" in text or "nosuchkey" in text:
        return False
    if isinstance(exc, (TimeoutError, ConnectionError)):
        return True
    return bool(_RETRYABLE_STATUS.search(text)) or any(t in text for t in _RETRYABLE_TEXT)


def retry_call(fn, *args, attempts: int = 6, base: float = 0.5, cap: float = 30.0, **kwargs):
    """Call ``fn``, retrying 429, 5xx and timeouts with bounded full-jitter backoff.

    The wait before try ``n`` is uniform on ``[0, min(cap, base * 2**n)]``. A 404 and any other
    error are raised at once. ``time.sleep`` and ``random.random`` are looked up at call time,
    so tests can replace them.
    """
    for attempt in range(attempts):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:  # noqa: BLE001 - re-raised unless retryable
            if attempt == attempts - 1 or not _retryable(exc):
                raise
            wait = random.random() * min(cap, base * 2**attempt)
            logger.warning(
                f"gefs: retrying after {type(exc).__name__}: {str(exc)[:120]} ({wait:.1f}s)"
            )
            time.sleep(wait)


def listing_fs():
    """An anonymous S3 filesystem that keeps no directory listings (see ``noaa_nests``)."""
    import fsspec

    return fsspec.filesystem(
        "s3",
        anon=True,
        use_listings_cache=False,
        config_kwargs={"user_agent_extra": USER_AGENT, "retries": {"max_attempts": 1}},
    )


@dataclass(frozen=True)
class SourceFile:
    """One GRIB file of a run."""

    member: int
    forecast_range: str
    token: str  # ``tmp_pres_abv700mb``
    url: str


def grid_of(file: SourceFile) -> str:
    """The product whose grid a file is on.

    Only ``Days:1-10`` is 0.25 degree, and not its ``*_abv700mb`` pressure-level files, which
    are on the 0.5 degree grid.
    """
    fine = file.forecast_range == "Days:1-10" and not file.token.endswith("_abv700mb")
    return "0p25" if fine else "0p50"


def cycle_folder(date: pd.Timestamp) -> str:
    return f"{BUCKET}/{ROOT}/{date:%Y}/{date:%Y%m%d}00"


@dataclass
class RunListing:
    """Everything listed under one run's folder."""

    files: List[SourceFile] = field(default_factory=list)
    #: ``(key, reason)`` of every key that is not a referenced GRIB file or its index.
    outside: List[Tuple[str, str]] = field(default_factory=list)
    keys: List[str] = field(default_factory=list)
    #: The last-modified time of every referenced GRIB file, as listed.
    modified: List[dt.datetime] = field(default_factory=list)
    #: Zero-byte GRIB objects, not referenced, with their listed last-modified time (ISO).
    empty: List[Tuple[SourceFile, str]] = field(default_factory=list)

    @property
    def digest(self) -> str:
        """A short hash of every key listed: a file published later changes it."""
        return hashlib.sha1("\n".join(sorted(self.keys)).encode()).hexdigest()[:12]


def list_run(date: pd.Timestamp, fs=None) -> RunListing:
    """The files under the run at ``date`` (00 UTC), referenced ones highest priority first."""
    fs = fs or listing_fs()
    listing = RunListing()
    try:
        found = retry_call(fs.find, cycle_folder(date), detail=True)
    except FileNotFoundError:
        return listing
    keys = list(found)
    listing.keys = keys
    names = set(keys)
    for key in keys:
        if key.endswith(".idx"):
            if key.removesuffix(".idx") not in names:
                listing.outside.append((key, "idx_without_grib2"))
            continue
        if not key.endswith(".grib2"):
            listing.outside.append((key, "not_grib2"))
            continue
        parts = key.split("/")
        member, forecast_range, name = parts[-3], parts[-2], parts[-1]
        if member not in MEMBERS:
            listing.outside.append((key, "unknown_member"))
            continue
        if forecast_range not in RANGES:
            listing.outside.append((key, "unknown_range"))
            continue
        suffix = f"_{date:%Y%m%d}00_{member}.grib2"
        token = name.removesuffix(suffix)
        if token == name or not token:
            listing.outside.append((key, "name_not_this_run"))
            continue
        file = SourceFile(MEMBERS.index(member), forecast_range, token, f"s3://{key}")
        if found[key].get("size") == 0:
            stamp = found[key].get("LastModified")
            listing.empty.append((file, stamp.isoformat() if stamp else ""))
            listing.outside.append((key, "empty_file"))
            continue
        listing.files.append(file)
        if found[key].get("LastModified"):
            listing.modified.append(found[key]["LastModified"])
    listing.files.sort(key=lambda f: (RANGES.index(f.forecast_range), f.member, f.token))
    return listing


def list_cycle(date: pd.Timestamp, fs=None, outside: List[str] | None = None) -> List[SourceFile]:
    """The referenced GRIB files of the run at ``date``.

    Args:
        date: The run.
        fs: Filesystem to list with.
        outside: If given, receives the keys of the other files (see :func:`list_run`).
    """
    listing = list_run(date, fs)
    if outside is not None:
        outside.extend(key for key, _ in listing.outside)
    return listing.files


def partial_reason(date: pd.Timestamp, files: Sequence[SourceFile]) -> str | None:
    """Why the listed files cannot be a whole run, or None if they can.

    A run has eleven members on a Wednesday and five otherwise, and every member has the same
    files in its two main ranges (``Days:1-10`` and ``Days:10-35`` on a Wednesday, else
    ``Days:10-16``). A cycle still being published fails this.
    """
    if not files:
        return None
    wanted = 11 if date.weekday() == 2 else 5
    members = {f.member for f in files}
    if members != set(range(wanted)):
        return f"members {sorted(members)}, expected {wanted}"
    main = ("Days:1-10", "Days:10-35" if date.weekday() == 2 else "Days:10-16")
    for forecast_range in main:
        tokens = {
            m: {f.token for f in files if f.member == m and f.forecast_range == forecast_range}
            for m in members
        }
        union = set().union(*tokens.values())
        short = {m: len(union - t) for m, t in tokens.items() if union - t}
        if short:
            return f"{forecast_range}: members lack files {short}"
        if not union:
            return f"{forecast_range}: no files"
    return None


EMPTY_REASON = "zero-byte source object"


def run_gaps(date: pd.Timestamp, listing: RunListing) -> dict | None:
    """The ``partial_runs`` entry of a listed run, or None if it is whole.

    A zero-byte object counts as present when judging whether the run is half-published (it
    was published, and holds no data), and is listed under ``missing`` with
    :data:`EMPTY_REASON` and its last-modified time; its messages read as NaN.
    """
    whole = listing.files + [f for f, _ in listing.empty]
    reason = partial_reason(date, whole) if whole else None
    if not reason and not listing.empty:
        return None
    missing = missing_files(date, whole) if reason else []
    missing += [
        {
            "member": f.member,
            "range": f.forecast_range,
            "file": f.token,
            "reason": EMPTY_REASON,
            "last_modified": stamp,
        }
        for f, stamp in listing.empty
    ]
    accepted = ["date listed in accept_partial"] if reason else []
    if listing.empty:
        accepted.append("zero-byte objects carry no data")
    return {"reason": reason or EMPTY_REASON, "missing": missing, "accepted": "; ".join(accepted)}


def missing_files(date: pd.Timestamp, files: Sequence[SourceFile]) -> List[dict]:
    """What a partial run lacks: ``{"member", "range", "file"}`` per absent file.

    A member lacks a file of a main range when another member of the run has it there; a
    member with no files lacks every file of the range. A range no member has any file of is
    one entry per member with ``file`` None.
    """
    wanted = 11 if date.weekday() == 2 else 5
    main = ("Days:1-10", "Days:10-35" if date.weekday() == 2 else "Days:10-16")
    out = []
    for forecast_range in main:
        union = {f.token for f in files if f.forecast_range == forecast_range}
        if not union:
            out += [{"member": m, "range": forecast_range, "file": None} for m in range(wanted)]
            continue
        for member in range(wanted):
            have = {
                f.token for f in files if f.member == member and f.forecast_range == forecast_range
            }
            out += [
                {"member": member, "range": forecast_range, "file": token}
                for token in sorted(union - have)
            ]
    return out


def _accepted(accept_partial: Iterable) -> set:
    """The ISO dates of ``accept_partial``: partial runs may be written only on these."""
    if isinstance(accept_partial, (bool, str)):
        raise TypeError("accept_partial takes the dates whose partial runs may be written")
    return {pd.Timestamp(d).date().isoformat() for d in accept_partial}


# ---------------------------------------------------------------------------- parsing

_WINDOW = re.compile(r"(\d+)-(\d+) hour")


def window_hours(entry) -> int | None:
    """Length in hours of the averaging or accumulation window of an ``.idx`` entry, if any."""
    match = _WINDOW.match(getattr(entry, "forecast_time", None) or "")
    return int(match[2]) - int(match[1]) if match else None


_ISENTROPIC = re.compile(r"^(\d+(?:\.\d+)?) K isentropic level")
_TOP_SOIL_LAYER = re.compile(r"^0-[\d.]+ m below ground")


def classify(entry) -> tuple[str, tuple | None]:
    """The pass an ``.idx`` entry is parsed in: ``(window class, level override)``.

    gribberish keys a message on the start of its window, so the 0-3 h and 0-6 h windows of
    one file collide and one is dropped; parsed apart, both stay. It also loses two kinds of
    level: an isentropic level is not a dimension, so the three levels of a variable collapse
    into one, and the soil layer whose top is 0.0 m is dropped from the ``depth_bls`` axis.
    Each of these is parsed on its own and given its level here: ``(dimension, value)``.
    """
    window = "three_hour_windows" if window_hours(entry) == 3 else "other"
    level = getattr(entry, "level", None) or ""
    if match := _ISENTROPIC.match(level):
        return window, ("isentropic", float(match[1]))
    if _TOP_SOIL_LAYER.match(level):
        return window, ("depth_bls", 0.0)
    return window, None


@functools.cache
def _pass_parser():
    """The gribberish parser restricted to the ``.idx`` entries a pass keeps."""
    from gribberish.virtualizarr import GribberishParser

    class PassParser(GribberishParser):
        """Parse only the entries ``keep`` accepts, counting those the index lists."""

        def __init__(self, keep, **kwargs):
            super().__init__(**kwargs)
            self.keep = keep
            self.indexed = 0

        def _parse_via_index(self, store, path, entries):
            self.indexed = len(entries)
            kept = [e for e in entries if self.keep(e.offset)]
            if not kept:
                raise ValueError("a pass selected no message")
            return super()._parse_via_index(store, path, kept)

    return PassParser


def _registry():
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import S3Store

    store = S3Store(
        BUCKET,
        region="us-east-1",
        skip_signature=True,
        client_options={"user_agent": USER_AGENT},
        retry_config={
            "max_retries": 5,
            "backoff": {
                "init_backoff": timedelta(seconds=0.5),
                "max_backoff": timedelta(seconds=30),
                "base": 2,
            },
            "retry_timeout": timedelta(minutes=3),
        },
    )
    return ObjectStoreRegistry({f"s3://{BUCKET}": store})


@dataclass
class Parsed:
    """One file parsed: its groups, the messages its index lists and the empty nodes."""

    #: ``(group path, level override)`` -> dataset.
    groups: Dict[Tuple[str, tuple | None], xr.Dataset]
    indexed: int
    empty_nodes: int = 0
    #: Index entries that repeat an earlier message of the file byte for byte, not parsed.
    duplicates: int = 0


def _index_entries(registry, url: str):
    """The ``.idx`` entries of a file (FileNotFoundError without one)."""
    import obstore
    from gribberish import parse_grib_index

    store, path = registry.resolve(url)
    text = retry_call(lambda: obstore.get(store, f"{path}.idx").bytes().to_bytes()).decode()
    size = retry_call(lambda: obstore.head(store, path)["size"])
    return parse_grib_index(text, file_size=size)


def _same_in_file(registry, url: str, first, second) -> bool:
    """Whether two index entries of one file hold identical bytes."""
    import obstore

    if first.length is None or first.length != second.length:
        return False
    store, path = registry.resolve(url)
    a, b = (
        retry_call(
            lambda e=e: obstore.get_range(store, path, start=e.offset, length=e.length).to_bytes()
        )
        for e in (first, second)
    )
    return a == b


def _parse(url: str, registry) -> Parsed:
    """One file's groups as virtual datasets, every indexed message in some group.

    Raises:
        FileNotFoundError: No ``.idx`` beside the file.
        ValueError: The file or its index cannot be parsed.
    """
    import virtualizarr as vz

    entries = _index_entries(registry, url)
    if any(e.submessage is not None for e in entries):
        raise ValueError(f"{url}: submessages are not supported")
    passes: Dict[tuple, set] = {}
    first: Dict[tuple, Any] = {}
    duplicates = 0
    for entry in entries:
        key = (entry.var, entry.level, entry.forecast_time, tuple(entry.extra or ()))
        earlier = first.setdefault(key, entry)
        if earlier is not entry and _same_in_file(registry, url, earlier, entry):
            duplicates += 1
            continue
        passes.setdefault(classify(entry), set()).add(entry.offset)
    groups: Dict[Tuple[str, tuple | None], xr.Dataset] = {}
    empty = 0
    for (window, override), offsets in sorted(passes.items(), key=str):
        parser = _pass_parser()(
            offsets.__contains__, use_index=".idx", accumulate_dims=True, north_up=True
        )
        tree = vz.open_virtual_datatree(url, registry=registry, parser=parser)
        for node in tree.subtree:
            if not node.ds.data_vars:
                empty += 1
                continue
            if (node.path, override) in groups:
                raise ValueError(f"{url}: group {node.path} appears in two passes")
            groups[(node.path, override)] = node.to_dataset(inherit=False)
    return Parsed(groups, len(entries), empty, duplicates)


@dataclass
class _Piece:
    """The messages of one variable of one file, on the file's own (step, level...) grid."""

    steps: np.ndarray  # forecast hours, one per leading index
    levels: List[np.ndarray]  # level values per level dimension
    present: np.ndarray  # True where the file holds the message
    offsets: np.ndarray
    lengths: np.ndarray
    url: str = ""
    forecast_range: str = ""


@dataclass
class _Var:
    """One variable assembled across the files of a batch."""

    level_dims: Tuple[str, ...]
    attrs: dict
    spatial: Tuple[int, int]
    tokens: set = field(default_factory=set)
    levels: Dict[str, np.ndarray] = field(default_factory=dict)
    #: ((day, member), piece) in priority order.
    pieces: List[Tuple[Tuple[int, int], _Piece]] = field(default_factory=list)


def _field_attrs(attrs: dict) -> dict:
    return {k: v for k, v in attrs.items() if k not in _RUN_SPECIFIC_ATTRS}


def _extract(ds: xr.Dataset, init: pd.Timestamp, file: SourceFile, override: tuple | None = None):
    """The variables of one parsed group as ``name -> (attrs, level_dims, piece, spatial)``."""
    valid = pd.DatetimeIndex(ds["time"].values)
    steps = ((valid - init) / pd.Timedelta(hours=1)).astype(int).to_numpy()
    out = {}
    for name, da in ds.data_vars.items():
        manifest = da.data.manifest
        grid = np.asarray(manifest._paths).shape
        keep = [i for i, d in enumerate(da.dims) if d not in ("number", *SPATIAL)]
        if da.dims[0] != "time":
            raise ValueError(f"{name}: leading dimension is {da.dims[0]!r}, not time")
        squeeze = tuple(i for i in range(len(grid)) if i not in keep)

        def flat(a):
            return np.asarray(a).reshape(grid).squeeze(axis=squeeze)

        level_dims = tuple(da.dims[i] for i in keep[1:])
        levels = [np.asarray(ds[d].values) for d in level_dims]
        arrays = [flat(manifest._paths) != "", flat(manifest._offsets), flat(manifest._lengths)]
        if override is not None:
            dim, value = override
            if dim in level_dims:  # a lone preserved level: replaced by the one the index names
                axis = level_dims.index(dim)
                arrays = [a.squeeze(axis=axis + 1) for a in arrays]
                level_dims = level_dims[:axis] + level_dims[axis + 1 :]
                levels = levels[:axis] + levels[axis + 1 :]
            arrays = [a[..., None] for a in arrays]
            level_dims, levels = (*level_dims, dim), [*levels, np.array([value])]
        piece = _Piece(
            steps=steps,
            levels=levels,
            present=arrays[0],
            offsets=arrays[1],
            lengths=arrays[2],
            url=file.url,
            forecast_range=file.forecast_range,
        )
        spatial = tuple(int(da.sizes[d]) for d in SPATIAL)
        out[RENAMES.get(str(name), str(name))] = (dict(da.attrs), level_dims, piece, spatial)
    return out


@dataclass
class _FileResult:
    """A file parsed into pieces, or why it was not."""

    day: pd.Timestamp
    file: SourceFile
    error: str | None = None
    indexed: int = 0
    parsed: int = 0
    duplicates: int = 0
    empty_nodes: int = 0
    coords: Dict[str, xr.Dataset] = field(default_factory=dict)
    pieces: Dict[Tuple[str, str], List[tuple]] = field(default_factory=dict)


def _file_pieces(file: SourceFile, init: pd.Timestamp, registry) -> _FileResult:
    """Parse ``file`` into pieces; a failure is returned, not raised."""
    result = _FileResult(init, file)
    try:
        parsed = retry_call(_parse, file.url, registry)
    except (FileNotFoundError, ValueError) as exc:
        result.error = f"{type(exc).__name__}: {exc}"[:200]
        return result
    result.indexed, result.empty_nodes = parsed.indexed, parsed.empty_nodes
    result.duplicates = parsed.duplicates
    for (group, override), ds in parsed.groups.items():
        keep = [c for c in ds.coords if set(ds[c].dims) <= set(SPATIAL)]
        result.coords[group] = ds[keep].reset_coords()
        for name, item in _extract(ds, init, file, override).items():
            result.pieces.setdefault((group, name), []).append(item)
            result.parsed += int(item[2].present.sum())
    return result


# ---------------------------------------------------------------------------- schema


@dataclass
class _Schema:
    """What a store holds: per variable its level dimensions, attributes and grid."""

    arrays: Dict[Tuple[str, str], dict]
    levels: Dict[Tuple[str, str], np.ndarray]  # (group, level dim) -> values


def _read_schema(repo) -> _Schema | None:
    """The schema of the store in ``repo``, or None while it is empty."""
    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except Exception:  # noqa: BLE001 - nothing committed yet
        return None
    arrays, levels = {}, {}

    def walk(group, path):
        for name, array in group.arrays():
            dims = tuple(array.metadata.dimension_names or ())
            if dims[:3] == ("init_time", "member", "step"):
                arrays[(path, name)] = {
                    "level_dims": dims[3:-2],
                    "attrs": dict(array.attrs),
                    "spatial": tuple(array.shape[-2:]),
                }
            elif len(dims) == 1 and dims[0] == name and name not in ("init_time", "member", "step"):
                if name not in SPATIAL:
                    levels[(path, name)] = np.asarray(array[:])
        for name, sub in group.groups():
            walk(sub, f"{path.rstrip('/')}/{name}")

    walk(root, "/")
    return _Schema(arrays=arrays, levels=levels) if arrays else None


# ---------------------------------------------------------------------------- manifests


def _codecs(name: str) -> List[dict]:
    """The codec pipeline of a message chunk: gribberish's zarr codec, by its registered name.

    Written out rather than imported from gribberish's private ``_gribberish_codecs``; a test
    keeps the two equal.
    """
    native = {new: old for old, new in RENAMES.items()}.get(name, name)
    return [{"name": "gribberish", "configuration": {"var": native, "north_up": True}}]


def _same_bytes(first: tuple, second: tuple) -> bool:
    """Whether two ``(url, offset, length)`` byte ranges hold identical bytes."""
    if first[2] != second[2]:
        return False
    fs = listing_fs()
    a, b = (retry_call(fs.cat_file, u, start=o, end=o + n) for u, o, n in (first, second))
    return a == b


@dataclass
class _Built:
    """A variable's manifest and what became of its messages."""

    array: Any
    placed: int = 0
    identical: int = 0
    #: ``(day, member, step, level values, url, offset, length, range)`` of messages that
    #: differ from the one already placed in their cell.
    conflicts: List[tuple] = field(default_factory=list)


def _build(
    name: str,
    var: _Var,
    product: GefsProduct,
    axes: List[np.ndarray],
    days: int,
    day_offset: int = 0,
    same=_same_bytes,
) -> _Built:
    """``(days, member, step, levels..., lat, lon)``: every message where it belongs.

    The first piece to claim a cell keeps it. A later message for the same cell is verified to
    be byte-identical to it (counted, then dropped); one that differs is returned in
    ``conflicts`` so the caller keeps it under another name.
    """
    from virtualizarr.manifests import ChunkManifest, ManifestArray
    from virtualizarr.manifests.utils import create_v3_array_metadata

    sizes = [len(a) for a in axes]
    grid = (days, len(MEMBERS), len(product.steps), *sizes)
    owner = np.full(grid, -1, dtype=np.int32)
    offsets = np.zeros(grid, dtype=np.uint64)
    lengths = np.zeros(grid, dtype=np.uint64)
    urls: List[str] = []
    url_id: Dict[str, int] = {}
    step_index = {s: i for i, s in enumerate(product.steps)}
    built = _Built(array=None)
    for (day, member), piece in var.pieces:
        day += day_offset
        wanted = [step_index.get(int(s), -1) for s in piece.steps]
        if min(wanted) < 0:
            raise SchemaDrift(f"{name}: step outside the store's axis: {piece.steps.tolist()}")
        index = [np.asarray(wanted)]
        for axis, values in zip(axes, piece.levels):
            at = np.clip(np.searchsorted(axis, values), 0, len(axis) - 1)
            if not np.array_equal(axis[at], values):
                raise SchemaDrift(f"{name}: levels {values.tolist()} outside {axis.tolist()}")
            index.append(at)
        ix = np.ix_(*index)
        cell = (day, member)
        held = owner[cell][ix]
        take = (held < 0) & piece.present
        clash = (held >= 0) & piece.present
        uid = url_id.setdefault(piece.url, len(url_id))
        if uid == len(urls):
            urls.append(piece.url)
        for target, source in ((owner[cell], uid), (offsets[cell], piece.offsets)):
            current = target[ix]
            current[take] = source if np.isscalar(source) else source[take]
            target[ix] = current
        current = lengths[cell][ix]
        current[take] = piece.lengths[take]
        lengths[cell][ix] = current
        built.placed += int(take.sum())
        for pos in np.argwhere(clash):
            pos = tuple(int(p) for p in pos)
            where = tuple(int(index[k][p]) for k, p in enumerate(pos))
            old = (urls[owner[cell][where]], int(offsets[cell][where]), int(lengths[cell][where]))
            new = (piece.url, int(piece.offsets[pos]), int(piece.lengths[pos]))
            if same(old, new):
                built.identical += 1
            else:
                levels = tuple(piece.levels[k][p].item() for k, p in enumerate(pos[1:]))
                built.conflicts.append(
                    (day - day_offset, member, int(piece.steps[pos[0]]), levels, *new)
                    + (piece.forecast_range,)
                )
    table = np.array([*urls, ""], dtype=np.dtypes.StringDType())
    paths = table[owner][..., None, None]
    shape = (days, len(MEMBERS), len(product.steps), *sizes, *var.spatial)
    metadata = create_v3_array_metadata(
        shape=shape,
        data_type=np.dtype("float64"),
        chunk_shape=(1, 1, 1, *([1] * len(sizes)), *var.spatial),
        fill_value=float("nan"),
        codecs=_codecs(name),
        attributes=_field_attrs(var.attrs),
        dimension_names=("init_time", "member", "step", *var.level_dims, *SPATIAL),
    )
    manifest = ChunkManifest.from_arrays(
        paths=paths, offsets=offsets[..., None, None], lengths=lengths[..., None, None]
    )
    built.array = ManifestArray(metadata=metadata, chunkmanifest=manifest)
    return built


def _manifest_array(name, var, product, axes, days):
    """The manifest array of ``var`` (see :func:`_build`)."""
    return _build(name, var, product, axes, days).array


def _slug(forecast_range: str) -> str:
    return forecast_range.replace("Days:", "days").replace("-", "_")


def _conflict_var(var: _Var, conflicts: List[tuple]) -> _Var:
    """The messages that differ from a higher-priority copy, as a variable of their own."""
    alt = _Var(var.level_dims, {**var.attrs, "duplicate_of": "see variable name"}, var.spatial)
    for day, member, step, levels, url, offset, length, forecast_range in conflicts:
        piece = _Piece(
            steps=np.array([step]),
            levels=[np.array([v]) for v in levels],
            present=np.ones((1,) * (1 + len(levels)), dtype=bool),
            offsets=np.full((1,) * (1 + len(levels)), offset, dtype=np.uint64),
            lengths=np.full((1,) * (1 + len(levels)), length, dtype=np.uint64),
            url=url,
            forecast_range=forecast_range,
        )
        alt.pieces.append(((day, member), piece))
    return alt


def _revision(change: str, before: str | None) -> dict:
    return {
        "date": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d"),
        "snapshot_before": before,
        "change": change,
    }


def peak_rss_mb() -> float:
    """Peak resident memory of this process so far, in megabytes."""
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak / (1024 * 1024) if sys.platform == "darwin" else peak / 1024


def _year_batches(days: Sequence[pd.Timestamp], size: int) -> Iterable[List[pd.Timestamp]]:
    """Consecutive batches of at most ``size`` days that never straddle a year."""
    batch: List[pd.Timestamp] = []
    for day in days:
        if batch and (len(batch) == size or day.year != batch[0].year):
            yield batch
            batch = []
        batch.append(day)
    if batch:
        yield batch


@dataclass
class _Gaps:
    """What a batch learned about its runs besides their references."""

    absent: List[pd.Timestamp] = field(default_factory=list)
    #: ``(key, reason)`` of files not referenced.
    skipped: List[Tuple[str, str]] = field(default_factory=list)
    run_files: Dict[str, dict] = field(default_factory=dict)
    partial: Dict[str, str] = field(default_factory=dict)
    #: When the batch's runs were listed (UTC, rounded up to the second): stored as every
    #: reference's checksum, so a source object modified after its listing fails to read.
    listed_at: dt.datetime | None = None


def _note_skipped(root, entries: Sequence[Tuple[str, str]]) -> None:
    """Add skipped files: all of them to the sidecar arrays, a bounded summary to the attrs."""
    if not entries and SKIPPED_ARRAYS[0] not in root:
        return
    key_name, reason_name = SKIPPED_ARRAYS
    if key_name not in root:
        for name in SKIPPED_ARRAYS:
            root.create_array(
                name, shape=(0,), chunks=(4096,), dtype=str, dimension_names=(SKIPPED_DIM,)
            )
    held = set(zip(root[key_name][:].tolist(), root[reason_name][:].tolist()))
    fresh = sorted({(k.removeprefix(f"{BUCKET}/{ROOT}/"), r) for k, r in entries} - held)
    if fresh:
        size = root[key_name].shape[0]
        for name, column in zip(SKIPPED_ARRAYS, zip(*fresh)):
            root[name].resize((size + len(fresh),))
            root[name][size:] = np.array(column, dtype=object)
    held |= set(fresh)
    reasons = Counter(r for _, r in held)
    root.attrs[SKIPPED_ATTR] = {
        "count": len(held),
        "by_reason": dict(sorted(reasons.items())),
        "examples": sorted(k for k, _ in held)[:SKIPPED_EXAMPLES],
        "sidecar": list(SKIPPED_ARRAYS),
    }


class GefsReforecastProvider:
    """Reference runs of the GEFS v12 reforecast into one grid's virtual store."""

    append_dim = "init_time"

    def __init__(
        self,
        product: GefsProduct | str,
        config: Config | None = None,
        parse_workers: int = 4,
        members: Sequence[int] | None = None,
    ):
        """Set up a provider for one store.

        Args:
            product: A :data:`PRODUCTS` key or product.
            config: Store location override; defaults to the process-wide one.
            parse_workers: Files parsed at once (each is a handful of range requests).
            members: Restrict to these member indexes (smoke tests only; a production store
                holds all of them).
        """
        self.product = PRODUCTS[product] if isinstance(product, str) else product
        self.name = f"gefsv12_reforecast_{self.product.name}"
        self.parse_workers = parse_workers
        self.members = None if members is None else set(members)
        self._config = config
        self._repo = None

    @property
    def config(self) -> Config:
        """The configuration stores are resolved against."""
        return self._config if self._config is not None else get_config()

    @property
    def store_path(self) -> str:
        """Where this product's store lives."""
        return self.config.store_path(self.product.store_prefix)

    def repo(self):
        """The open (created on first use) repository of the store."""
        if self._repo is None:
            self._repo = open_virtual_repo(
                self.product.store_prefix,
                virtual_buckets=f"s3://{BUCKET}",
                split_dim=self.append_dim,
                split_size=self.product.split_size,
                config=self.config,
            )
        return self._repo

    def _root_attrs(self) -> dict:
        try:
            root = zarr.open_group(self.repo().readonly_session("main").store, mode="r")
        except Exception:  # noqa: BLE001 - created but nothing committed
            return {}
        return dict(root.attrs)

    def ledger(self) -> set[str]:
        """The ISO dates of the runs this store holds."""
        return set(self._root_attrs().get(LEDGER_ATTR, []))

    def missing_days(self, desired: Iterable[pd.Timestamp]) -> List[pd.Timestamp]:
        """Days in ``desired`` neither stored nor already known to have no source files."""
        attrs = self._root_attrs()
        done = set(attrs.get(LEDGER_ATTR, [])) | set(attrs.get(ABSENT_ATTR, []))
        return [pd.Timestamp(d) for d in desired if pd.Timestamp(d).date().isoformat() not in done]

    # ------------------------------------------------------------------ one batch

    def run_range(
        self,
        days: Sequence[pd.Timestamp],
        batch_days: int | None = None,
        accept_partial: Iterable = (),
    ) -> int:
        """Reference ``days`` (ascending) in commits of ``batch_days`` runs; returns commits.

        ``accept_partial`` lists the dates whose partial runs may be written (see
        :meth:`run_batch`).
        """
        pending = self.missing_days(days)
        commits = 0
        for batch in _year_batches(pending, batch_days or self.product.split_size):
            commits += int(self.run_batch(batch, accept_partial))
        return commits

    def audit_runs(self, days: Iterable[pd.Timestamp]) -> None:
        """Raise if a run already stored, or recorded as having no files, lists other files now.

        Every run's file listing is hashed into the ``run_files`` attribute when it is
        written; a file published afterwards changes the hash. Nothing is changed here: the
        late files would need their own, time-sorted commit, which is a decision for a person.
        """
        recorded = self._root_attrs().get(RUN_FILES_ATTR, {})
        fs, late = listing_fs(), []
        for day in days:
            known = recorded.get(pd.Timestamp(day).date().isoformat())
            if known is None:
                continue
            listing = list_run(pd.Timestamp(day), fs)
            if listing.digest != known["sha"]:
                late.append(f"{day:%Y-%m-%d}: {known['n']} files then, {len(listing.files)} now")
        if late:
            raise LateFilesError(f"{self.name}: runs changed since they were written: {late[:20]}")

    def run_year(
        self, year: int, verify: bool = True, samples: int = 4, accept_partial: Iterable = ()
    ) -> int:
        """Reference one year and, unless ``verify`` is off, check it back.

        Runs of the year already written are first checked for files published since. The
        check afterwards is a sampled readback of every array against ecCodes plus the full
        count reconciliation (see ``gefsv12_reforecast_check.verify_year``); it raises on a
        mismatch.
        """
        days = pd.date_range(f"{year}-01-01", f"{year}-12-31")
        self.audit_runs(days)
        commits = self.run_range(days, accept_partial=accept_partial)
        if verify:
            from planetary_datasets.providers.virtualized.gefsv12_reforecast_check import (
                verify_year,
            )

            verify_year(self.repo(), year, samples=samples)
        return commits

    def run_batch(self, days: Sequence[pd.Timestamp], accept_partial: Iterable = ()) -> bool:
        """One commit for ascending ``days`` of one year. False when nothing was referenced.

        A partial run (see :func:`partial_reason`) is written only when its date is in
        ``accept_partial``, dates a person has checked are permanently partial. It is listed
        again just before it is read; if its files changed in between (a file published
        since), nothing is written and :class:`ListingChangedError` asks for a rerun, which
        lists the new file first and so references it under a checksum time before it was
        listed. What a written partial run lacks (:func:`missing_files`) and why are recorded
        under the date in the ``partial_runs`` attribute. Missing members read as NaN.

        Raises:
            ValueError: ``days`` are not strictly ascending, or leave the archive or the year.
            TypeError: ``accept_partial`` is not a collection of dates.
            ListingChangedError: an accepted partial run's files changed between listings.
            PartialRunError: a run looks half-published and its date is not accepted.
            ReconciliationError: messages of the files are not all accounted for.
        """
        days = [pd.Timestamp(d).normalize() for d in days]
        if days != sorted(set(days)):
            raise ValueError(f"{self.name}: days must be strictly ascending and unique")
        if any(not (START <= d <= END) for d in days):
            raise ValueError(f"{self.name}: runs outside {START.date()}..{END.date()}")
        if len({d.year for d in days}) != 1:
            raise ValueError(f"{self.name}: a batch must lie within one year")
        ledger = self.ledger()
        if ledger and min(d.date().isoformat() for d in days) <= max(ledger):
            raise RuntimeError(f"{self.name}: batch starts before the newest stored run")
        fs, registry = listing_fs(), _registry()
        counts: Counter = Counter()
        stamp = listing_time()  # just before listing; raised below to the newest file listed
        accepted = _accepted(accept_partial)
        listings = {d: list_run(d, fs) for d in days}
        for d in days:
            whole = listings[d].files + [f for f, _ in listings[d].empty]
            if whole and (reason := partial_reason(d, whole)):
                if d.date().isoformat() not in accepted:
                    raise PartialRunError(
                        f"{self.name}: {d:%Y-%m-%d} looks half-published: {reason}"
                    )
                again = list_run(d, fs)  # just before it is read
                if again.digest != listings[d].digest:
                    raise ListingChangedError(
                        f"{self.name}: {d:%Y-%m-%d} changed while being listed "
                        f"({len(listings[d].files)} then {len(again.files)} files); rerun"
                    )
        newest = (checksum_time(m) for run in listings.values() for m in run.modified)
        gaps = _Gaps(listed_at=checksum_time(max([stamp, *newest])))
        for d, listing in listings.items():
            gaps.run_files[d.date().isoformat()] = {"n": len(listing.files), "sha": listing.digest}
            gaps.skipped.extend(listing.outside)
            if entry := run_gaps(d, listing):
                logger.warning(f"{self.name}: {d:%Y-%m-%d} written partial: {entry['reason']}")
                gaps.partial[d.date().isoformat()] = entry
        counts["files_outside_layout"] = len(gaps.skipped)
        gaps.absent = [d for d, listing in listings.items() if not listing.files]
        jobs = []
        for d, listing in listings.items():
            for f in listing.files:
                if self.members is not None and f.member not in self.members:
                    continue
                if grid_of(f) == self.product.name:
                    jobs.append((f, d))
                else:
                    counts[f"other_grid_store[{f.forecast_range}/{f.token}]"] += 1
                    counts["files_other_grid_store"] += 1
        with ThreadPoolExecutor(self.parse_workers) as pool:
            results = list(pool.map(lambda j: _file_pieces(j[0], j[1], registry), jobs))
        gaps.skipped.extend(self._screen(results, counts))
        results = [r for r in results if r.error is None]
        present = [d for d in days if d not in gaps.absent]
        day_index = {d: i for i, d in enumerate(present)}
        variables: Dict[Tuple[str, str], _Var] = {}
        coords: Dict[Tuple[str, int], xr.Dataset] = {}
        for result in results:
            file = result.file
            counts["files"] += 1
            counts["source_messages"] += result.indexed
            counts["identical_duplicates"] += result.duplicates
            counts["identical_duplicates_in_file"] += result.duplicates
            counts["nodes_without_data"] += result.empty_nodes
            for group, extra in result.coords.items():
                coords.setdefault((group, extra.sizes.get("latitude")), extra)
            for key, items in result.pieces.items():
                for attrs, level_dims, piece, spatial in items:
                    if spatial != self.product.grid:
                        raise ReconciliationError(
                            f"{file.url}: {key} is on grid {spatial}, the store's is "
                            f"{self.product.grid}"
                        )
                    var = variables.setdefault(key, _Var(level_dims, attrs, spatial))
                    var.tokens.add(file.token)
                    for dim, values in zip(level_dims, piece.levels):
                        seen = var.levels.get(dim)
                        var.levels[dim] = values if seen is None else np.union1d(seen, values)
                    var.pieces.append(((day_index[result.day], file.member), piece))
        if not variables:
            self._record_gaps(gaps)
            return False
        group_coords = {g: ds for (g, n), ds in coords.items() if n == self.product.grid[0]}
        return self._write(present, variables, group_coords, gaps, counts)

    @staticmethod
    def _screen(results: List[_FileResult], counts: Counter) -> List[Tuple[str, str]]:
        """Fail on a file that did not parse or whose parsed messages are not its index's.

        Returns the files set aside by :data:`KNOWN_UNPARSEABLE`, with their reason.
        """
        skipped, bad = [], []
        for r in results:
            if r.error is not None:
                if r.file.url.endswith(KNOWN_UNPARSEABLE):
                    skipped.append((r.file.url.removeprefix("s3://"), "known_unparseable"))
                    r.error = "known unparseable"
                    counts["files_known_unparseable"] += 1
                else:
                    bad.append(f"{r.file.url}: {r.error}")
            elif r.indexed - r.duplicates != r.parsed:
                bad.append(
                    f"{r.file.url}: {r.indexed} indexed, {r.duplicates} identical repeats, "
                    f"{r.parsed} referenced"
                )
        if bad:
            raise ReconciliationError(
                f"{len(bad)} file(s) not fully referenced, nothing committed: {bad[:10]}"
            )
        return skipped

    def _record_gaps(self, gaps: "_Gaps") -> None:
        """Commit what is known about runs that produced no references."""
        session = self.repo().writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        self._note_gaps(root, gaps)
        session.commit(f"{self.name}: runs without source files")

    @staticmethod
    def _note_gaps(root, gaps: "_Gaps") -> None:
        """Record absent runs, each run's file listing, partial runs and the skipped keys."""
        iso = {d.date().isoformat() for d in gaps.absent}
        root.attrs[ABSENT_ATTR] = sorted(set(root.attrs.get(ABSENT_ATTR, [])) | iso)
        root.attrs[RUN_FILES_ATTR] = {**root.attrs.get(RUN_FILES_ATTR, {}), **gaps.run_files}
        if gaps.partial:
            root.attrs[PARTIAL_ATTR] = {**root.attrs.get(PARTIAL_ATTR, {}), **gaps.partial}
        _note_skipped(root, gaps.skipped)

    def record_empty_files(self, fs=None) -> List[str]:
        """Record the zero-byte objects of runs already stored; returns their dates.

        Stores written before zero-byte objects were recognised referenced nothing from them
        (they hold no messages) but did not record them. This lists every stored run again and
        adds, in one new commit that only changes attributes and the skipped-file arrays, each
        zero-byte object to the skipped files and to its run's ``partial_runs`` entry. Run it
        while no backfill writes the store. Running it again adds nothing.
        """
        fs = fs or listing_fs()
        session = self.repo().writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        partial = dict(root.attrs.get(PARTIAL_ATTR, {}))
        skipped, dates = [], []
        stored = sorted(root.attrs.get(LEDGER_ATTR, []))
        with ThreadPoolExecutor(8) as pool:
            listings = list(pool.map(lambda day: list_run(pd.Timestamp(day), fs), stored))
        for day, listing in zip(stored, listings):
            if not listing.empty:
                continue
            skipped += [(k, r) for k, r in listing.outside if r == "empty_file"]
            fresh = run_gaps(pd.Timestamp(day), listing)
            old = partial.get(day)
            if old is None:
                partial[day] = fresh
            else:
                known = {(m["member"], m["range"], m["file"]) for m in old["missing"]}
                extra = [
                    m
                    for m in fresh["missing"]
                    if m.get("reason") == EMPTY_REASON
                    and (m["member"], m["range"], m["file"]) not in known
                ]
                if not extra:
                    continue
                partial[day] = {
                    **old,
                    "missing": old["missing"] + extra,
                    "accepted": f"{old['accepted']}; zero-byte objects carry no data",
                }
            dates.append(day)
        if dates:
            root.attrs[PARTIAL_ATTR] = partial
            _note_skipped(root, skipped)
            session.commit(f"{self.name}: record zero-byte source objects of {len(dates)} run(s)")
        return dates

    def _group_dataset(self, group, schema, present, coords, first, stored) -> xr.Dataset:
        """The coordinates of a group: all of them on creation, ``init_time`` on append."""
        times = np.array([np.datetime64(d, "ns") for d in present])
        if first:
            times = np.concatenate([stored, times])
        ds = xr.Dataset(coords={"init_time": times})
        ds["init_time"].encoding = dict(INIT_TIME_ENCODING)
        if not first:
            return ds
        ds = ds.assign_coords(
            member=("member", np.arange(len(MEMBERS), dtype=np.int8)),
            step=("step", pd.to_timedelta(self.product.steps, unit="h").values),
        )
        ds["member"].attrs.update(
            long_name="ensemble member",
            flag_values=list(range(len(MEMBERS))),
            flag_meanings=" ".join(MEMBERS),
        )
        for (g, dim), values in schema.levels.items():
            if g == group:
                ds = ds.assign_coords({dim: (dim, values)})
        if group in coords:
            extra = coords[group].drop_vars(
                [v for v in coords[group].variables if v in ds.variables]
            )
            ds = ds.assign_coords({k: extra[k] for k in extra.variables})
        return ds

    def _write(self, present, variables, coords, gaps, counts) -> bool:
        import virtualizarr  # noqa: F401 - registers the ``.vz`` accessor

        product = self.product
        repo = self.repo()
        schema = _read_schema(repo)
        first = schema is None
        before = None if first else str(repo.lookup_branch("main"))
        if first:
            arrays = {
                k: {"level_dims": v.level_dims, "attrs": v.attrs, "spatial": v.spatial}
                for k, v in variables.items()
            }
            levels: Dict[Tuple[str, str], np.ndarray] = {}
            for (group, _), var in variables.items():
                for dim, values in var.levels.items():
                    have = levels.get((group, dim))
                    levels[(group, dim)] = np.sort(
                        values if have is None else np.union1d(have, values)
                    )
            schema = _Schema(arrays=arrays, levels=levels)
        session = repo.writable_session("main")
        stored_times = np.array([], dtype="datetime64[ns]")
        if not first:
            first_group = next(iter(schema.arrays))[0].lstrip("/") or None
            stored_times = xr.open_zarr(session.store, group=first_group, consolidated=False)[
                "init_time"
            ].values
        history = len(stored_times)
        known = set() if first else set(schema.arrays)
        new_levels: Dict[Tuple[str, str], np.ndarray] = {}
        for key, var in variables.items():
            if key in known:
                continue
            for dim in var.level_dims:
                if (key[0], dim) not in schema.levels:
                    new_levels[(key[0], dim)] = np.sort(var.levels[dim])
        schema.levels.update(new_levels)
        wanted = sorted(set(schema.arrays) | set(variables))
        added: List[str] = []
        for group in sorted({g for g, _ in wanted}):
            gdir = group.lstrip("/") or None
            group_new = first or not any(g == group for g, _ in known)
            ds = self._group_dataset(group, schema, present, coords, group_new, stored_times)
            if group_new:
                ds.vz.to_icechunk(session.store, group=gdir, last_updated_at=gaps.listed_at)
            else:
                ds.vz.to_icechunk(
                    session.store,
                    group=gdir,
                    append_dim="init_time",
                    last_updated_at=gaps.listed_at,
                )
            for key in [k for k in wanted if k[0] == group]:
                name = key[1]
                var = variables.get(key)
                meta = schema.arrays.get(key)
                if meta is None:
                    meta = {
                        "level_dims": var.level_dims,
                        "attrs": var.attrs,
                        "spatial": var.spatial,
                    }
                    schema.arrays[key] = meta
                var = var or _Var(meta["level_dims"], meta["attrs"], meta["spatial"])
                self._write_variable(
                    session,
                    group,
                    name,
                    var,
                    meta,
                    schema,
                    key in known,
                    present,
                    history,
                    counts,
                    added,
                    listed_at=gaps.listed_at,
                )
        root = zarr.open_group(session.store, mode="a")
        iso = {d.date().isoformat() for d in present}
        root.attrs[LEDGER_ATTR] = sorted(set(root.attrs.get(LEDGER_ATTR, [])) | iso)
        self._note_gaps(root, gaps)
        self._reconcile(root, present[0].year, counts)
        if first:
            import gribberish

            root.attrs.update(ROOT_ATTRS)
            root.attrs["title"] = (
                f"NOAA GEFS v12 reforecast, {product.name.replace('p', '.')} degree grid "
                "(virtual references)"
            )
            root.attrs["gribberish_version"] = getattr(gribberish, "__version__", "unknown")
            root.attrs[REVISIONS_ATTR] = [
                _revision(f"created with runs {min(iso)}..{max(iso)}", None)
            ]
        elif added:
            revisions = list(root.attrs.get(REVISIONS_ATTR, []))
            revisions.append(_revision(f"added {len(added)} variable(s): {added[:6]}", before))
            root.attrs[REVISIONS_ATTR] = revisions
        peak = peak_rss_mb()
        session.commit(f"{self.name}: runs {min(iso)}..{max(iso)}")
        logger.info(
            f"{self.name}: referenced {len(present)} runs {min(iso)}..{max(iso)}, "
            f"{counts['refs_written']} refs, peak rss {peak:.0f} MB"
        )
        return True

    def _write_variable(
        self,
        session,
        group,
        name,
        var,
        meta,
        schema,
        exists,
        present,
        history,
        counts,
        added,
        listed_at=None,
    ) -> None:
        """Build one variable's manifest, write it, and let go of it."""
        gdir = group.lstrip("/") or None
        axes = [schema.levels[(group, d)] for d in meta["level_dims"]]
        var.attrs = meta["attrs"] or var.attrs
        rows = len(present) if exists else history + len(present)
        built = _build(name, var, self.product, axes, rows, 0 if exists else history)
        counts["refs_written"] += built.placed
        counts["identical_duplicates"] += built.identical
        self._put(session, gdir, name, built.array, meta["level_dims"], exists, listed_at)
        if not exists:
            added.append(f"{group}/{name}")
        if built.conflicts:
            counts["conflicting_duplicates_kept"] += len(built.conflicts)
            alt_name = f"{name}__{_slug(built.conflicts[0][-1])}"
            alt_var = _conflict_var(var, built.conflicts)
            alt = _build(alt_name, alt_var, self.product, axes, rows, 0 if exists else history)
            if alt.conflicts or alt.identical:
                raise ReconciliationError(f"{group}/{name}: more than two differing copies")
            counts["refs_written"] += alt.placed
            self._put(session, gdir, alt_name, alt.array, meta["level_dims"], False, listed_at)
            added.append(f"{group}/{alt_name}")
            schema.arrays[(group, alt_name)] = meta
        del built

    @staticmethod
    def _put(session, gdir, name, array, level_dims, exists, listed_at=None) -> None:
        ds = xr.Dataset(
            {
                name: xr.Variable(
                    ("init_time", "member", "step", *level_dims, *SPATIAL),
                    array,
                    attrs=array.metadata.attributes,
                )
            }
        )
        if exists:
            ds.vz.to_icechunk(
                session.store, group=gdir, append_dim="init_time", last_updated_at=listed_at
            )
        else:
            ds.vz.to_icechunk(session.store, group=gdir, mode="a", last_updated_at=listed_at)

    @staticmethod
    def _reconcile(root, year: int, counts: Counter) -> None:
        """Check the batch balances, then add it to the year's ledger.

        Every message the indexes of the batch's files list is either referenced or an
        identical copy of one that is; anything else raises, and nothing is committed.
        """
        remainder = (
            counts["source_messages"] - counts["refs_written"] - counts["identical_duplicates"]
        )
        if remainder:
            raise ReconciliationError(
                f"{remainder} source message(s) unaccounted for: {dict(counts)}"
            )
        ledger = dict(root.attrs.get(RECONCILIATION_ATTR, {}))
        year_counts = Counter(ledger.get(str(year), {}))
        year_counts.update(counts)
        ledger[str(year)] = dict(year_counts)
        root.attrs[RECONCILIATION_ATTR] = ledger


def main(argv: Sequence[str] | None = None) -> int:
    """Reference a span of runs into one store, oldest first (the production backfill).

    Each year is checked back after it is written: a sampled readback of every array against
    ecCodes and the full reference-count reconciliation. A mismatch stops the run.
    """
    import argparse

    parser = argparse.ArgumentParser(description=main.__doc__)
    parser.add_argument("product", choices=sorted(PRODUCTS))
    parser.add_argument("--start-year", type=int, default=START.year)
    parser.add_argument("--end-year", type=int, default=END.year)
    parser.add_argument("--workers", type=int, default=4, help="files parsed at once")
    parser.add_argument("--samples", type=int, default=4, help="messages read back per array")
    parser.add_argument("--no-verify", action="store_true")
    parser.add_argument(
        "--accept-partial",
        nargs="+",
        default=(),
        metavar="DATE",
        type=lambda text: dt.date.fromisoformat(text).isoformat(),
        help="dates (YYYY-MM-DD) checked to be permanently partial; their runs are written "
        "with what exists, the rest recorded in partial_runs; any other partial run stops",
    )
    parser.add_argument(
        "--record-empty-files",
        action="store_true",
        help="only record the zero-byte objects of runs already stored, then exit",
    )
    args = parser.parse_args(argv)
    provider = GefsReforecastProvider(args.product, parse_workers=args.workers)
    if args.record_empty_files:
        dates = provider.record_empty_files()
        logger.info(f"{provider.name}: zero-byte objects recorded for {len(dates)} run(s)")
        return 0
    for year in range(args.start_year, args.end_year + 1):
        commits = provider.run_year(
            year,
            verify=not args.no_verify,
            samples=args.samples,
            accept_partial=args.accept_partial,
        )
        logger.info(f"{provider.name}: {year}: {commits} commit(s) into {provider.store_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

__all__ = ["GefsReforecastProvider", "PRODUCTS", "START", "END", "main"]
