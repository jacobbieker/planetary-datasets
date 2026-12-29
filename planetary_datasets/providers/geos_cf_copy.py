r"""Copies of the NASA GEOS-CF v2 forecast bytes that NCCS rotates away.

The NCCS portal keeps the v2 forecast files of every collection but ``aqc`` for about 16
days, so the virtual references of ``bkr/geos/geos_cf_v2_fcst.icechunk`` go dead. This copier
saves the part of each 09Z run that bridges to the next analysis, the first day of leads
(valid after the run's start, up to 24 hours later), as real chunks::

    bkr/geos/geos_cf_v2_fcst_copy.icechunk    root attribute era = "copy"

Each collection is a group (``met_tavg_1hr_slv``...) of ``(init_time, step, [level],
latitude, longitude)`` arrays with a ``valid_time`` coordinate, named as the virtual store
names them (:mod:`.virtualized.geos_cf_names`). ``aqc`` and the analysis streams stay
references. The store never shares an axis with the references.

Layout and fidelity:

* ``init_time`` is a DENSE daily axis from the store's ``first_day`` (a root attribute),
  extended by whole days up to today. A run is written into its own index, never appended, so
  a catch-up in any order, a run that expired or a day skipped leaves fill, never a hole or a
  time that goes back.
* The source is read undecoded (``mask_and_scale=False``) and stored as it is: its dtype
  (packed integers stay packed), ``_FillValue`` (the arrays' fill value), ``scale_factor``,
  ``add_offset`` and attributes. A lead that was never copied reads as that fill value.
* A run is written a few files at a time and a file a few levels at a time, never whole: the
  peak a worker holds in memory is :data:`LEVEL_CHUNK` levels of one variable of one file
  (about 17 MB on the 0.25 degree grid); on disk it holds the downloads of one batch of
  :data:`BATCH_FILES` files.
* After each commit the written values are read back from the store and compared, with
  dtype, to the downloaded file before it is deleted; the result is in the ledger.

Ledgers, all attributes, so nothing is silent:

* group attribute :data:`COPIED_ATTR`: per run, each lead copied (bytes, verified), the leads
  the portal no longer had, and whether the run is complete;
* root attribute :data:`UNAVAILABLE_ATTR`: per collection, the runs that expired before they
  were copied. A run goes there only after two separate listing passes at least
  :data:`MIN_GAP` apart both found it absent on a page that listed other entries; a 404, an
  empty page or an error is "unknown", not "absent". A run that reappears is taken out again,
  with a revisions entry. Sightings so far are in :data:`SIGHTINGS_ATTR`.

The NCCS portal serves about 0.2 MB/s a stream, so a day of all nine collections cannot be
fetched in a day. Collections are ranked (:data:`TIERS`): the six small ones are always
copied; the three large ones (``met_inst``, ``chm_inst``, ``sat_inst``, in that order) only
while the pass has time left (``--budget-minutes``), oldest run first, the first to expire.

    python -m planetary_datasets.providers.geos_cf_copy --budget-minutes 600
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import email.utils
import html
import json
import pathlib
import random
import shutil
import subprocess
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, Sequence

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.common.store import add_revision
from planetary_datasets.config import get_config
from planetary_datasets.providers.virtualized.geos_cf import (
    _HREF,
    PORTAL,
    STREAMS,
    Collection,
    Portal,
    SourceFile,
    latest_revisions,
    parse_name,
)
from planetary_datasets.providers.virtualized.geos_cf_names import variable_names

STORE_PREFIX = "bkr/geos/geos_cf_v2_fcst_copy.icechunk"
ERA = "copy"
COPIED_ATTR = "geos_cf_copied"
UNAVAILABLE_ATTR = "geos_cf_unavailable"
SIGHTINGS_ATTR = "geos_cf_absent_sightings"
#: Root attribute: the collections this store takes (a host's share of the copying).
COLLECTIONS_ATTR = "geos_cf_collections"
#: Root attribute: the stores of all hosts' shares, this one included.
SIBLINGS_ATTR = "geos_cf_sibling_stores"
#: Root attribute: groups a legacy store held outside its share; never written again.
FROZEN_ATTR = "geos_cf_frozen_groups"
#: First day with every collection on the portal, the start of what the copier can save.
DEFAULT_SINCE = dt.date(2026, 12, 12)
#: Hours of leads copied from each run.
BRIDGE = pd.Timedelta(hours=24)
#: The run copied, as the hour its name states.
RUN_HOUR = 9
#: Collections by priority: tier 0 is always copied, higher tiers with the time left.
TIERS: dict[str, int] = {
    "met_tavg_1hr_glo_L1440x721_slv": 0,
    "chm_tavg_1hr_glo_L1440x721_slv": 0,
    "ems_tavg_1hr_glo_L1440x721_slv": 0,
    "xgc_tavg_1hr_glo_L1440x721_slv": 0,
    "htf_inst_15mn_glo_L1440x721_slv": 0,
    "ghg_inst_3hr_glo_L1440x721_v72": 0,
    "met_inst_1hr_glo_L1440x721_p23": 1,
    "chm_inst_1hr_glo_L1440x721_v72": 2,
    "sat_inst_1hr_glo_L1440x721_v72": 3,
}
#: Never copied: kept long-term on the portal, so the references stay good.
REFERENCED = ("aqc_",)
#: A pass waits while the machine's free memory is under this percentage.
MEMORY_FLOOR = 25
USER_AGENT = "planetary-datasets-geos-copier"
#: Tries at a download or listing, and the cap on a pause between them, in seconds.
MAX_TRIES = 6
BACKOFF_BASE = 5.0
BACKOFF_CAP = 300.0
#: Levels of a variable held in memory at once, also the chunk along the level axis.
LEVEL_CHUNK = 4
#: Files downloaded, written, committed and read back at once.
BATCH_FILES = 4
#: Separate listing passes must be at least this far apart to call a run absent.
MIN_GAP = dt.timedelta(hours=6)
#: A run is only called absent once this many days have passed since it started.
SETTLE_DAYS = 2

LICENSE = "NASA GMAO open data (GEOS-CF)"
LICENSE_NOTE = (
    "Stated as NASA GMAO open data; no licence page has been cited for it, so this is not a "
    "verified statement of the licence terms."
)
CITATION = (
    "Keller, C. A., Knowland, K. E., Duncan, B. N., et al. (2021). Description of the NASA GEOS "
    "Composition Forecast Modeling System GEOS-CF v1.0. Geoscientific Model Development, 14, "
    "5193-5247. https://doi.org/10.5194/gmd-14-5193-2021"
)

STREAM = STREAMS["v2_fcst"]
_TIME_UNITS = {"units": "seconds since 1970-01-01", "calendar": "proleptic_gregorian"}
_INT_NAT = int(np.iinfo(np.int64).min)


# ----------------------------------------------------------------------------- planning


@dataclasses.dataclass(frozen=True)
class Task:
    """One run of one collection to copy.

    Attributes:
        tier: Priority, from :data:`TIERS`.
        day: The run's day.
        collection: The collection, as the portal names it.
        files: The files of the bridge that the portal still has.
        lost: Leads (minutes) of the bridge that a successfully read listing did not have.
    """

    tier: int
    day: dt.date
    collection: str
    files: tuple[SourceFile, ...]
    lost: tuple[int, ...]

    @property
    def key(self) -> str:
        """The run's key in the ledgers."""
        return run_key(self.day)


def run_key(day: dt.date) -> str:
    """The key of a day's run in the ledgers."""
    return f"{day:%Y%m%d}_{RUN_HOUR:02d}z"


def lead_minutes(f: SourceFile) -> int:
    """A file's lead in minutes."""
    return int((f.valid - f.init) / pd.Timedelta(minutes=1))


def in_bridge(f: SourceFile) -> bool:
    """Whether a file is a lead within :data:`BRIDGE` of its run."""
    return (
        f.init is not None
        and f.init.hour == RUN_HOUR
        and pd.Timedelta(0) < f.valid - f.init <= BRIDGE
    )


def expected_steps(collection: Collection) -> pd.TimedeltaIndex:
    """The leads a complete bridge has."""
    steps = collection.steps
    return steps[steps <= BRIDGE]


def step_minutes(collection: Collection) -> np.ndarray:
    """The bridge's leads in minutes."""
    return (expected_steps(collection) / pd.Timedelta(minutes=1)).astype("int64").to_numpy()


def wanted(name: str) -> bool:
    """Whether the collection is copied, rather than left as references."""
    return name in TIERS and not name.startswith(REFERENCED)


def backoff(attempt: int, retry_after: float | None = None) -> float:
    """Seconds to wait before retry ``attempt`` (0-based): jittered, capped, ``Retry-After``."""
    pause = min(BACKOFF_CAP, BACKOFF_BASE * 2**attempt) * random.uniform(0.5, 1.0)
    return min(BACKOFF_CAP, max(pause, retry_after or 0.0))


def retry_after(response) -> float | None:
    """The pause a ``Retry-After`` header asks for, in seconds."""
    value = response.headers.get("Retry-After")
    if not value:
        return None
    if value.isdigit():
        return float(value)
    try:
        when = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    return max((when - dt.datetime.now(when.tzinfo)).total_seconds(), 0.0)


class Retry(Exception):
    """A failure worth another try, with the pause its server asked for, if any."""

    def __init__(self, message: str, pause: float | None = None):
        """Record why, and the ``Retry-After`` pause in seconds."""
        super().__init__(message)
        self.pause = pause


def with_retries(url: str, call: Callable[[], object], sleep: Callable[[float], None]):
    """Run ``call`` at most :data:`MAX_TRIES` times in all, pausing between tries.

    ``call`` raises :class:`Retry` for a failure worth another try (429, 5xx, no status, a
    timeout, a truncated body); anything else propagates. The pause is jittered exponential
    backoff, capped, and at least the ``Retry-After`` the server sent.

    Raises:
        OSError: when every try failed.
    """
    for attempt in range(MAX_TRIES):
        try:
            return call()
        except Retry as failure:
            if attempt == MAX_TRIES - 1:
                raise OSError(f"{url}: {failure} after {MAX_TRIES} tries") from failure
            sleep(backoff(attempt, failure.pause))
    raise AssertionError("unreachable")


def _check_status(response) -> None:
    """Raise :class:`Retry` for a 429 or 5xx reply."""
    if response.status_code == 429 or response.status_code >= 500:
        pause = retry_after(response)
        response.close()
        raise Retry(f"HTTP {response.status_code}", pause)


def listing(portal: Portal, path: str, session=None, sleep=time.sleep) -> tuple[str, list[str]]:
    """Entries of a portal directory, and whether the page can be trusted.

    Returns:
        ``("ok", names)`` for a page that listed entries. Otherwise ``("missing", [])`` for a
        real 404, ``("empty", [])`` for a page without entries and ``("error", [])`` for
        anything else. Only "ok" shows what is there; the copier counts the rest as unknown.
    """
    url = f"{portal.root}/{path.strip('/')}/"
    if url.startswith("file://"):
        local = pathlib.Path(url.removeprefix("file://"))
        if not local.is_dir():
            return "missing", []
        names = sorted(e.name + ("/" if e.is_dir() else "") for e in local.iterdir())
        return ("ok", names) if names else ("empty", [])
    import requests

    session = session or requests.Session()
    session.headers["User-Agent"] = USER_AGENT

    def call():
        try:
            response = session.get(url, timeout=(30, 300))
        except requests.RequestException as exc:
            raise Retry(repr(exc)) from exc
        _check_status(response)
        return response

    try:
        response = with_retries(url, call, sleep)
    except OSError:
        return "error", []
    if response.status_code == 404:
        return "missing", []
    if response.status_code != 200:
        return "error", []
    names = []
    for href in _HREF.findall(response.text):
        href = html.unescape(href)
        if href.startswith(("/", "..", "mailto:")) or "://" in href:
            continue
        names.append(href)
    return ("ok", names) if names else ("empty", [])


def observe(portal: Portal, since: dt.date, today: dt.date, **kwargs):
    """What the portal shows for each day: runs to copy, and runs seen absent.

    Returns:
        The tasks, and ``absent``: collection -> run key -> leads lost, for runs that a
        trusted page shows are not there (the day missing from its month's page, or the
        collection missing from the day's page), once :data:`SETTLE_DAYS` have passed.
    """
    tasks: list[Task] = []
    absent: dict[str, dict[str, int]] = {}
    months: dict[tuple[int, int], tuple[str, list[str]]] = {}
    day = since
    while day <= today:
        month = (day.year, day.month)
        if month not in months:
            months[month] = listing(portal, f"{STREAM.path}/Y{day:%Y}/M{day:%m}", **kwargs)
        month_status, month_names = months[month]
        settled = day <= today - dt.timedelta(days=SETTLE_DAYS)
        files: list[SourceFile] | None = None
        if month_status == "ok" and f"D{day:%d}/" not in month_names:
            files = []
        elif f"D{day:%d}/" in month_names:
            path = f"{STREAM.path}/Y{day:%Y}/M{day:%m}/D{day:%d}"
            day_status, day_names = listing(portal, path, **kwargs)
            if day_status == "ok":
                directory = portal.directory(path)
                parsed = (parse_name(n, directory) for n in day_names)
                files = latest_revisions(f for f in parsed if f is not None)
        if files is not None:
            for name, tier in TIERS.items():
                steps = {int(s) for s in step_minutes(Collection(STREAM, name))}
                have = [f for f in files if f.collection == name and in_bridge(f)]
                lost = tuple(sorted(steps - {lead_minutes(f) for f in have}))
                if have:
                    tasks.append(Task(tier, day, name, tuple(have), lost))
                elif settled:
                    absent.setdefault(name, {})[run_key(day)] = len(steps)
        day += dt.timedelta(days=1)
    tasks.sort(key=lambda t: (t.tier, t.day, t.collection))
    return tasks, absent


# ----------------------------------------------------------------------------- machine


def memory_free_percent() -> int | None:
    """Free memory as a percentage (macOS ``memory_pressure``, else psutil), or None."""
    if sys.platform == "darwin":
        try:
            out = subprocess.run(
                ["memory_pressure"], capture_output=True, text=True, timeout=30, check=True
            ).stdout
        except (OSError, subprocess.SubprocessError):
            return None
        for line in out.splitlines():
            if "free percentage" in line:
                return int(line.rsplit(":", 1)[1].strip().rstrip("%"))
        return None
    try:
        import psutil
    except ImportError:
        return None
    memory = psutil.virtual_memory()
    return int(100 * memory.available / memory.total)


def wait_for_memory(floor: int = MEMORY_FLOOR, patience: float = 600.0, pause: float = 30.0):
    """Wait until free memory is at least ``floor`` percent; False if ``patience`` runs out."""
    deadline = time.monotonic() + patience
    while True:
        free = memory_free_percent()
        if free is None:
            logger.warning("free memory cannot be measured here; the floor is not enforced")
            return True
        if free >= floor:
            return True
        if time.monotonic() >= deadline:
            return False
        logger.info(f"free memory {free}% under {floor}%; waiting")
        time.sleep(pause)


def fetch(url: str, to: pathlib.Path, session=None, sleep=time.sleep) -> int:
    """Download ``url`` (or copy a ``file://`` one) to ``to``; returns its size in bytes.

    Retries 429, 5xx, no status, timeouts and truncated bodies (shorter than the
    ``Content-Length`` or than the size a HEAD reports) with jittered, capped exponential
    backoff that honours ``Retry-After``, :data:`MAX_TRIES` attempts in all.

    Raises:
        FileNotFoundError: on 404.
        OSError: when every try failed.
    """
    to.parent.mkdir(parents=True, exist_ok=True)
    if url.startswith("file://"):
        shutil.copyfile(url.removeprefix("file://"), to)
        return to.stat().st_size
    import requests

    session = session or requests.Session()
    session.headers["User-Agent"] = USER_AGENT

    def call() -> int:
        try:
            head = session.head(url, timeout=(30, 120), allow_redirects=True)
            if head.status_code == 404:
                raise FileNotFoundError(url)
            _check_status(head)
            expected = int(head.headers.get("Content-Length", -1)) if head.ok else -1
            response = session.get(url, timeout=(30, 300), stream=True)
            if response.status_code == 404:
                raise FileNotFoundError(url)
            _check_status(response)
            if response.status_code != 200:
                raise OSError(f"{url}: HTTP {response.status_code}")
            declared = int(response.headers.get("Content-Length", expected))
            with response, open(to, "wb") as out:
                for block in response.iter_content(1 << 20):
                    out.write(block)
        except requests.RequestException as exc:
            raise Retry(repr(exc)) from exc
        size = to.stat().st_size
        if size != declared or (expected >= 0 and size != expected):
            raise Retry(
                f"truncated ({size} of {max(declared, expected)} bytes)", retry_after(response)
            )
        return size

    return with_retries(url, call, sleep)


# ----------------------------------------------------------------------------- the store


def store_exists(prefix: str) -> bool:
    """Whether a copy store exists at ``prefix``, without creating one."""
    import icechunk

    return icechunk.Repository.exists(get_config().icechunk_storage(prefix))


def _short_names(collections: Sequence[str]) -> set[str]:
    """The group names of collections."""
    return {Collection(STREAM, name).short for name in collections}


def clean_collections(collections: Sequence[str] | None) -> list[str] | None:
    """Collection names stripped, de-duplicated and sorted; None stays None.

    Raises:
        ValueError: for an empty list or a name that is not a copied collection.
    """
    if collections is None:
        return None
    chosen = sorted({name.strip() for name in collections if name.strip()})
    if not chosen:
        raise ValueError("no collections given")
    unknown = [name for name in chosen if not wanted(name)]
    if unknown:
        raise ValueError(f"not copied collections: {unknown}")
    return chosen


def open_repo(
    prefix: str = STORE_PREFIX,
    first_day: dt.date = DEFAULT_SINCE,
    collections: Sequence[str] | None = None,
    *,
    siblings: Sequence[str] = (),
    allow_foreign_groups: bool = False,
    read_only: bool = False,
):
    """The copy store, created with its root attributes (the era marker) on first use.

    The store takes a fixed share of the collections, so that two hosts, each with its own
    store, cannot copy the same collection. The share is the root attribute
    :data:`COLLECTIONS_ATTR`; :data:`SIBLINGS_ATTR` names this store and the other hosts'
    stores, which are read to skip runs they already hold.

    * A new store takes ``collections``, or all nine when none are given.
    * A store with a share needs ``collections`` and they must equal it.
    * A legacy store (a root and no share) is only stamped when ``collections`` is given.
      Root groups outside the share are listed, refused unless ``allow_foreign_groups``, and
      recorded in :data:`FROZEN_ATTR`: their runs stay where they are and are never written to.
    * ``read_only`` checks all of this and writes nothing (not even creating the store).

    Returns:
        The repository, or None when ``read_only`` and the store does not exist yet.

    Raises:
        ValueError: on any refusal above.
    """
    import icechunk
    import zarr

    chosen = clean_collections(collections)
    exists = store_exists(prefix)
    if read_only and not exists:
        return None
    repo = get_config().icechunk_repo(prefix)
    store = repo.readonly_session("main").store
    try:
        root = zarr.open_group(store, mode="r")
    except zarr.errors.GroupNotFoundError:
        root = None
    stores = sorted({prefix, *siblings})
    if root is None:
        share = chosen or sorted(TIERS)
        if read_only:
            return repo
        session = repo.writable_session("main")
        zarr.open_group(session.store, mode="a").attrs.update(
            {
                "model": "NASA GMAO GEOS-CF",
                "era": ERA,
                "first_day": first_day.isoformat(),
                COLLECTIONS_ATTR: share,
                SIBLINGS_ATTR: stores,
                "source": f"{PORTAL}/v2/fcst/",
                "bridge_hours": BRIDGE / pd.Timedelta(hours=1),
                "run_hour": RUN_HOUR,
                "license": LICENSE,
                "license_note": LICENSE_NOTE,
                "citation": CITATION,
                "copy_date_first": dt.datetime.now(dt.timezone.utc).date().isoformat(),
                "source_url_pattern": source_url_pattern(),
                "description": (
                    "Copied bytes of the first 24 h of leads of each 09Z v2 forecast run, "
                    "which bridge to the next analysis, on a dense daily init_time axis. aqc "
                    "and the analyses stay references in the geos_cf_v2_fcst and "
                    "geos_cf_v2_ana stores."
                ),
            }
        )
        session.commit(f"{prefix}: create copy store", rebase_with=icechunk.ConflictDetector())
        return repo
    stored = root.attrs.get(COLLECTIONS_ATTR)
    if stored is not None:
        if chosen is None:
            raise ValueError(f"{prefix} takes {sorted(stored)}; pass --collections to confirm")
        if sorted(stored) != chosen:
            raise ValueError(f"{prefix} takes {sorted(stored)}, not {chosen}")
        return repo
    if chosen is None:
        raise ValueError(
            f"{prefix} is a legacy store with no fixed share; pass --collections to give it one"
        )
    keep = _short_names(chosen)
    foreign = sorted(name for name, _ in root.groups() if name not in keep)
    if foreign and not allow_foreign_groups:
        raise ValueError(
            f"{prefix} already holds groups outside {chosen}: {foreign}; "
            "pass --allow-foreign-groups to freeze them where they are"
        )
    if read_only:
        return repo
    session = repo.writable_session("main")
    attrs = zarr.open_group(session.store, mode="a").attrs
    attrs.update({COLLECTIONS_ATTR: chosen, SIBLINGS_ATTR: stores, FROZEN_ATTR: foreign})
    session.commit(f"{prefix}: fix the collections it takes; froze {foreign}")
    logger.warning(f"{prefix}: fixed to {chosen}; frozen groups (no further writes): {foreign}")
    return repo


def held_elsewhere(repo, prefix: str) -> dict[str, set[str]]:
    """Runs of this store's collections that a sibling store already holds.

    Reads each sibling store (and this store's own frozen groups) without creating
    anything; a run listed there is not copied again.

    Returns:
        Collection name -> run keys.
    """
    import zarr

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    mine = [name for name in root.attrs.get(COLLECTIONS_ATTR, sorted(TIERS))]
    held: dict[str, set[str]] = {name: set() for name in mine}
    sources = [(s, None) for s in root.attrs.get(SIBLINGS_ATTR, []) if s != prefix]
    sources.append((prefix, set(root.attrs.get(FROZEN_ATTR, []))))
    for source, frozen_only in sources:
        if not store_exists(source):
            continue
        other = zarr.open_group(
            get_config().icechunk_repo(source).readonly_session("main").store, mode="r"
        )
        for name in mine:
            short = Collection(STREAM, name).short
            if frozen_only is not None and short not in frozen_only:
                continue
            if short in other:
                held[name] |= set(other[short].attrs.get(COPIED_ATTR, {}))
    return held


def first_day_of(root) -> dt.date:
    """The store's first init day."""
    return dt.date.fromisoformat(root.attrs["first_day"])


def init_times(first_day: dt.date, length: int) -> np.ndarray:
    """The dense daily ``init_time`` axis as epoch seconds."""
    start = pd.Timestamp(first_day) + pd.Timedelta(hours=RUN_HOUR)
    index = pd.date_range(start, periods=length, freq="D")
    return index.values.astype("datetime64[s]").astype("int64")


def _coordinates(group, first_day: dt.date, steps: np.ndarray, start: int, length: int):
    """Write ``init_time`` and ``valid_time`` for rows ``start:length``."""
    init = init_times(first_day, length)[start:length]
    group["init_time"][start:length] = init
    group["valid_time"][start:length] = init[:, None] + steps[None] * 60


def grow_group(group, first_day: dt.date, steps: np.ndarray, length: int) -> None:
    """Extend a group's ``init_time`` axis to ``length`` days; the new rows read as fill."""
    old = group["init_time"].shape[0]
    if old >= length:
        return
    for _, arr in group.arrays():
        names = arr.metadata.dimension_names or ()
        if names and names[0] == "init_time":
            arr.resize((length,) + arr.shape[1:])
    _coordinates(group, first_day, steps, old, length)


def _json(value):
    """A source attribute as something JSON can store."""
    if isinstance(value, np.generic):
        return _json(value.item())
    if isinstance(value, np.ndarray):
        return value.tolist()
    if isinstance(value, float) and value != value:
        return None
    return value


def source_url_pattern(collection: str = "<collection>") -> str:
    """Where a file of the run is on the portal."""
    return (
        f"{PORTAL}/v2/fcst/Y%Y/M%m/D%d/GEOS.cf.fcst.{collection}."
        f"%Y%m%d_{RUN_HOUR:02d}z+<valid %Y%m%d_%H%M>z.R<revision>.nc4"
    )


def group_attrs(collection: Collection) -> dict:
    """The descriptive attributes of a collection's group."""
    return {
        "collection": collection.name,
        "source": f"{PORTAL}/v2/fcst/",
        "source_url_pattern": source_url_pattern(collection.name),
        "license": LICENSE,
        "license_note": LICENSE_NOTE,
        "citation": CITATION,
        "copy_date_first": dt.datetime.now(dt.timezone.utc).date().isoformat(),
        COPIED_ATTR: {},
    }


def _set_missing(group, attrs: dict) -> None:
    """Set the attributes the group does not have yet; never change one it has."""
    new = {k: v for k, v in attrs.items() if k not in group.attrs}
    if new:
        group.attrs.update(new)


def ensure_group(session, collection: Collection, sample: pathlib.Path | None, length: int):
    """The collection's group of the session, created from ``sample`` or grown to ``length``.

    Everything is read from the writable session, so the check and the write see one state.
    Without a ``sample`` (a first batch the portal had already deleted) the group is created
    with its attributes only, its arrays following from the first file that is read. Attributes
    already on the group, the ledger above all, are never overwritten.
    """
    import xarray as xr
    import zarr
    from zarr.codecs import ZstdCodec

    first_day = first_day_of(zarr.open_group(session.store, mode="r"))
    steps = step_minutes(collection)
    group = zarr.open_group(session.store, path=collection.short, mode="a")
    _set_missing(group, group_attrs(collection))
    if "init_time" in group:
        grow_group(group, first_day, steps, length)
        return group
    if sample is None:
        return group
    with xr.open_dataset(
        sample, engine="h5netcdf", decode_times=False, mask_and_scale=False
    ) as raw:
        names = variable_names({c: raw[c].attrs for c in raw.data_vars})
        level = collection.level_dim
        group.create_array(
            "init_time",
            shape=(length,),
            dtype="int64",
            fill_value=_INT_NAT,
            dimension_names=("init_time",),
            attributes=_TIME_UNITS,
        )
        group.create_array(
            "step", data=steps, dimension_names=("step",), attributes={"units": "minutes"}
        )
        group.create_array(
            "valid_time",
            shape=(length, len(steps)),
            dtype="int64",
            fill_value=_INT_NAT,
            dimension_names=("init_time", "step"),
            attributes=_TIME_UNITS,
        )
        for source, name in (("lat", "latitude"), ("lon", "longitude")):
            group.create_array(
                name,
                data=raw[source].values,
                dimension_names=(name,),
                attributes={k: _json(v) for k, v in raw[source].attrs.items() if k != "_FillValue"},
            )
        if level:
            group.create_array(
                level,
                data=raw["lev"].values,
                dimension_names=(level,),
                attributes={k: _json(v) for k, v in raw["lev"].attrs.items() if k != "_FillValue"},
            )
        for code, var in raw.data_vars.items():
            attrs = {k: _json(v) for k, v in var.attrs.items() if k != "_FillValue"}
            fill = var.attrs.get("_FillValue", var.encoding.get("_FillValue"))
            if fill is None:
                fill = np.nan if var.dtype.kind == "f" else np.iinfo(var.dtype).min
                attrs["fill_value_added"] = "none in the source; marks a lead never copied"
            attrs["source_name"] = code
            three = "lev" in var.dims and not collection.single_level
            dims = ("init_time", "step") + ((level,) if three else ()) + ("latitude", "longitude")
            tail = (raw.sizes["lat"], raw.sizes["lon"])
            nlev = raw.sizes["lev"] if three else None
            chunks = (1, 1) + ((min(nlev, LEVEL_CHUNK),) if three else ()) + tail
            shape = (length, len(steps)) + ((nlev,) if three else ()) + tail
            group.create_array(
                names[code],
                shape=shape,
                chunks=chunks,
                dtype=var.dtype,
                fill_value=var.dtype.type(fill),
                dimension_names=dims,
                compressors=(ZstdCodec(level=3),),
                attributes=attrs,
            )
    _coordinates(group, first_day, steps, 0, length)
    return group


def extend_groups(repo, today: dt.date) -> None:
    """Grow every existing group's axis to run through ``today``, in one commit."""
    import icechunk
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="r")
    first_day = first_day_of(root)
    length = (today - first_day).days + 1
    grown = False
    for name, group in root.groups():
        if "init_time" in group and group["init_time"].shape[0] < length:
            grow_group(group, first_day, group["step"][:], length)
            grown = True
    if grown:
        session.commit(
            f"geos_cf_v2_fcst_copy: axis through {today}", rebase_with=icechunk.ConflictDetector()
        )


def copied(repo, group: str) -> dict:
    """The runs a group has copied, from its ledger."""
    import zarr

    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
    except (FileNotFoundError, zarr.errors.GroupNotFoundError):
        return {}
    return json.loads(json.dumps(dict(node.attrs.get(COPIED_ATTR, {}))))


def write_field(array, index: tuple, values: np.ndarray) -> None:
    """Write one field (a file's variable, a few levels of it) into the array's region."""
    array[index] = values


def _fields(raw, code: str, three: bool):
    """Yield a variable of an open file as ``(level slice or None, values)``.

    At most :data:`LEVEL_CHUNK` levels are in memory at a time.
    """
    var = raw[code]
    if not three:
        flat = var.isel(time=0)
        yield None, (flat.isel(lev=0) if "lev" in flat.dims else flat).values
        return
    for lo in range(0, var.sizes["lev"], LEVEL_CHUNK):
        window = slice(lo, lo + LEVEL_CHUNK)
        yield window, var.isel(time=0, lev=window).values


def _is_three(raw, code: str, collection: Collection) -> bool:
    return "lev" in raw[code].dims and not collection.single_level


def _write_file(group, collection, path: pathlib.Path, row: int, step: int, names) -> None:
    """Write one downloaded file into row ``row``, step ``step`` of the group."""
    import xarray as xr

    with xr.open_dataset(path, engine="h5netcdf", decode_times=False, mask_and_scale=False) as raw:
        for code, name in names.items():
            three = _is_three(raw, code, collection)
            for window, values in _fields(raw, code, three):
                write_field(group[name], (row, step) + ((window,) if three else ()), values)


def _verify_file(group, collection, path: pathlib.Path, row: int, step: int, names) -> bool:
    """Whether the stored row equals the file, values and dtype."""
    import xarray as xr

    with xr.open_dataset(path, engine="h5netcdf", decode_times=False, mask_and_scale=False) as raw:
        for code, name in names.items():
            three = _is_three(raw, code, collection)
            array = group[name]
            if array.dtype != raw[code].dtype:
                return False
            for window, values in _fields(raw, code, three):
                stored = array[(row, step) + ((window,) if three else ())]
                if not np.array_equal(stored, values, equal_nan=values.dtype.kind == "f"):
                    return False
    return True


def _names_of(group) -> dict[str, str]:
    """Code -> stored name of a group's data variables."""
    return {a.attrs["source_name"]: n for n, a in group.arrays() if "source_name" in a.attrs}


def _record_readback(
    repo, collection: Collection, task: Task, paths: dict, diagnostics: pathlib.Path
) -> tuple[int, int]:
    """Read the written leads back from the store, compare them to ``paths``, and record it.

    A lead that matches is marked verified. One that does not is taken out of the run's
    ``leads`` (so the next pass writes it again), listed under ``mismatches``, its run is no
    longer complete, and its downloaded file is moved to ``diagnostics`` instead of deleted.

    Returns:
        The leads that matched and the leads that did not.
    """
    import icechunk
    import zarr

    steps = [int(s) for s in step_minutes(collection)]
    check = zarr.open_group(repo.readonly_session("main").store, path=collection.short, mode="r")
    names = _names_of(check)
    row = (
        task.day - first_day_of(zarr.open_group(repo.readonly_session("main").store, mode="r"))
    ).days
    ok = {
        f: _verify_file(check, collection, path, row, steps.index(lead_minutes(f)), names)
        for f, path in paths.items()
    }
    session = repo.writable_session("main")
    group = zarr.open_group(session.store, path=collection.short, mode="a")
    ledger = json.loads(json.dumps(dict(group.attrs[COPIED_ATTR])))
    entry = ledger[task.key]
    stamp = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
    for f, good in ok.items():
        lead = str(lead_minutes(f))
        if good:
            entry["leads"][lead].update(verified=True, readback="ok")
            continue
        entry["leads"].pop(lead, None)
        kept = diagnostics / collection.short / task.key / paths[f].name
        kept.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(paths[f], kept)
        entry.setdefault("mismatches", []).append(
            {"lead": int(lead), "at": stamp, "kept_file": str(kept)}
        )
        entry["complete"] = False
        logger.error(f"{collection.short} {task.key} lead {lead}: readback mismatch; kept {kept}")
    group.attrs[COPIED_ATTR] = ledger
    session.commit(
        f"geos_cf_v2_fcst_copy/{collection.short}: {task.key} readback",
        rebase_with=icechunk.ConflictDetector(),
    )
    return sum(ok.values()), len(ok) - sum(ok.values())


def copy_run(repo, task: Task, scratch: pathlib.Path, length: int, workers: int = 2) -> dict:
    """Copy one run, a batch of files at a time. Returns ``{"bytes", "verified", "failed"}``.

    Leads left unverified by an earlier pass that stopped between a data commit and its
    readback are first downloaded again and checked against the store. Then each batch is
    downloaded, written into the run's row of the dense axis, committed with its ledger entry,
    read back from the store against the downloads and only then deleted (a mismatch is kept
    under ``scratch/diagnostics`` and the lead is written again next pass); the ledger is
    marked verified in a second commit.
    """
    import icechunk
    import zarr

    collection = Collection(STREAM, task.collection)
    steps = [int(s) for s in step_minutes(collection)]
    stats = {"bytes": 0, "verified": 0, "failed": 0}
    work = scratch / task.collection / task.key
    diagnostics = scratch / "diagnostics"
    entry = copied(repo, collection.short).get(task.key, {})
    leads = entry.get("leads", {})
    unverified = [
        f for f in task.files if not leads.get(str(lead_minutes(f)), {"verified": True})["verified"]
    ]

    def download(files):
        shutil.rmtree(work, ignore_errors=True)
        paths = {f: work / urllib.parse.unquote(f.url.rsplit("/", 1)[1]) for f in files}

        def get(f):
            try:
                return fetch(f.url, paths[f])
            except FileNotFoundError:
                return None

        with ThreadPoolExecutor(workers) as pool:
            sizes = dict(zip(files, pool.map(get, files)))
        return paths, sizes

    for lo in range(0, len(unverified), BATCH_FILES):
        if not wait_for_memory():
            raise MemoryError("free memory stayed under the floor")
        paths, sizes = download(unverified[lo : lo + BATCH_FILES])
        present = {f: p for f, p in paths.items() if sizes[f] is not None}
        if present:
            good, bad = _record_readback(repo, collection, task, present, diagnostics)
            stats["verified"] += good
            stats["failed"] += bad
        shutil.rmtree(work, ignore_errors=True)

    leads = copied(repo, collection.short).get(task.key, {}).get("leads", {})
    todo = [f for f in task.files if str(lead_minutes(f)) not in leads]
    for lo in range(0, max(len(todo), 1), BATCH_FILES):
        batch = todo[lo : lo + BATCH_FILES]
        if not wait_for_memory():
            raise MemoryError("free memory stayed under the floor")
        paths, sizes = download(batch)
        got = [f for f in batch if sizes[f] is not None]
        gone = [lead_minutes(f) for f in batch if sizes[f] is None]
        session = repo.writable_session("main")
        # Everything below reads the writable session, so a row is never judged on stale data.
        first_day = first_day_of(zarr.open_group(session.store, mode="r"))
        row = (task.day - first_day).days
        group = ensure_group(session, collection, paths[got[0]] if got else None, length)
        names = _names_of(group)
        for f in got:
            _write_file(group, collection, paths[f], row, steps.index(lead_minutes(f)), names)
        ledger = json.loads(json.dumps(dict(group.attrs.get(COPIED_ATTR, {}))))
        entry = ledger.setdefault(task.key, {"leads": {}, "lost_leads": [], "complete": False})
        for f in got:
            entry["leads"][str(lead_minutes(f))] = {"bytes": sizes[f], "verified": False}
        entry["lost_leads"] = sorted(set(entry["lost_leads"]) | set(task.lost) | set(gone))
        accounted = set(entry["leads"]) | {str(m) for m in entry["lost_leads"]}
        entry["complete"] = {str(s) for s in steps} <= accounted
        entry["copied_at"] = dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")
        group.attrs[COPIED_ATTR] = ledger
        session.commit(
            f"geos_cf_v2_fcst_copy/{collection.short}: {task.key} +{len(got)} file(s)",
            rebase_with=icechunk.ConflictDetector(),
        )
        if got:
            good, bad = _record_readback(
                repo, collection, task, {f: paths[f] for f in got}, diagnostics
            )
            stats["verified"] += good
            stats["failed"] += bad
            stats["bytes"] += sum(sizes[f] for f in got)
        shutil.rmtree(work, ignore_errors=True)
    return stats


# ----------------------------------------------------------------------------- expiry


def update_expiry(repo, tasks: Sequence[Task], absent: dict, now: dt.datetime) -> dict:
    """Move runs seen absent on two separate passes to the unavailable ledger.

    A run is sighted when this pass found it absent on a trusted page. A sighting is stored
    only if it is at least :data:`MIN_GAP` after the last; with two, at least that far
    apart, the run is unavailable. A run seen present clears its sightings, and is taken out
    of the unavailable ledger, with a revisions entry, if it was there.

    Returns:
        Counts of ``sighted``, ``unavailable`` and ``retracted``.
    """
    import icechunk
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    sightings = json.loads(json.dumps(dict(root.attrs.get(SIGHTINGS_ATTR, {}))))
    ledger = json.loads(json.dumps(dict(root.attrs.get(UNAVAILABLE_ATTR, {}))))
    stamp = now.isoformat(timespec="seconds")
    counts = {"sighted": 0, "unavailable": 0, "retracted": 0}
    changed = False
    for task in tasks:
        if sightings.get(task.collection, {}).pop(task.key, None) is not None:
            changed = True
        if ledger.get(task.collection, {}).pop(task.key, None) is not None:
            counts["retracted"] += 1
            changed = True
            add_revision(
                root,
                f"retracted {task.collection} {task.key} from {UNAVAILABLE_ATTR}: the portal "
                "lists it again",
                session.snapshot_id,
            )
    for name, runs in absent.items():
        have = copied(repo, Collection(STREAM, name).short)
        for key, lost in runs.items():
            if key in ledger.get(name, {}) or have.get(key, {}).get("complete"):
                continue
            seen = sightings.setdefault(name, {}).setdefault(key, [])
            if not seen or now - dt.datetime.fromisoformat(seen[-1]) >= MIN_GAP:
                seen.append(stamp)
                counts["sighted"] += 1
                changed = True
            if len(seen) >= 2 and now - dt.datetime.fromisoformat(seen[0]) >= MIN_GAP:
                ledger.setdefault(name, {})[key] = {
                    "leads_lost": lost,
                    "reason": "absent from trusted listings on separate passes",
                    "sightings": list(seen),
                    "recorded": stamp,
                }
                counts["unavailable"] += 1
    if changed:
        root.attrs.update({SIGHTINGS_ATTR: sightings, UNAVAILABLE_ATTR: ledger})
        session.commit(
            f"geos_cf_v2_fcst_copy: expiry {counts}", rebase_with=icechunk.ConflictDetector()
        )
    return counts


def run(
    portal: Portal,
    repo,
    scratch: pathlib.Path,
    since: dt.date | None = None,
    today: dt.date | None = None,
    budget: float | None = None,
    workers: int = 2,
    dry_run: bool = False,
    now: dt.datetime | None = None,
    prefix: str | None = None,
) -> dict:
    """One pass: copy what is due, then update the expiry ledger.

    Args:
        portal: The NCCS portal (or a local mirror).
        repo: The copy store, from :func:`open_repo`.
        scratch: Where downloads wait before they are written and read back.
        since: First run day to look at; the store's ``first_day`` by default.
        today: The day the pass runs (UTC today by default).
        budget: Seconds after which no tier above 0 task is started; None for no limit.
        workers: Downloads at once within a batch.
        dry_run: Plan only.
        now: The time of the pass (UTC now by default).
        prefix: The store's prefix, to find runs a sibling store holds and skip them.

    Returns:
        Counts: ``copied`` runs, ``skipped`` (budget), ``failed``, ``bytes``, ``expiry``.
    """
    import zarr

    now = now or dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    today = today or now.date()
    first_day = first_day_of(zarr.open_group(repo.readonly_session("main").store, mode="r"))
    since = max(since or first_day, first_day)
    mine = set(
        zarr.open_group(repo.readonly_session("main").store, mode="r").attrs.get(
            COLLECTIONS_ATTR, TIERS
        )
    )
    tasks, absent = observe(portal, since, today)
    held = held_elsewhere(repo, prefix) if prefix else {}
    tasks = [t for t in tasks if t.collection in mine and t.key not in held.get(t.collection, ())]
    absent = {
        name: {k: v for k, v in runs.items() if k not in held.get(name, ())}
        for name, runs in absent.items()
        if name in mine
    }
    length = (today - first_day).days + 1
    stats = {"copied": 0, "skipped": 0, "failed": 0, "bytes": 0, "expiry": {}}
    if not dry_run:
        extend_groups(repo, today)
    started = time.monotonic()
    for task in tasks:
        short = Collection(STREAM, task.collection).short
        entry = copied(repo, short).get(task.key, {})
        unverified = any(not lead["verified"] for lead in entry.get("leads", {}).values())
        if entry.get("complete") and not unverified:
            continue
        if dry_run:
            logger.info(f"would copy {task.collection} {task.key}: {len(task.files)} files")
            continue
        if task.tier > 0 and budget is not None and time.monotonic() - started > budget:
            stats["skipped"] += 1
            continue
        try:
            result = copy_run(repo, task, scratch, length, workers)
        except MemoryError:
            logger.warning("memory stayed under the floor; pass ends")
            stats["skipped"] += 1
            break
        except Exception as exc:  # noqa: BLE001 - retried next pass
            logger.warning(f"{task.collection} {task.key}: {exc}")
            stats["failed"] += 1
            continue
        stats["failed"] += result["failed"]
        if result["failed"]:
            continue
        stats["copied"] += 1
        stats["bytes"] += result["bytes"]
        logger.info(f"{task.collection} {task.key}: {result['bytes'] / 1e6:.0f} MB, {result}")
    if not dry_run:
        stats["expiry"] = update_expiry(repo, tasks, absent, now)
    return stats


def main(argv: Sequence[str] | None = None) -> int:
    """Command line: one pass."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--since", type=dt.date.fromisoformat, default=None)
    parser.add_argument("--first-day", type=dt.date.fromisoformat, default=DEFAULT_SINCE)
    parser.add_argument("--budget-minutes", type=float, default=None)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--portal", default=PORTAL)
    parser.add_argument("--store-prefix", default=STORE_PREFIX)
    parser.add_argument(
        "--sibling-store",
        action="append",
        default=[],
        help="another host's store; runs it holds are not copied again (repeatable)",
    )
    parser.add_argument(
        "--allow-foreign-groups",
        action="store_true",
        help="freeze groups a legacy store holds outside its collections instead of refusing",
    )
    parser.add_argument(
        "--collections",
        default=None,
        help="comma-separated full collection names this store takes (default: all nine)",
    )
    parser.add_argument("--scratch", type=pathlib.Path, default=None)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    scratch = args.scratch or pathlib.Path(get_config().scratch_dir) / "geos_cf_copy"
    chosen = args.collections.split(",") if args.collections else None
    repo = open_repo(
        args.store_prefix,
        args.first_day,
        chosen,
        siblings=args.sibling_store,
        allow_foreign_groups=args.allow_foreign_groups,
        read_only=args.dry_run,
    )
    if repo is None:  # a dry run against a store that does not exist yet: plan only
        share = set(clean_collections(chosen) or TIERS)
        today = dt.datetime.now(dt.timezone.utc).date()
        tasks, _ = observe(Portal(args.portal), args.since or args.first_day, today)
        for task in (t for t in tasks if t.collection in share):
            logger.info(f"would copy {task.collection} {task.key}: {len(task.files)} files")
        return 0
    budget = None if args.budget_minutes is None else args.budget_minutes * 60
    stats = run(
        Portal(args.portal),
        repo,
        scratch,
        args.since,
        budget=budget,
        workers=args.workers,
        dry_run=args.dry_run,
        prefix=args.store_prefix,
    )
    logger.info(f"pass done: {stats}")
    return 1 if stats["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
