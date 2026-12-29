r"""A listing-only ledger of every NEXRAD Level II object on ``s3://unidata-nexrad-level2``.

NOAA's Level II archive (WSR-88D, TDWR and the Pacific and test sites, June 1991 to today,
about 200 radars and 300 million objects) is one object per volume scan, keyed::

    YYYY/MM/DD/SITE/SITEYYYYMMDD_HHMMSS<suffix>

with suffixes such as ``_V06`` (bzip2 LDM records), ``_V06.gz`` and ``.gz`` (whole-file gzip,
before about 2016), ``_V06_MDM`` (metadata only) and the rare ``_V08.001``. The bucket is
permanent and anonymous. This module records every listed object in
``bkr/precipradar/nexrad_level2_ledger.icechunk`` from the bucket listing alone, without
reading a byte of any object. It is the time index the in-place readers and the reference
builder work from, and covers the gzip era that cannot be referenced sweep by sweep.

Layout (zarr v3, one Icechunk repository):

``/`` one row per volume object on dimension ``volume``, sorted by ``time``, then ``site``,
    then ``suffix``, so ``time`` never decreases along the axis:

    ``time``           int64 seconds since 1970-01-01, the volume time in the object name
    ``site``           int16 index into the root attribute ``sites`` (``"KTLX"`` ...)
    ``suffix``         int16 index into the root attribute ``suffixes`` (``"_V06"`` ...)
    ``prefix_day``     int32 days since 1970-01-01, the ``YYYY/MM/DD/`` prefix it is under
    ``size``           int64 bytes
    ``last_modified``  int64 seconds since 1970-01-01

``/irregular`` every other listed object (a key that is not of the form above, a suffix
    longer than 16 characters, a volume time more than a day from its prefix day, a key
    that does not rebuild exactly), on dimension ``object``: ``key`` (the raw key),
    ``reason`` (code into the group attribute ``reasons``), ``prefix_day``, ``size`` and
    ``last_modified``.

``/days`` one row per listed prefix day on dimension ``day``: ``day``, ``listed`` (objects
    the listing returned), ``volumes`` and ``irregular`` (how they were filed) and
    ``listed_at`` (when the day was listed).

``/months`` one row per written calendar month on dimension ``month``: ``month`` (months
    since 1970-01), ``start`` and ``count`` (its rows on ``volume``) and ``fetched_at``.

Times use ``INT64_MIN`` as the fill value, never a valid time.

A month is the volumes whose *time* falls in it, so a volume stamped just after midnight
under the previous day's prefix lands in order. It is written in one commit, with its
irregular objects (those under its own prefix days) and its day and month rows, once its
last day ended ``SETTLE`` ago: the month in progress is never written. A month whose share
of irregular objects is above ``MAX_IRREGULAR_SHARE`` is refused. A commit that loses a race
writes nothing, and the month stays pending for the next run.

Objects that appear for a written month later are found by :func:`reconcile` and appended to
``bkr/precipradar/nexrad_level2_ledger_late.icechunk`` (the same groups, plus ``arrival`` on
every row), sorted the same way, with the ``revisions`` note in that store's attributes in
the same commit.

    python -m planetary_datasets.providers.nexrad.ledger --start 1991-06 --end 2026-11
    python -m planetary_datasets.providers.nexrad.ledger --catch-up --reconcile 2
    python -m planetary_datasets.providers.nexrad.ledger --verify 12 --seed 0

Memory: a month is held as numpy arrays (about 1.6 million rows and 35 bytes a row today),
plus one day's listing in flight per worker; listings, writes, reconciles and verifies never
hold more than one month. Measured on 2025-05 and 2025-06 (3.2 million rows) with 8 workers,
the peak resident set is 0.69 GB writing, 0.93 GB reconciling and 0.91 GB verifying.

Licence: NOAA data disseminated through NODD are open to the public and can be used as desired;
NOAA requests attribution for unaltered data and that no endorsement is implied.
"""

from __future__ import annotations

import argparse
import datetime as dt
import random
import re
import time as _time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Sequence

import numpy as np
import pandas as pd
from loguru import logger

BUCKET = "unidata-nexrad-level2"
REGION = "us-east-1"
PREFIX = "bkr/precipradar/nexrad_level2_ledger.icechunk"
LATE_PREFIX = "bkr/precipradar/nexrad_level2_ledger_late.icechunk"
USER_AGENT = "planetary-datasets-index/1.0"
FIRST_MONTH = "1991-06"
#: The first month the forward ledger writes; the months before are the deferred backfill.
FORWARD_FIRST_MONTH = "2027-01"
#: A month is written once its last day ended this long ago.
SETTLE = dt.timedelta(days=3)
#: Refuse a month when more of its listed objects than this are irregular.
MAX_IRREGULAR_SHARE = 0.01
#: Rows per chunk on ``volume`` (about 20 days of today's archive). Each commit rewrites the
#: partial last chunk, so a month per commit writes each row about twice.
CHUNK_ROWS = 1_000_000
SMALL_CHUNK = 4096
REVISIONS_KEPT = 100
#: Listing retries: tries per day and the jittered exponential backoff cap, in seconds.
TRIES = 6
BACKOFF_CAP = 120.0
TIME_FILL = int(np.iinfo(np.int64).min)
EPOCH_S = "seconds since 1970-01-01"
EPOCH_DAY = dt.date(1970, 1, 1)
KEY_RE = re.compile(
    r"^(?P<prefix>\d{4}/\d\d/\d\d)/(?P<site>[A-Z0-9]{4})/"
    r"(?P=site)(?P<stamp>\d{8}_\d{6})(?P<suffix>[A-Za-z0-9_.]*)$"
)
SUFFIX_MAX = 16
#: How far a volume time may be from the start of its prefix day and still be a volume.
DAY_SLACK = (dt.timedelta(days=-1), dt.timedelta(days=2))
REASONS = [
    "not_volume_name",
    "suffix_too_long",
    "bad_timestamp",
    "day_mismatch",
    "key_mismatch",
]
VOLUME_ARRAYS = {
    "time": "int64",
    "site": "int16",
    "suffix": "int16",
    "prefix_day": "int32",
    "size": "int64",
    "last_modified": "int64",
}
IRREGULAR_ARRAYS = {
    "key": str,
    "reason": "int16",
    "prefix_day": "int32",
    "size": "int64",
    "last_modified": "int64",
}
DAY_ARRAYS = {
    "day": "int32",
    "listed": "int64",
    "volumes": "int64",
    "irregular": "int64",
    "listed_at": "int64",
}
MONTH_ARRAYS = {"month": "int32", "start": "int64", "count": "int64", "fetched_at": "int64"}
TIME_ARRAYS = {"time", "last_modified", "listed_at", "fetched_at", "arrival"}
COLUMNS = ["key", "site", "time", "suffix", "size", "last_modified", "late"]
LICENSE = (
    "NOAA data disseminated through NODD are open to the public and can be used as desired. "
    "NOAA requests attribution for unaltered NOAA data and that no endorsement by or "
    "affiliation with NOAA is stated or implied."
)
CITATION = (
    "NOAA National Weather Service (NWS) Radar Operations Center (1991): NOAA Next Generation "
    "Radar (NEXRAD) Level 2 Base Data. NOAA National Centers for Environmental Information. "
    "doi:10.7289/V5W9574V. Accessed through NOAA Open Data Dissemination "
    "(s3://unidata-nexrad-level2)."
)


class IrregularMonth(ValueError):
    """A month has more irregular objects than :data:`MAX_IRREGULAR_SHARE` allows."""


@dataclass
class DayListing:
    """The objects of one ``YYYY/MM/DD/`` prefix, parsed into arrays."""

    day: dt.date
    listed_at: int
    time: np.ndarray
    site: np.ndarray  # int16 codes into site_table
    suffix: np.ndarray  # int16 codes into suffix_table
    size: np.ndarray
    last_modified: np.ndarray
    irregular_key: list[str]
    irregular_reason: np.ndarray
    irregular_size: np.ndarray
    irregular_modified: np.ndarray
    site_table: list[str] = field(default_factory=list)
    suffix_table: list[str] = field(default_factory=list)

    @property
    def listed(self) -> int:
        """Objects the listing returned for the day."""
        return len(self.time) + len(self.irregular_key)

    def only_irregular(self, keep: np.ndarray) -> DayListing:
        """The day with no volumes and only the irregular objects at positions ``keep``."""
        return DayListing(
            day=self.day,
            listed_at=self.listed_at,
            time=self.time[:0],
            site=self.site[:0],
            suffix=self.suffix[:0],
            size=self.size[:0],
            last_modified=self.last_modified[:0],
            irregular_key=[self.irregular_key[i] for i in keep],
            irregular_reason=self.irregular_reason[keep],
            irregular_size=self.irregular_size[keep],
            irregular_modified=self.irregular_modified[keep],
            site_table=self.site_table,
            suffix_table=self.suffix_table,
        )


def _seconds(value: dt.datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=dt.timezone.utc)
    return int(value.timestamp())


def _day_number(day: dt.date) -> int:
    return (day - EPOCH_DAY).days


def _month_number(month: pd.Period) -> int:
    return (month.year - 1970) * 12 + month.month - 1


def _month_period(number: int) -> pd.Period:
    return pd.Period(year=1970 + number // 12, month=number % 12 + 1, freq="M")


def _iso(seconds: int) -> str:
    return dt.datetime.fromtimestamp(seconds, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_key(day: dt.date, site: str, seconds: int, suffix: str) -> str:
    """The object key of a volume listed under the prefix of ``day``."""
    stamp = dt.datetime.fromtimestamp(seconds, dt.timezone.utc).strftime("%Y%m%d_%H%M%S")
    return f"{day:%Y/%m/%d}/{site}/{site}{stamp}{suffix}"


def classify(day: dt.date, path: str) -> tuple[str, int, str] | str:
    """File one key listed under the prefix of ``day``.

    Returns:
        ``(site, seconds, suffix)`` for a volume, else the reason it is irregular (one of
        :data:`REASONS`).
    """
    match = KEY_RE.match(path)
    if match is None:
        return "not_volume_name"
    if len(match["suffix"]) > SUFFIX_MAX:
        return "suffix_too_long"
    try:
        stamp = dt.datetime.strptime(match["stamp"], "%Y%m%d_%H%M%S")
        prefix = dt.datetime.strptime(match["prefix"], "%Y/%m/%d")
    except ValueError:
        return "bad_timestamp"
    start = dt.datetime.combine(day, dt.time())
    if prefix != start or not (start + DAY_SLACK[0] <= stamp < start + DAY_SLACK[1]):
        return "day_mismatch"
    seconds = _seconds(stamp)
    if build_key(day, match["site"], seconds, match["suffix"]) != path:
        return "key_mismatch"
    return match["site"], seconds, match["suffix"]


def parse_objects(day: dt.date, objects: Iterable[dict], listed_at: int = 0) -> DayListing:
    """File every listed object (``path``, ``size``, ``last_modified``) of ``day``'s prefix."""
    times, sites, suffixes, sizes, modified = [], [], [], [], []
    keys, reasons, odd_sizes, odd_modified = [], [], [], []
    site_index: dict[str, int] = {}
    suffix_index: dict[str, int] = {}
    for obj in objects:
        found = classify(day, obj["path"])
        if isinstance(found, str):
            keys.append(obj["path"])
            reasons.append(REASONS.index(found))
            odd_sizes.append(int(obj["size"]))
            odd_modified.append(_seconds(obj["last_modified"]))
            continue
        sites.append(site_index.setdefault(found[0], len(site_index)))
        times.append(found[1])
        suffixes.append(suffix_index.setdefault(found[2], len(suffix_index)))
        sizes.append(int(obj["size"]))
        modified.append(_seconds(obj["last_modified"]))
    return DayListing(
        day=day,
        listed_at=listed_at,
        time=np.array(times, dtype="int64"),
        site=np.array(sites, dtype="int16"),
        suffix=np.array(suffixes, dtype="int16"),
        size=np.array(sizes, dtype="int64"),
        last_modified=np.array(modified, dtype="int64"),
        irregular_key=keys,
        irregular_reason=np.array(reasons, dtype="int16"),
        irregular_size=np.array(odd_sizes, dtype="int64"),
        irregular_modified=np.array(odd_modified, dtype="int64"),
        site_table=list(site_index),
        suffix_table=list(suffix_index),
    )


def source_store():
    """The anonymous obstore client of the bucket, with retries and a generic User-Agent."""
    from obstore.store import S3Store

    return S3Store(
        BUCKET,
        region=REGION,
        skip_signature=True,
        client_options={"user_agent": USER_AGENT, "timeout": dt.timedelta(seconds=120)},
        retry_config={
            "max_retries": 8,
            "backoff": {
                "init_backoff": dt.timedelta(seconds=1),
                "max_backoff": dt.timedelta(seconds=60),
                "base": 2,
            },
            "retry_timeout": dt.timedelta(minutes=5),
        },
    )


def retryable(exc: BaseException) -> bool:
    """Throttling (429), server errors (5xx) and errors with no HTTP status are retried."""
    if isinstance(exc, ValueError):
        return False
    status = re.search(r"\bstatus\b\D{0,12}(\d{3})\b", str(exc), re.IGNORECASE)
    return status is None or status[1] == "429" or status[1].startswith("5")


def with_retries(
    call: Callable[[], Any],
    tries: int = TRIES,
    cap: float = BACKOFF_CAP,
    sleep: Callable[[float], None] = _time.sleep,
    rng: random.Random | None = None,
):
    """``call()``, retried with full-jitter exponential backoff capped at ``cap`` seconds."""
    rng = rng or random.Random()
    for attempt in range(tries):
        try:
            return call()
        except Exception as exc:
            if attempt == tries - 1 or not retryable(exc):
                raise
            delay = rng.uniform(0, min(cap, 2.0**attempt))
            logger.warning(f"listing failed ({type(exc).__name__}: {exc}); retry in {delay:.1f}s")
            sleep(delay)
    raise AssertionError("unreachable")


def list_day(day: dt.date, store=None) -> DayListing:
    """List and parse one prefix day of the bucket, retrying transient failures."""
    import obstore

    store = store if store is not None else source_store()

    def once() -> DayListing:
        listed_at = _seconds(dt.datetime.now(dt.timezone.utc))
        objects = (o for batch in obstore.list(store, prefix=f"{day:%Y/%m/%d}/") for o in batch)
        return parse_objects(day, objects, listed_at)

    return with_retries(once)


def _month_days(month: pd.Period) -> list[dt.date]:
    first = month.start_time.date()
    return [first + dt.timedelta(days=i) for i in range(month.days_in_month)]


def _listing_days(month: pd.Period) -> list[dt.date]:
    own = _month_days(month)
    return [own[0] - dt.timedelta(days=1), *own, own[-1] + dt.timedelta(days=1)]


@dataclass
class MonthRows:
    """A calendar month's volumes, irregular objects and day rows, ready to write."""

    month: pd.Period
    volumes: dict[str, np.ndarray]
    site_codes: np.ndarray
    site_table: list[str]
    suffix_codes: np.ndarray
    suffix_table: list[str]
    irregular: list[DayListing]
    days: list[DayListing]

    @property
    def site_names(self) -> np.ndarray:
        """Site of each row (object strings)."""
        return np.array(self.site_table, dtype=object)[self.site_codes]

    @property
    def suffix_names(self) -> np.ndarray:
        """Suffix of each row (object strings)."""
        return np.array(self.suffix_table, dtype=object)[self.suffix_codes]

    def keys(self) -> list[str]:
        """Object keys of the volumes, in row order."""
        return [
            build_key(EPOCH_DAY + dt.timedelta(days=int(d)), str(s), int(t), str(x))
            for d, s, t, x in zip(
                self.volumes["prefix_day"],
                self.site_names,
                self.volumes["time"],
                self.suffix_names,
                strict=True,
            )
        ]


def _has_repeats(prefix_day, time, site, suffix) -> bool:
    """Whether two rows share prefix day, time, site and suffix (that is, a key).

    ``site`` and ``suffix`` are integer codes.
    """
    if len(time) < 2:
        return False
    order = np.lexsort((suffix, site, time, prefix_day))
    same = np.ones(len(time) - 1, dtype=bool)
    for column in (prefix_day, time, site, suffix):
        ordered = column[order]
        same &= ordered[1:] == ordered[:-1]
    return bool(same.any())


def collect_month(month: pd.Period, listings: dict[dt.date, DayListing]) -> MonthRows:
    """The rows of ``month`` from the listings of its prefix days and the day either side.

    Raises:
        IrregularMonth: Too many of the month's own listed objects are irregular.
        ValueError: A key repeats.
    """
    lo = _seconds(month.start_time.to_pydatetime())
    hi = _seconds((month + 1).start_time.to_pydatetime())
    parts = []
    for day in _listing_days(month):
        listing = listings[day]
        inside = np.flatnonzero((listing.time >= lo) & (listing.time < hi))
        parts.append((day, listing, inside))
    # Integer codes throughout: sorting unicode arrays costs hundreds of bytes a row.
    # The month's tables are sorted, so code order is name order and ties sort by name.
    site_table = sorted({n for p in parts for n in p[1].site_table})
    suffix_table = sorted({n for p in parts for n in p[1].suffix_table})

    def recode(local: np.ndarray, local_table: list[str], table: list[str]) -> np.ndarray:
        where = {n: i for i, n in enumerate(table)}
        lookup = np.array([where[n] for n in local_table] or [0], dtype="int16")
        return lookup[local]

    time = np.concatenate([p[1].time[p[2]] for p in parts])
    site_codes = np.concatenate(
        [recode(p[1].site[p[2]], p[1].site_table, site_table) for p in parts]
    )
    suffix_codes = np.concatenate(
        [recode(p[1].suffix[p[2]], p[1].suffix_table, suffix_table) for p in parts]
    )
    prefix_day = np.concatenate(
        [np.full(len(p[2]), _day_number(p[0]), dtype="int32") for p in parts]
    )
    size = np.concatenate([p[1].size[p[2]] for p in parts])
    modified = np.concatenate([p[1].last_modified[p[2]] for p in parts])
    order = np.lexsort((suffix_codes, site_codes, time))
    volumes = {
        "time": time[order],
        "prefix_day": prefix_day[order],
        "size": size[order],
        "last_modified": modified[order],
    }
    site_codes, suffix_codes = site_codes[order], suffix_codes[order]
    own = [listings[d] for d in _month_days(month)]
    rows = MonthRows(month, volumes, site_codes, site_table, suffix_codes, suffix_table, own, own)
    if _has_repeats(volumes["prefix_day"], volumes["time"], site_codes, suffix_codes):
        raise ValueError(f"{month}: a volume key repeats")
    listed = sum(x.listed for x in own)
    odd = sum(len(x.irregular_key) for x in own)
    if listed and odd / listed > MAX_IRREGULAR_SHARE:
        raise IrregularMonth(f"{month}: {odd} of {listed} listed objects are irregular")
    return rows


def _open_group(session, create: bool):
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        return zarr.open_group(session.store, mode="r+")
    except GroupNotFoundError:
        if not create:
            raise
        return zarr.open_group(session.store, mode="w")


def _require_arrays(group, arrays: dict, dim: str, chunk: int, extra: Sequence[str] = ()):
    from zarr.codecs import ZstdCodec

    for name in [*arrays, *extra]:
        if name in group:
            continue
        dtype = arrays.get(name, "int64")
        kwargs: dict[str, Any] = {}
        if dtype is not str:
            kwargs["compressors"] = ZstdCodec(level=9)
            kwargs["fill_value"] = TIME_FILL if name in TIME_ARRAYS else 0
        array = group.create_array(
            name, shape=(0,), chunks=(chunk,), dtype=dtype, dimension_names=[dim], **kwargs
        )
        if name in TIME_ARRAYS:
            array.attrs["units"] = EPOCH_S
        elif name in ("day", "prefix_day"):
            array.attrs["units"] = "days since 1970-01-01"
        elif name == "month":
            array.attrs["units"] = "months since 1970-01"


def _create(root, late: bool = False) -> None:
    extra = ["arrival"] if late else []
    _require_arrays(root, VOLUME_ARRAYS, "volume", CHUNK_ROWS, extra)
    odd = root.require_group("irregular")
    _require_arrays(odd, IRREGULAR_ARRAYS, "object", SMALL_CHUNK, extra)
    odd.attrs["reasons"] = REASONS
    if not late:
        _require_arrays(root.require_group("days"), DAY_ARRAYS, "day", SMALL_CHUNK)
        _require_arrays(root.require_group("months"), MONTH_ARRAYS, "month", SMALL_CHUNK)


def _recode(table: list[str], names: list[str], codes: np.ndarray) -> np.ndarray:
    """``codes`` into ``names`` as codes into the store's ``table`` (extended in place)."""
    index = {v: i for i, v in enumerate(table)}
    for name in names:
        if name not in index:
            index[name] = len(table)
            table.append(name)
    if len(table) > np.iinfo(np.int16).max:
        raise ValueError("more than 32767 distinct sites or suffixes")
    lookup = np.array([index[n] for n in names] or [0], dtype="int16")
    return lookup[np.asarray(codes, dtype="int64")]


def _append(array, values) -> None:
    if len(values):
        if array.dtype.kind in ("T", "O", "U"):
            array.append(np.asarray(values, dtype=object))
        else:
            array.append(np.asarray(values).astype(array.dtype))


def _append_irregular(group, listings: Sequence[DayListing], arrival: int | None = None) -> int:
    keys = [k for listing in listings for k in listing.irregular_key]
    if not keys:
        return 0
    _append(group["key"], keys)
    _append(group["reason"], np.concatenate([x.irregular_reason for x in listings]))
    days = [np.full(len(x.irregular_key), _day_number(x.day), "int32") for x in listings]
    _append(group["prefix_day"], np.concatenate(days))
    _append(group["size"], np.concatenate([x.irregular_size for x in listings]))
    _append(group["last_modified"], np.concatenate([x.irregular_modified for x in listings]))
    if arrival is not None:
        _append(group["arrival"], np.full(len(keys), arrival, dtype="int64"))
    return len(keys)


def _table(repo, name: str, arrays: dict) -> pd.DataFrame | None:
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")[name]
    except (GroupNotFoundError, KeyError):
        return None
    return pd.DataFrame({k: group[k][:] for k in arrays})


def written_months(repo) -> list[pd.Period]:
    """Calendar months in the ledger, ascending."""
    table = _table(repo, "months", MONTH_ARRAYS)
    return [_month_period(int(m)) for m in table["month"]] if table is not None else []


def _commit(session, message: str):
    return session.commit(message)


def write_month(repo, rows: MonthRows, fetched_at: int | None = None) -> int:
    """Append one calendar month in one commit; returns volumes appended.

    Raises:
        ValueError: The month does not follow the ledger's last month, or its first time is
            earlier than the ledger's last.
        icechunk.ConflictError: Another writer committed first; nothing is written.
    """
    months = written_months(repo)
    if months and rows.month != months[-1] + 1:
        raise ValueError(f"month {rows.month} does not follow the ledger's last {months[-1]}")
    fetched_at = fetched_at or _seconds(dt.datetime.now(dt.timezone.utc))
    times = rows.volumes["time"]
    if len(times) and (np.diff(times) < 0).any():
        raise ValueError(f"{rows.month}: rows are not sorted by time")
    session = repo.writable_session("main")
    root = _open_group(session, create=not months)
    _create(root)
    attrs = dict(root.attrs)
    start = int(root["time"].shape[0])
    tail = root["time"][start - 1 :] if start else np.zeros(0, "int64")
    if len(tail) and len(times) and times[0] < tail[0]:
        raise ValueError(f"{rows.month}: time would decrease along volume")
    sites, suffixes = list(attrs.get("sites", [])), list(attrs.get("suffixes", []))
    _append(root["site"], _recode(sites, rows.site_table, rows.site_codes))
    _append(root["suffix"], _recode(suffixes, rows.suffix_table, rows.suffix_codes))
    for name, values in rows.volumes.items():
        _append(root[name], values)
    odd = _append_irregular(root["irregular"], rows.irregular)
    days = root["days"]
    _append(days["day"], [_day_number(x.day) for x in rows.days])
    _append(days["listed"], [x.listed for x in rows.days])
    _append(days["volumes"], [len(x.time) for x in rows.days])
    _append(days["irregular"], [len(x.irregular_key) for x in rows.days])
    _append(days["listed_at"], [x.listed_at for x in rows.days])
    table = root["months"]
    _append(table["month"], [_month_number(rows.month)])
    _append(table["start"], [start])
    _append(table["count"], [len(times)])
    _append(table["fetched_at"], [fetched_at])
    root.attrs.update(
        {
            **_static_attrs(),
            "sites": sites,
            "suffixes": suffixes,
            "first_month": attrs.get("first_month", str(rows.month)),
            "last_month": str(rows.month),
            "rows": start + len(times),
            "last_fetched": _iso(fetched_at),
            "late_store": LATE_PREFIX,
        }
    )
    _commit(session, f"nexrad level2 ledger {rows.month}: {len(times)} volumes, {odd} irregular")
    return len(times)


def _static_attrs() -> dict[str, Any]:
    return {
        "title": "NEXRAD Level II object ledger (listing of s3://unidata-nexrad-level2)",
        "source": f"s3://{BUCKET}/ (anonymous, {REGION}), listed with ListObjectsV2",
        "key_pattern": "YYYY/MM/DD/SITE/SITEYYYYMMDD_HHMMSS<suffix>; see select()",
        "license": LICENSE,
        "citation": CITATION,
        "note": "An index only: no object is read or copied. Rows are sorted by time, site, "
        "suffix; select rows and rebuild keys with "
        "planetary_datasets.providers.nexrad.ledger.select. Objects found after their month "
        "was written are in the late store.",
    }


def _list_days(days: Sequence[dt.date], store, lister, workers: int) -> dict[dt.date, Any]:
    if not days:
        return {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        return dict(zip(days, pool.map(lambda d: lister(d, store), days), strict=True))


def settled_month(today: dt.date | None = None) -> pd.Period:
    """The newest month whose last day and the next day's prefix ended ``SETTLE`` ago."""
    today = today or dt.datetime.now(dt.timezone.utc).date()
    month = pd.Period(today, freq="M")
    while (month + 1).start_time.date() + dt.timedelta(days=1) + SETTLE > today:
        month -= 1
    return month


def run(
    repo,
    start,
    end,
    workers: int = 8,
    store=None,
    lister: Callable = list_day,
    today: dt.date | None = None,
) -> int:
    """Write the calendar months ``[start, end]`` that are settled and not yet written.

    A month that loses a commit race stops the run and stays pending.

    Returns:
        Volumes appended.
    """
    import icechunk

    months = written_months(repo)
    month = pd.Period(start, freq="M")
    if months:
        if month > months[-1] + 1:
            raise ValueError(f"start {month} leaves a gap after the ledger's last {months[-1]}")
        month = max(month, months[-1] + 1)
    last = min(pd.Period(end, freq="M"), settled_month(today))
    store = store if store is not None else source_store()
    total = 0
    cache: dict[dt.date, Any] = {}
    while month <= last:
        need = _listing_days(month)
        cache = {d: cache[d] for d in need if d in cache}
        cache.update(_list_days([d for d in need if d not in cache], store, lister, workers))
        rows = collect_month(month, cache)
        try:
            total += write_month(repo, rows)
        except icechunk.ConflictError as exc:
            logger.warning(f"{month}: lost a commit race ({exc}); it stays pending")
            break
        logger.info(f"ledger {month}: {len(rows.volumes['time'])} volumes ({total} so far)")
        month += 1
    return total


def _select_one(repo, start, end, sites, late: bool) -> pd.DataFrame:
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
        times = group["time"]
    except (GroupNotFoundError, KeyError):
        return pd.DataFrame(columns=COLUMNS)
    lo_s = _seconds(pd.Timestamp(start).to_pydatetime())
    hi_s = _seconds(pd.Timestamp(end).to_pydatetime())
    if late:
        lo, hi = 0, int(times.shape[0])
    else:
        table = pd.DataFrame({k: group["months"][k][:] for k in MONTH_ARRAYS})
        first = _month_number(pd.Period(pd.Timestamp(start), freq="M"))
        last = _month_number(pd.Period(pd.Timestamp(end) - pd.Timedelta("1s"), freq="M"))
        chosen = table[(table["month"] >= first) & (table["month"] <= last)]
        if chosen.empty:
            return pd.DataFrame(columns=COLUMNS)
        lo = int(chosen["start"].iloc[0])
        hi = int(chosen["start"].iloc[-1] + chosen["count"].iloc[-1])
    frame = pd.DataFrame({k: group[k][lo:hi] for k in VOLUME_ARRAYS})
    frame = frame[(frame["time"] >= lo_s) & (frame["time"] < hi_s)].copy()
    site_table = np.array(list(group.attrs.get("sites", [])), dtype=object)
    suffix_table = np.array(list(group.attrs.get("suffixes", [])), dtype=object)
    frame["site"] = site_table[frame["site"].to_numpy()] if len(frame) else []
    frame["suffix"] = suffix_table[frame["suffix"].to_numpy()] if len(frame) else []
    if sites is not None:
        frame = frame[frame["site"].isin(list(sites))].copy()
    frame["key"] = [
        build_key(EPOCH_DAY + dt.timedelta(days=int(d)), s, int(t), x)
        for d, s, t, x in zip(
            frame["prefix_day"], frame["site"], frame["time"], frame["suffix"], strict=True
        )
    ]
    frame["time"] = pd.to_datetime(frame["time"], unit="s")
    frame["last_modified"] = pd.to_datetime(frame["last_modified"], unit="s")
    frame["late"] = late
    return frame[COLUMNS]


def select(repo, start, end, sites: Sequence[str] | None = None, late_repo=None) -> pd.DataFrame:
    """Volumes with a time in ``[start, end)``, optionally for some sites, with their keys.

    With ``late_repo`` the late store's volumes are included (column ``late``).

    Returns:
        A frame with the columns :data:`COLUMNS`, sorted by time, site and suffix.
    """
    frames = [_select_one(repo, start, end, sites, late=False)]
    if late_repo is not None:
        frames.append(_select_one(late_repo, start, end, sites, late=True))
    frames = [f for f in frames if len(f)]
    if not frames:
        return pd.DataFrame(columns=COLUMNS)
    frame = pd.concat(frames, ignore_index=True)
    return frame.sort_values(["time", "site", "suffix"], kind="stable").reset_index(drop=True)


def irregular(repo, late_repo=None, days: tuple[dt.date, dt.date] | None = None) -> pd.DataFrame:
    """Every irregular object.

    Returns:
        A frame with ``key``, ``reason``, ``prefix_day``, ``size``, ``last_modified`` and
        ``late``.
    """
    import zarr
    from zarr.errors import GroupNotFoundError

    frames = []
    for source, late in ((repo, False), (late_repo, True)):
        if source is None:
            continue
        try:
            group = zarr.open_group(source.readonly_session("main").store, mode="r")["irregular"]
        except (GroupNotFoundError, KeyError):
            continue
        if days is None:
            frame = pd.DataFrame({k: group[k][:] for k in IRREGULAR_ARRAYS})
        else:
            prefix_day = group["prefix_day"][:]
            lo, hi = ((d - EPOCH_DAY).days for d in days)
            rows = np.flatnonzero((prefix_day >= lo) & (prefix_day <= hi))
            if not len(rows):
                continue
            first, stop = int(rows[0]), int(rows[-1]) + 1
            frame = pd.DataFrame({k: group[k][first:stop] for k in IRREGULAR_ARRAYS})
            frame = frame[(frame["prefix_day"] >= lo) & (frame["prefix_day"] <= hi)]
        frame["reason"] = np.array(REASONS, dtype=object)[frame["reason"].to_numpy()]
        frame["prefix_day"] = [EPOCH_DAY + dt.timedelta(days=int(d)) for d in frame["prefix_day"]]
        frame["last_modified"] = pd.to_datetime(frame["last_modified"], unit="s")
        frame["late"] = late
        frames.append(frame)
    frames = [f for f in frames if len(f)]
    if not frames:
        return pd.DataFrame(columns=[*IRREGULAR_ARRAYS, "late"])
    return pd.concat(frames, ignore_index=True)


def _listed_month(month: pd.Period, store, lister, workers: int) -> MonthRows:
    return collect_month(month, _list_days(_listing_days(month), store, lister, workers))


@dataclass
class VolumeSet:
    """Volumes as integer columns: codes into ``site_table`` and ``suffix_table``."""

    prefix_day: np.ndarray
    time: np.ndarray
    site: np.ndarray
    suffix: np.ndarray
    size: np.ndarray
    last_modified: np.ndarray
    site_table: list[str]
    suffix_table: list[str]

    def __len__(self) -> int:
        return len(self.time)


def _listed_volumes(rows: MonthRows) -> VolumeSet:
    """The month's listed volumes, in row order."""
    v = rows.volumes
    return VolumeSet(
        v["prefix_day"],
        v["time"],
        rows.site_codes,
        rows.suffix_codes,
        v["size"],
        v["last_modified"],
        rows.site_table,
        rows.suffix_table,
    )


def _stored_volumes(repo, late_repo, month: pd.Period) -> VolumeSet:
    """The volumes of ``month`` in the ledger and the late store, codes over one table."""
    import zarr
    from zarr.errors import GroupNotFoundError

    lo, hi = (_seconds(t.to_pydatetime()) for t in _month_window(month))
    sites: list[str] = []
    suffixes: list[str] = []
    parts: dict[str, list[np.ndarray]] = {k: [] for k in VOLUME_ARRAYS}
    for source, late in ((repo, False), (late_repo, True)):
        if source is None:
            continue
        try:
            group = zarr.open_group(source.readonly_session("main").store, mode="r")
            count = int(group["time"].shape[0])
        except (GroupNotFoundError, KeyError):
            continue
        start, stop = 0, count
        if not late:
            table = pd.DataFrame({k: group["months"][k][:] for k in MONTH_ARRAYS})
            row = table[table["month"] == _month_number(month)]
            if row.empty:
                continue
            start = int(row["start"].iloc[0])
            stop = start + int(row["count"].iloc[0])
        if stop <= start:
            continue
        columns = {k: group[k][start:stop] for k in VOLUME_ARRAYS}
        inside = (columns["time"] >= lo) & (columns["time"] < hi)
        columns = {k: v[inside] for k, v in columns.items()}
        columns["site"] = _recode(sites, list(group.attrs.get("sites", [])), columns["site"])
        columns["suffix"] = _recode(
            suffixes, list(group.attrs.get("suffixes", [])), columns["suffix"]
        )
        for k, v in columns.items():
            parts[k].append(v)
    joined = {
        k: np.concatenate(v) if v else np.zeros(0, VOLUME_ARRAYS[k]) for k, v in parts.items()
    }
    return VolumeSet(
        joined["prefix_day"],
        joined["time"],
        joined["site"],
        joined["suffix"],
        joined["size"],
        joined["last_modified"],
        sites,
        suffixes,
    )


def _ids(volumes: VolumeSet, sites: list[str], suffixes: list[str]) -> np.ndarray:
    """One int64 per volume identifying its key, over the shared ``sites``/``suffixes``.

    Packs the time (34 bits), the prefix day relative to the time's day (2 bits, it is
    within a day either side), the site (10 bits) and the suffix (8 bits).
    """
    site = _recode(sites, volumes.site_table, volumes.site).astype("int64")
    suffix = _recode(suffixes, volumes.suffix_table, volumes.suffix).astype("int64")
    if len(sites) >= 1 << 10 or len(suffixes) >= 1 << 8:
        raise ValueError("too many sites or suffixes to pack a volume identity")
    time = volumes.time.astype("int64")
    shift = volumes.prefix_day.astype("int64") - np.floor_divide(time, 86_400) + 1
    if len(time) and (
        (time < 0).any() or (time >= 1 << 34).any() or (shift < 0).any() or (shift > 2).any()
    ):
        raise ValueError("a volume time or prefix day is outside the packed range")
    return (((time << 2) | shift) << 18) | (site << 8) | suffix


@dataclass
class Comparison:
    """Listed against stored volumes."""

    new: np.ndarray  # listed rows not stored, ascending
    extra: int  # stored volumes not listed
    changed: int  # in both, with a different size or modification time
    duplicates: int  # stored volumes whose key repeats


def _compare(listed: VolumeSet, stored: VolumeSet) -> Comparison:
    sites: list[str] = []
    suffixes: list[str] = []
    left = _ids(listed, sites, suffixes)
    right = _ids(stored, sites, suffixes)
    order = np.argsort(right, kind="stable")
    sorted_right = right[order]
    where = np.searchsorted(sorted_right, left)
    where = np.minimum(where, max(len(sorted_right) - 1, 0))
    found = sorted_right[where] == left if len(sorted_right) else np.zeros(len(left), dtype=bool)
    match = order[where[found]]
    changed = (listed.size[found] != stored.size[match]) | (
        listed.last_modified[found] != stored.last_modified[match]
    )
    return Comparison(
        new=np.flatnonzero(~found).astype("int64"),
        extra=int((~np.isin(right, left)).sum()),
        changed=int(changed.sum()),
        duplicates=int(len(right) - len(np.unique(right))),
    )


def _odd_frame(listings: Sequence[DayListing]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "key": pd.Series([k for x in listings for k in x.irregular_key], dtype=object),
            "size": np.concatenate([x.irregular_size for x in listings] or [np.zeros(0, int)]),
            "last_modified": np.concatenate(
                [x.irregular_modified for x in listings] or [np.zeros(0, int)]
            ),
        }
    )


def _stored_odd(repo, late_repo, month: pd.Period) -> pd.DataFrame:
    own = _month_days(month)
    odd = irregular(repo, late_repo, days=(own[0], own[-1]))
    seconds = (pd.to_datetime(odd["last_modified"]).astype("int64") // 10**9).to_numpy()
    return pd.DataFrame(
        {
            "key": pd.Series(odd["key"].to_numpy(), dtype=object),
            "size": odd["size"].to_numpy(dtype="int64"),
            "last_modified": seconds.astype("int64"),
        }
    )


def _month_window(month: pd.Period) -> tuple[pd.Timestamp, pd.Timestamp]:
    return month.start_time, (month + 1).start_time


def reconcile(
    repo,
    late_repo,
    month,
    store=None,
    lister: Callable = list_day,
    workers: int = 8,
    now: dt.datetime | None = None,
) -> int:
    """Append to ``late_repo`` the objects of a written ``month`` that the ledger lacks.

    Volumes and irregular objects listed now and in neither store are appended (volumes
    sorted by time, site and suffix) with their ``arrival`` (now), and the ``revisions``
    note (the last ``REVISIONS_KEPT``) and ``revisions_total`` go into the late store's
    attributes in the same commit. A lost commit race writes nothing; run it again.

    Returns:
        Late objects added (volumes and irregular).
    """
    month = pd.Period(month, freq="M")
    if month not in written_months(repo):
        raise ValueError(f"month {month} is not in the ledger")
    now = now or dt.datetime.now(dt.timezone.utc)
    store = store if store is not None else source_store()
    rows = _listed_month(month, store, lister, workers)
    pick = _compare(_listed_volumes(rows), _stored_volumes(repo, late_repo, month)).new
    known_odd = set(_stored_odd(repo, late_repo, month)["key"])
    odd = []
    for listing in rows.irregular:
        keep = np.array(
            [i for i, k in enumerate(listing.irregular_key) if k not in known_odd], dtype="int64"
        )
        if len(keep):
            odd.append(listing.only_irregular(keep))
    if not len(pick) and not odd:
        return 0
    arrival = _seconds(now)
    session = late_repo.writable_session("main")
    root = _open_group(session, create=True)
    _create(root, late=True)
    attrs = dict(root.attrs)
    if root["arrival"].shape[0] and arrival < int(root["arrival"][-1:][0]):
        raise ValueError("the late store has arrivals later than now; the clock went back")
    sites, suffixes = list(attrs.get("sites", [])), list(attrs.get("suffixes", []))
    _append(root["site"], _recode(sites, rows.site_table, rows.site_codes[pick]))
    _append(root["suffix"], _recode(suffixes, rows.suffix_table, rows.suffix_codes[pick]))
    for name, values in rows.volumes.items():
        _append(root[name], values[pick])
    _append(root["arrival"], np.full(len(pick), arrival, dtype="int64"))
    added_odd = _append_irregular(root["irregular"], odd, arrival)
    notes = list(attrs.get("revisions", []))
    notes.append(
        {"at": _iso(arrival), "month": str(month), "volumes": len(pick), "irregular": added_odd}
    )
    added = len(pick) + added_odd
    root.attrs.update(
        {
            **_static_attrs(),
            "sites": sites,
            "suffixes": suffixes,
            "revisions": notes[-REVISIONS_KEPT:],
            "revisions_total": int(attrs.get("revisions_total", 0)) + added,
            "main_store": PREFIX,
        }
    )
    _commit(session, f"nexrad level2 ledger late {month}: {len(pick)} volumes, {added_odd} odd")
    return added


def verify(
    repo, late_repo, months: Sequence, store=None, lister: Callable = list_day, workers: int = 8
) -> dict[str, dict]:
    """Re-list ``months`` and compare them with the ledger and the late store.

    Keys, sizes, modification times and counts are compared, for volumes and irregular
    objects both.

    Returns:
        ``{month: {"missing", "extra", "changed", "duplicates", "listed", "stored"}}`` for
        the months that differ; empty when they all match.
    """
    out = {}
    store = store if store is not None else source_store()
    for month in months:
        month = pd.Period(month, freq="M")
        rows = _listed_month(month, store, lister, workers)
        stored = _stored_volumes(repo, late_repo, month)
        volumes = _compare(_listed_volumes(rows), stored)
        odd_listed = _odd_frame(rows.irregular)
        odd_stored = _stored_odd(repo, late_repo, month)
        odd = odd_listed.merge(
            odd_stored.drop_duplicates("key"),
            on="key",
            how="outer",
            suffixes=("", "_stored"),
            indicator=True,
        )
        odd_both = odd[odd["_merge"] == "both"]
        odd_changed = (
            (odd_both["size"] != odd_both["size_stored"])
            | (odd_both["last_modified"] != odd_both["last_modified_stored"])
        ).sum()
        report = {
            "missing": len(volumes.new) + int((odd["_merge"] == "left_only").sum()),
            "extra": volumes.extra + int((odd["_merge"] == "right_only").sum()),
            "changed": volumes.changed + int(odd_changed),
            "duplicates": volumes.duplicates + int(odd_stored["key"].duplicated().sum()),
            "listed": len(rows.volumes["time"]) + len(odd_listed),
            "stored": len(stored) + len(odd_stored),
        }
        if any(report[k] for k in ("missing", "extra", "changed", "duplicates")):
            out[str(month)] = report
    return out


def sample_months(repo, count: int, seed: int) -> list[pd.Period]:
    """``count`` written months chosen with a seeded generator, ascending."""
    months = written_months(repo)
    return sorted(random.Random(seed).sample(months, min(count, len(months))))


def catch_up(
    repo,
    late_repo,
    reconcile_months: int = 2,
    store=None,
    lister=list_day,
    today=None,
    first_month: str = FIRST_MONTH,
) -> dict:
    """Write every settled month after the last one, then reconcile the newest written ones.

    Nothing before ``first_month`` is written: a ledger whose last month is earlier raises
    ValueError (:func:`run` refuses the gap) instead of filling the months between.

    A reconcile that loses a commit race writes nothing and is reported as ``None`` in
    ``late``; the next run reconciles that month again.
    """
    months = written_months(repo)
    first = pd.Period(first_month, freq="M")
    start = max(months[-1] + 1, first) if months else first
    store = store if store is not None else source_store()
    end = settled_month(today)
    rows = run(repo, start, end, store=store, lister=lister, today=today) if start <= end else 0
    import icechunk

    late: dict[str, int | None] = {}
    for month in written_months(repo)[-reconcile_months:] if reconcile_months else []:
        try:
            late[str(month)] = reconcile(repo, late_repo, month, store=store, lister=lister)
        except icechunk.ConflictError as exc:
            logger.warning(f"reconcile {month} lost a commit race, nothing written: {exc}")
            late[str(month)] = None
    return {"rows": rows, "late": late}


def main(argv: Sequence[str] | None = None) -> None:
    """Command line: write a range of months, catch up, reconcile and verify."""
    from planetary_datasets.config import get_config

    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument(
        "--start", default=None, help=f"write from this month (first: {FIRST_MONTH})"
    )
    parser.add_argument("--end", default=None, help="last month to write (default: settled)")
    parser.add_argument("--catch-up", action="store_true", help="from the last month on")
    parser.add_argument("--reconcile", type=int, default=0, help="reconcile the newest N months")
    parser.add_argument("--reconcile-month", action="append", default=[], help="YYYY-MM")
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--verify", type=int, default=0, help="re-list N sampled months")
    parser.add_argument("--seed", type=int, default=0)
    args = parser.parse_args(argv)
    cfg = get_config()
    repo, late_repo = cfg.icechunk_repo(PREFIX), cfg.icechunk_repo(LATE_PREFIX)
    store = source_store()
    if args.catch_up:
        logger.info(catch_up(repo, late_repo, args.reconcile, store=store))
    elif args.start or args.end:
        start = args.start or FIRST_MONTH
        run(repo, start, args.end or str(settled_month()), workers=args.workers, store=store)
    if not args.catch_up:
        for month in written_months(repo)[-args.reconcile :] if args.reconcile else []:
            logger.info(f"reconcile {month}: {reconcile(repo, late_repo, month, store=store)}")
    for month in args.reconcile_month:
        logger.info(f"reconcile {month}: {reconcile(repo, late_repo, month, store=store)}")
    if args.verify:
        months = sample_months(repo, args.verify, args.seed)
        result = verify(repo, late_repo, months, store=store, workers=args.workers)
        logger.info(f"verify {[str(m) for m in months]}: {result or 'all match'}")


if __name__ == "__main__":
    main()
