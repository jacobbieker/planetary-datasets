r"""A listing-only ledger of every NEXRAD Level II volume on ``s3://unidata-nexrad-level2``.

NOAA's Level II archive (WSR-88D, TDWR and the Pacific and test sites, June 1991 to today,
about 200 radars and 300 million objects) is one object per volume scan, keyed::

    YYYY/MM/DD/SITE/SITEYYYYMMDD_HHMMSS<suffix>

with suffixes such as ``_V06`` (bzip2 LDM records), ``_V06.gz`` and ``.gz`` (whole-file gzip,
before about 2016), ``_V06_MDM`` (metadata only) and the rare ``_V08.001``. The bucket is
permanent and anonymous. This module records each object's site, volume time, suffix, size
and modification time in ``bkr/precipradar/nexrad_level2_ledger.icechunk`` from the bucket
listing alone, without reading a byte of any volume. It is the time index the in-place
readers and the reference builder work from, and covers the gzip era that cannot be
referenced sweep by sweep.

Layout (zarr v3, one Icechunk repository):

``/`` arrays on dimension ``volume``, one row per object, ordered by listing day, then
    ``time``, ``site``, ``suffix``:

    ``time``           int64, seconds since 1970-01-01, the volume time in the object name
    ``site``           int16 index into the root attribute ``sites`` (``"KTLX"`` ...)
    ``suffix``         int16 index into the root attribute ``suffixes`` (``"_V06"`` ...)
    ``size``           int64 bytes
    ``last_modified``  int64, seconds since 1970-01-01

``/days`` arrays on dimension ``day``, one row per listed day (days with no objects too):

    ``day``        int32 days since 1970-01-01, the ``YYYY/MM/DD/`` prefix listed
    ``start``      int64 first row of the day on ``volume``
    ``count``      int64 rows of the day
    ``listed``     int64 objects the listing returned
    ``irregular``  int64 objects whose key is not of the form above (left out; the first
                   few are named in the root attribute ``irregular``)

The key of a row is rebuilt from its day, site, time and suffix (:func:`keys`); a row is only
written when the rebuilt key equals the listed one. Days are appended in ascending order, a
batch of days per commit with its ``days`` rows, and only once they ended ``SETTLE`` ago, so a
written day is never partial. Objects that appear later for a written day are found by
:func:`reconcile` and appended to ``bkr/precipradar/nexrad_level2_ledger_late.icechunk``
(same arrays plus ``arrival``) with a ``revisions`` note in this store's root attributes.

    python -m planetary_datasets.providers.nexrad.ledger --start 1991-06-01 --end 2026-12-25
    python -m planetary_datasets.providers.nexrad.ledger --catch-up

Licence: NOAA data disseminated through NODD are open to the public and can be used as desired;
NOAA requests attribution for unaltered data and that no endorsement is implied.
"""

from __future__ import annotations

import argparse
import datetime as dt
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any, Iterable, Sequence

import numpy as np
import pandas as pd
from loguru import logger

BUCKET = "unidata-nexrad-level2"
REGION = "us-east-1"
PREFIX = "bkr/precipradar/nexrad_level2_ledger.icechunk"
LATE_PREFIX = "bkr/precipradar/nexrad_level2_ledger_late.icechunk"
FIRST_DAY = dt.date(1991, 6, 1)
#: A day is listed once it ended this long ago.
SETTLE = dt.timedelta(days=3)
#: Rows per chunk on ``volume`` (about 20 days of today's archive). Each commit rewrites the
#: partial last chunk, so a commit of a month of days writes each row about twice.
CHUNK_ROWS = 1_000_000
DAY_CHUNK = 4096
#: Irregular keys named per day, and revisions notes kept.
IRREGULAR_KEPT = 20
REVISIONS_KEPT = 100
EPOCH = "seconds since 1970-01-01"
KEY_RE = re.compile(
    r"^(?P<y>\d{4})/(?P<m>\d\d)/(?P<d>\d\d)/(?P<site>[A-Z0-9]{4})/"
    r"(?P=site)(?P<stamp>\d{8}_\d{6})(?P<suffix>[A-Za-z0-9_.]{0,16})$"
)
VOLUME_ARRAYS = {
    "time": "int64",
    "site": "int16",
    "suffix": "int16",
    "size": "int64",
    "last_modified": "int64",
}
DAY_ARRAYS = {
    "day": "int32",
    "start": "int64",
    "count": "int64",
    "listed": "int64",
    "irregular": "int64",
}
LICENSE = (
    "NOAA data disseminated through NODD are open to the public and can be used as desired. "
    "NOAA requests attribution for unaltered NOAA data and that no endorsement by or "
    "affiliation with NOAA is stated or implied."
)


@dataclass
class DayListing:
    """The objects of one ``YYYY/MM/DD/`` prefix, parsed."""

    day: dt.date
    sites: list[str] = field(default_factory=list)
    times: list[int] = field(default_factory=list)
    suffixes: list[str] = field(default_factory=list)
    sizes: list[int] = field(default_factory=list)
    modified: list[int] = field(default_factory=list)
    listed: int = 0
    irregular: list[str] = field(default_factory=list)


def _seconds(value: dt.datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=dt.timezone.utc)
    return int(value.timestamp())


def parse_objects(day: dt.date, objects: Iterable[dict]) -> DayListing:
    """Parse listed objects (``path``, ``size``, ``last_modified``) of the prefix of ``day``.

    Keys that do not follow the naming scheme, that sit under another day's prefix, or whose
    rebuilt key differs from the listed one are counted as irregular and left out.
    """
    out = DayListing(day)
    rows = []
    for obj in objects:
        out.listed += 1
        path = obj["path"]
        match = KEY_RE.match(path)
        if match is None or (int(match["y"]), int(match["m"]), int(match["d"])) != (
            day.year,
            day.month,
            day.day,
        ):
            out.irregular.append(path)
            continue
        try:
            stamp = dt.datetime.strptime(match["stamp"], "%Y%m%d_%H%M%S")
        except ValueError:
            out.irregular.append(path)
            continue
        seconds = _seconds(stamp)
        site, suffix = match["site"], match["suffix"]
        if build_key(day, site, seconds, suffix) != path:
            out.irregular.append(path)
            continue
        rows.append((seconds, site, suffix, int(obj["size"]), _seconds(obj["last_modified"])))
    rows.sort()
    for seconds, site, suffix, size, modified in rows:
        out.times.append(seconds)
        out.sites.append(site)
        out.suffixes.append(suffix)
        out.sizes.append(size)
        out.modified.append(modified)
    return out


def build_key(day: dt.date, site: str, seconds: int, suffix: str) -> str:
    """The object key of a volume listed under ``day``."""
    stamp = dt.datetime.fromtimestamp(seconds, dt.timezone.utc).strftime("%Y%m%d_%H%M%S")
    return f"{day:%Y/%m/%d}/{site}/{site}{stamp}{suffix}"


def source_store():
    """The anonymous obstore client of the Level II bucket."""
    from obstore.store import S3Store

    return S3Store(BUCKET, region=REGION, skip_signature=True)


def list_day(day: dt.date, store=None) -> DayListing:
    """List and parse one day of the bucket."""
    import obstore

    store = store if store is not None else source_store()
    objects = (o for batch in obstore.list(store, prefix=f"{day:%Y/%m/%d}/") for o in batch)
    return parse_objects(day, objects)


def _days(start: dt.date, end: dt.date) -> list[dt.date]:
    return [start + dt.timedelta(days=i) for i in range((end - start).days + 1)]


def _open_root(session, create: bool):
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        return zarr.open_group(session.store, mode="r+" if not create else "a")
    except GroupNotFoundError:
        if not create:
            raise
        return zarr.open_group(session.store, mode="w")


def _create_arrays(root, late: bool = False) -> None:
    from zarr.codecs import ZstdCodec

    names = dict(VOLUME_ARRAYS, **({"arrival": "int64"} if late else {}))
    for name, dtype in names.items():
        if name in root:
            continue
        array = root.create_array(
            name,
            shape=(0,),
            chunks=(CHUNK_ROWS,),
            dtype=dtype,
            compressors=ZstdCodec(level=9),
            dimension_names=["volume"],
            fill_value=0,
        )
        if name in ("time", "last_modified", "arrival"):
            array.attrs["units"] = EPOCH
    if late:
        return
    days = root.require_group("days")
    for name, dtype in DAY_ARRAYS.items():
        if name in days:
            continue
        array = days.create_array(
            name,
            shape=(0,),
            chunks=(DAY_CHUNK,),
            dtype=dtype,
            compressors=ZstdCodec(level=9),
            dimension_names=["day"],
            fill_value=0,
        )
        if name == "day":
            array.attrs["units"] = "days since 1970-01-01"


def _codes(table: list[str], values: Sequence[str]) -> np.ndarray:
    index = {v: i for i, v in enumerate(table)}
    for value in values:
        if value not in index:
            index[value] = len(table)
            table.append(value)
    if len(table) > np.iinfo(np.int16).max:
        raise ValueError("more than 32767 distinct sites or suffixes")
    return np.array([index[v] for v in values], dtype="int16")


def _append(array, values: np.ndarray) -> None:
    if len(values):
        array.append(values.astype(array.dtype))


def last_day(repo) -> dt.date | None:
    """The last day the ledger lists, or None for an empty or missing store."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        days = zarr.open_group(repo.readonly_session("main").store, mode="r")["days"]
    except (GroupNotFoundError, KeyError):
        return None
    tail = days["day"][-1:]
    return dt.date(1970, 1, 1) + dt.timedelta(days=int(tail[0])) if len(tail) else None


def append_days(repo, listings: Sequence[DayListing], fetched: str | None = None) -> int:
    """Append consecutive day listings in one commit; returns rows appended.

    Raises:
        ValueError: The days are not consecutive, or do not follow the store's last day.
    """
    if not listings:
        return 0
    previous = last_day(repo)
    expected = previous + dt.timedelta(days=1) if previous else listings[0].day
    for listing in listings:
        if listing.day != expected:
            raise ValueError(f"day {listing.day} out of order; the ledger expects {expected}")
        expected += dt.timedelta(days=1)
    session = repo.writable_session("main")
    root = _open_root(session, create=previous is None)
    _create_arrays(root)
    attrs = dict(root.attrs)
    sites, suffixes = list(attrs.get("sites", [])), list(attrs.get("suffixes", []))
    start = int(root["time"].shape[0])
    rows = 0
    day_rows = {name: [] for name in DAY_ARRAYS}
    irregular = dict(attrs.get("irregular", {}))
    columns: dict[str, list] = {name: [] for name in VOLUME_ARRAYS}
    for listing in listings:
        count = len(listing.times)
        columns["time"] += listing.times
        columns["site"] += listing.sites
        columns["suffix"] += listing.suffixes
        columns["size"] += listing.sizes
        columns["last_modified"] += listing.modified
        day_rows["day"].append((listing.day - dt.date(1970, 1, 1)).days)
        day_rows["start"].append(start + rows)
        day_rows["count"].append(count)
        day_rows["listed"].append(listing.listed)
        day_rows["irregular"].append(len(listing.irregular))
        if listing.irregular:
            irregular[listing.day.isoformat()] = listing.irregular[:IRREGULAR_KEPT]
        rows += count
    # One write per array and commit: each append rewrites the partial last chunk.
    _append(root["site"], _codes(sites, columns.pop("site")))
    _append(root["suffix"], _codes(suffixes, columns.pop("suffix")))
    for name, values in columns.items():
        _append(root[name], np.array(values, dtype=VOLUME_ARRAYS[name]))
    days = root["days"]
    for name, dtype in DAY_ARRAYS.items():
        _append(days[name], np.array(day_rows[name], dtype=dtype))
    root.attrs.update(
        {
            **_static_attrs(),
            "sites": sites,
            "suffixes": suffixes,
            "irregular": irregular,
            "first_day": attrs.get("first_day", listings[0].day.isoformat()),
            "last_day": listings[-1].day.isoformat(),
            "rows": start + rows,
            **({"fetched": fetched} if fetched else {}),
        }
    )
    session.commit(f"nexrad level2 ledger {listings[0].day}..{listings[-1].day}: {rows} volumes")
    return rows


def _static_attrs() -> dict[str, Any]:
    return {
        "title": "NEXRAD Level II volume ledger (listing of s3://unidata-nexrad-level2)",
        "source": f"s3://{BUCKET}/ (anonymous, {REGION}), listed with ListObjectsV2",
        "key_pattern": "YYYY/MM/DD/SITE/SITEYYYYMMDD_HHMMSS<suffix>; see keys()",
        "license": LICENSE,
        "note": "An index only: no volume is copied. Rebuild an object key with "
        "planetary_datasets.providers.nexrad.ledger.keys; select rows with select().",
    }


def run(
    repo,
    start: dt.date,
    end: dt.date,
    batch_days: int = 31,
    workers: int = 8,
    store=None,
    lister=list_day,
) -> int:
    """List ``[start, end]`` (inclusive) and append it a batch of days per commit.

    Days already in the ledger are skipped; ``start`` must not leave a gap after them.

    Returns:
        Rows appended.
    """
    previous = last_day(repo)
    if previous is not None:
        if start > previous + dt.timedelta(days=1):
            raise ValueError(f"start {start} leaves a gap after the ledger's last day {previous}")
        start = max(start, previous + dt.timedelta(days=1))
    settled = dt.datetime.now(dt.timezone.utc).date() - SETTLE
    if end > settled:
        logger.info(f"end {end} is not settled; stopping at {settled}")
        end = settled
    days = _days(start, end) if start <= end else []
    store = store if store is not None else source_store()
    total = 0
    fetched = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for first in range(0, len(days), batch_days):
            batch = days[first : first + batch_days]
            listings = list(pool.map(lambda d: lister(d, store), batch))
            rows = append_days(repo, listings, fetched=fetched)
            total += rows
            logger.info(f"ledger {batch[0]}..{batch[-1]}: {rows} volumes ({total} so far)")
    return total


def _day_table(group) -> pd.DataFrame:
    days = group["days"]
    return pd.DataFrame({name: days[name][:] for name in DAY_ARRAYS})


def select(
    repo, start, end, sites: Sequence[str] | None = None, suffixes: Sequence[str] | None = None
) -> pd.DataFrame:
    """Rows listed under the days of ``[start, end)``, optionally for some sites and suffixes.

    Returns:
        A frame with ``key``, ``site``, ``time``, ``suffix``, ``size`` and ``last_modified``.
    """
    import zarr

    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    table = _day_table(group)
    first = (pd.Timestamp(start).date() - dt.date(1970, 1, 1)).days
    last = (pd.Timestamp(end).date() - dt.date(1970, 1, 1)).days
    chosen = table[(table["day"] >= first) & (table["day"] < last)]
    if chosen.empty:
        return pd.DataFrame(columns=["key", "site", "time", "suffix", "size", "last_modified"])
    lo = int(chosen["start"].iloc[0])
    hi = int(chosen["start"].iloc[-1] + chosen["count"].iloc[-1])
    frame = pd.DataFrame(
        {name: group[name][lo:hi] for name in VOLUME_ARRAYS}, index=np.arange(lo, hi)
    )
    site_table = list(group.attrs["sites"])
    suffix_table = list(group.attrs["suffixes"])
    frame["site"] = np.array(site_table, dtype=object)[frame["site"].to_numpy()]
    frame["suffix"] = np.array(suffix_table, dtype=object)[frame["suffix"].to_numpy()]
    if sites is not None:
        frame = frame[frame["site"].isin(list(sites))]
    if suffixes is not None:
        frame = frame[frame["suffix"].isin(list(suffixes))]
    frame["key"] = keys(frame.index.to_numpy(), table, frame)
    frame["time"] = pd.to_datetime(frame["time"], unit="s")
    frame["last_modified"] = pd.to_datetime(frame["last_modified"], unit="s")
    return frame.reset_index(drop=True)[["key", "site", "time", "suffix", "size", "last_modified"]]


def keys(rows: np.ndarray, table: pd.DataFrame, frame: pd.DataFrame) -> list[str]:
    """Object keys of ``rows`` (positions on ``volume``), given the day table and their rows."""
    starts = table["start"].to_numpy()
    counts = table["count"].to_numpy()
    nonempty = counts > 0
    starts, day_numbers = starts[nonempty], table["day"].to_numpy()[nonempty]
    which = np.searchsorted(starts, rows, side="right") - 1
    epoch = dt.date(1970, 1, 1)
    return [
        build_key(epoch + dt.timedelta(days=int(day_numbers[w])), site, int(seconds), suffix)
        for w, site, seconds, suffix in zip(
            which, frame["site"], frame["time"], frame["suffix"], strict=True
        )
    ]


def reconcile(repo, late_repo, day: dt.date, store=None, now=None) -> int:
    """Append to ``late_repo`` the objects listed now under ``day`` that the ledger lacks.

    The late rows carry their ``arrival`` (now); a ``revisions`` note (the last
    ``REVISIONS_KEPT``) and ``revisions_total`` go into this store's root attributes in a
    commit of their own.

    Returns:
        Late rows added.
    """
    import zarr

    now = now or dt.datetime.now(dt.timezone.utc)
    listing = list_day(day, store)
    stored = select(repo, day, day + dt.timedelta(days=1))
    have = set(stored["key"]) | set(_late_keys(late_repo, day))
    fresh = [
        i
        for i, (site, seconds, suffix) in enumerate(
            zip(listing.sites, listing.times, listing.suffixes, strict=True)
        )
        if build_key(day, site, seconds, suffix) not in have
    ]
    if not fresh:
        return 0
    session = late_repo.writable_session("main")
    root = _open_root(session, create=True)
    _create_arrays(root, late=True)
    attrs = dict(root.attrs)
    sites, suffixes = list(attrs.get("sites", [])), list(attrs.get("suffixes", []))
    pick = np.array(fresh)
    _append(root["time"], np.array(listing.times, dtype="int64")[pick])
    _append(root["site"], _codes(sites, [listing.sites[i] for i in fresh]))
    _append(root["suffix"], _codes(suffixes, [listing.suffixes[i] for i in fresh]))
    _append(root["size"], np.array(listing.sizes, dtype="int64")[pick])
    _append(root["last_modified"], np.array(listing.modified, dtype="int64")[pick])
    _append(root["arrival"], np.full(len(fresh), _seconds(now), dtype="int64"))
    days = dict(attrs.get("day_rows", {}))
    days.setdefault(day.isoformat(), []).append(
        [int(root["time"].shape[0]) - len(fresh), len(fresh)]
    )
    root.attrs.update({"sites": sites, "suffixes": suffixes, "day_rows": days, **_static_attrs()})
    session.commit(f"nexrad level2 ledger late rows {day}: {len(fresh)}")

    main = repo.writable_session("main")
    group = zarr.open_group(main.store, mode="r+")
    notes = list(group.attrs.get("revisions", []))
    notes.append(
        {"at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "day": day.isoformat(), "added": len(fresh)}
    )
    group.attrs["revisions"] = notes[-REVISIONS_KEPT:]
    group.attrs["revisions_total"] = int(group.attrs.get("revisions_total", 0)) + len(fresh)
    main.commit(f"nexrad level2 ledger revisions: {day} +{len(fresh)} late")
    return len(fresh)


def _late_keys(late_repo, day: dt.date) -> list[str]:
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(late_repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return []
    spans = root.attrs.get("day_rows", {}).get(day.isoformat(), [])
    sites, suffixes = list(root.attrs["sites"]), list(root.attrs["suffixes"])
    out = []
    for lo, count in spans:
        times = root["time"][lo : lo + count]
        codes = root["site"][lo : lo + count]
        tails = root["suffix"][lo : lo + count]
        out += [
            build_key(day, sites[s], int(t), suffixes[x])
            for t, s, x in zip(times, codes, tails, strict=True)
        ]
    return out


def verify(repo, days: Sequence[dt.date], store=None) -> dict[str, tuple[int, int]]:
    """Re-list ``days`` and compare their keys with the stored rows.

    Returns:
        ``{day: (stored, listed)}`` for the days that differ; empty when they all match.
    """
    out = {}
    for day in days:
        listing = list_day(day, store)
        stored = select(repo, day, day + dt.timedelta(days=1))
        listed = {
            build_key(day, s, t, x)
            for s, t, x in zip(listing.sites, listing.times, listing.suffixes, strict=True)
        }
        if set(stored["key"]) != listed:
            out[day.isoformat()] = (len(stored), len(listed))
    return out


def main(argv: Sequence[str] | None = None) -> None:
    """Command line: list a range of days, or catch up to the settled day."""
    from planetary_datasets.config import get_config

    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--start", type=dt.date.fromisoformat, default=FIRST_DAY)
    parser.add_argument("--end", type=dt.date.fromisoformat, default=None)
    parser.add_argument("--catch-up", action="store_true", help="from the last day to settled")
    parser.add_argument("--batch-days", type=int, default=31)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--verify", type=int, default=0, help="re-list N random stored days")
    args = parser.parse_args(argv)
    repo = get_config().icechunk_repo(PREFIX)
    end = args.end or dt.datetime.now(dt.timezone.utc).date()
    start = args.start
    if args.catch_up:
        previous = last_day(repo)
        start = previous + dt.timedelta(days=1) if previous else FIRST_DAY
    run(repo, start, end, batch_days=args.batch_days, workers=args.workers)
    if args.verify:
        import zarr

        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
        numbers = _day_table(group)["day"].to_numpy()
        rng = np.random.default_rng()
        chosen = rng.choice(numbers, size=min(args.verify, len(numbers)), replace=False)
        picked = [dt.date(1970, 1, 1) + dt.timedelta(days=int(n)) for n in sorted(chosen)]
        logger.info(f"verify {len(picked)} days: {verify(repo, picked) or 'all match'}")


if __name__ == "__main__":
    main()
