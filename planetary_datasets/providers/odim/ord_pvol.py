"""EUMETNET ORD per-site radar polar volumes (PVOL files) referenced in place.

Source: the OPERA Radar Data hub (ORD) archive, ``openradar-archive`` on CloudFerro
(``https://s3.waw3-1.cloudferro.com``, anonymous), CC BY 4.0. Keys are
``YYYY/MM/DD/<CC>/<site>/PVOL/<site>@<YYYYMMDDTHHMM>@<elevations>@<QUANTITIES>.h5`` with
``<elevations>`` the elevation angles joined by ``_`` and ``<QUANTITIES>`` the quantities
joined by ``_``. A volume is not always one file: BE ``behel`` sends two files every 5
minutes (``DBZH`` and ``TH``, the same 12 elevations and sweep times), NL ``nldhl`` one
(nine quantities, 16 sweeps). Files of the SCAN type (one per elevation, DE, FI and others)
are not read here.

One store per radar, ``bkr/precipradar/ord/pvol/<CC>/<site>.icechunk``, in the layout of
:mod:`planetary_datasets.providers.odim.pvol`. The files of one nominal time and elevation
set are merged into one volume (:func:`pvol.group_partial_rows`, :func:`pvol.merge_volumes`);
its sweeps go to groups that take only that exact quantity set and elevation set (recorded
in the group's ``layout`` and ``elevations``). A radar that sends two scans at one nominal
time (BE ``bejab``: a reflectivity and a Doppler scan) gets a group, with its own time
axis, per scan in the same store; nothing of it goes to ``/late``, which holds only files
that arrive after their volume was written.

Forward stores start at :data:`FORWARD_START`; the archive before it is not indexed here.
A range older than a scan's newest volume goes to ``/late`` (the time axis only grows), so a
backfill must run in time order and finish before forward writes the store; forward then
continues from the backfill's newest volume (the store's recorded start).
One writer per store: a forward run claims it as :data:`WRITER`.

Attribution: "Contains EUMETNET OPERA radar data (ORD), CC BY 4.0".
"""

from __future__ import annotations

import argparse
import datetime as dt
import re
from collections.abc import Callable

import pandas as pd
from loguru import logger

from planetary_datasets.providers.nexrad import ledger
from planetary_datasets.providers.odim import ord_comp, pvol

ENDPOINT, BUCKET, SOURCE = ord_comp.ENDPOINT, ord_comp.BUCKET, ord_comp.SOURCE
source_store, fetch = ord_comp.source_store, ord_comp.fetch
STORE = "bkr/precipradar/ord/pvol/{cc}/{site}.icechunk"
#: Manifest split along time: about one day of volumes per quantity array.
SPLIT = 288
LICENSE = "CC-BY-4.0"
ATTRIBUTION = ord_comp.ATTRIBUTION
READ_COST = (
    "one range GET per source chunk over HTTPS from CloudFerro: a quantity-sweep is one "
    "chunk for most radars (BE) and up to 32 for the dual-pol quantities of NL"
)
FORWARD_START = ord_comp.FORWARD_START
FORWARD_SETTLE = ord_comp.FORWARD_SETTLE
FORWARD_START_DAYS = 2
#: Settled days before the newest volume's day listed again, so late files reach /late.
FORWARD_RELIST_DAYS = 2
WRITER = "ord_pvol_forward"
BACKFILL_WRITER = "ord_pvol_backfill"
#: How far a measured elevation may be from a nominal one of its scan, in degrees. The DK
#: radars' elevations jitter by up to 0.31 around a scan's median (twice that, 0.62, is
#: past the 0.2 cap); NO's three real scans differ by more than 1 degree somewhere.
TOLERANCE = 0.2
#: Radars this module does not index, with why.
REFUSED = {
    ("HU", "hubud"): (
        "its files hold 1 to 3 elevations at 1.09-1.1 degrees at irregular times (00:00, "
        "00:03, 00:05, ...), so they neither form scans nor join into volumes"
    ),
}
KEY = re.compile(
    r"^(\d{4})/(\d{2})/(\d{2})/([A-Z]{2})/([a-z0-9]+)/PVOL/\5@(\d{8}T\d{4})"
    r"@(\d+(?:\.\d+)?(?:_\d+(?:\.\d+)?)*)@([A-Z0-9]+(?:_[A-Z0-9]+)*)\.h5$"
)
SITE = re.compile(r"^[a-z0-9]{3,10}$")
COUNTRY = re.compile(r"^[A-Z]{2}$")
COLUMNS = ["key", "time", "size", "last_modified"]


def store_prefix(country: str, site: str) -> str:
    """The store prefix of one radar (``BE``, ``behel``)."""
    if not COUNTRY.fullmatch(country) or not SITE.fullmatch(site):
        raise ValueError(f"not an ORD country and radar: {country!r} {site!r}")
    return STORE.format(cc=country, site=site)


def open_site_repo(country: str, site: str, config=None, create: bool = True):
    """Open (or create) the store of one radar with its anonymous HTTPS container."""
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    return open_virtual_repo(
        store_prefix(country, site),
        virtual_buckets=SOURCE,
        split_size=SPLIT,
        split_dim="time",
        config=config,
        create=create,
    )


def parse_key(key: str) -> tuple[pd.Timestamp, str, str] | None:
    """``(nominal time, elevations, quantities)`` of a PVOL key, or None if it is not one."""
    match = KEY.fullmatch(key)
    if not match or match[6][:8] != "".join(match.group(1, 2, 3)):
        return None
    return pd.Timestamp(dt.datetime.strptime(match[6], "%Y%m%dT%H%M")), match[7], match[8]


def key_elevations(key: str) -> str:
    """The canonical elevation text of a PVOL key: sorted, ``0.3_0.5_...``, ``:g`` formatted.

    ``0.50_0.3`` and ``0.3_0.5`` are the same list.
    """
    parsed = parse_key(key)
    if parsed is None:
        raise ValueError(f"not an ORD PVOL key: {key!r}")
    return "_".join(f"{e:g}" for e in sorted(float(e) for e in parsed[1].split("_")))


class UnsupportedSite(ValueError):
    """The radar is one this module refuses (:data:`REFUSED`)."""


def check_site(country: str, site: str) -> None:
    """Raise :class:`UnsupportedSite` for a radar in :data:`REFUSED`."""
    if (country, site) in REFUSED:
        raise UnsupportedSite(f"{country}/{site} is not indexed: {REFUSED[country, site]}")


class ScanBook:
    """The nominal scans (elevation sets) of one radar, sticky across runs.

    A file's measured elevations (from its key) belong to a nominal scan with the same
    number of elevations and every elevation within :data:`TOLERANCE` of the scan's, the
    nearest scan if several fit. A file that fits none starts a new scan, whose nominal
    elevations are its own rounded to 0.1 degree. Scans are never merged and never change;
    they are kept in the store's ``scan_sets`` attribute.

    A file already in the store keeps the scan its volume was written with (``assigned``,
    from ``/volumes``), whatever the scans are now.
    """

    def __init__(
        self,
        sets: list[list[float]] | None = None,
        tolerance: float = TOLERANCE,
        assigned: dict[str, str] | None = None,
    ):
        self.sets = [list(s) for s in sets or []]
        self.tolerance = tolerance
        self.assigned = dict(assigned or {})
        self.saved = len(self.sets)

    @classmethod
    def load(cls, repo) -> "ScanBook":
        """The scans and file assignments a store records (none for a new store).

        Raises:
            ValueError: The store has volumes but no ``scan_sets``.
        """
        import zarr
        from zarr.errors import GroupNotFoundError

        try:
            root = zarr.open_group(repo.readonly_session("main").store, mode="r")
        except GroupNotFoundError:
            return cls()
        assigned: dict[str, str] = {}
        if "volumes" in root and root["volumes"]["time"].shape[0]:
            if "scan_sets" not in root.attrs:
                raise ValueError("the store has volumes but records no scan_sets; it is refused")
            keys, series = root["volumes"]["key"][:], root["volumes"]["series"][:]
            for key, scan in zip(keys, series, strict=True):
                for part in str(key).split(pvol.KEY_SEP):
                    assigned[part] = str(scan)
        sets = [list(map(float, s)) for s in root.attrs.get("scan_sets", [])]
        return cls(sets, float(root.attrs.get("scan_tolerance", TOLERANCE)), assigned)

    def save(self, repo) -> bool:
        """Record new scans in the store, in one commit; whether anything was written.

        The store's scans are read again inside the write session and kept; ours that it
        lacks are added after them.
        """
        import zarr

        if len(self.sets) == self.saved:
            return False
        session = repo.writable_session("main")
        root = zarr.open_group(session.store, mode="a")
        stored = [list(map(float, x)) for x in root.attrs.get("scan_sets", [])]
        merged = stored + [x for x in self.sets if x not in stored]
        root.attrs.update({"scan_sets": merged, "scan_tolerance": self.tolerance})
        session.commit(f"{len(merged) - len(stored)} new nominal scans")
        self.sets = merged
        self.saved = len(merged)
        return True

    def match(self, key: str) -> str | None:
        """The nominal scan of a key (its volume's, or the nearest fitting one), or None.

        Never adds a scan.
        """
        if key in self.assigned:
            return self.assigned[key]
        measured = sorted(float(e) for e in key_elevations(key).split("_"))
        best, best_dev = None, None
        for i, nominal in enumerate(self.sets):
            if len(nominal) != len(measured):
                continue
            dev = max(abs(a - b) for a, b in zip(nominal, measured, strict=True))
            if dev <= self.tolerance and (best_dev is None or dev < best_dev):
                best, best_dev = i, dev
        return None if best is None else "_".join(f"{e:g}" for e in self.sets[best])

    def series(self, key: str) -> str:
        """The nominal scan of a key, adding one if none fits."""
        found = self.match(key)
        if found is not None:
            return found
        measured = sorted(float(e) for e in key_elevations(key).split("_"))
        self.sets.append([round(e, 1) for e in measured])
        logger.info(f"new nominal scan {len(self.sets) - 1}: {self.sets[-1]} from {key}")
        return "_".join(f"{e:g}" for e in self.sets[-1])

    def lookup(self, key: str) -> str:
        """The nominal scan of a key without adding one (the key's own elevations if none)."""
        found = self.match(key)
        if found is not None:
            return found
        measured = sorted(float(e) for e in key_elevations(key).split("_"))
        return "_".join(f"{round(e, 1):g}" for e in measured)


def group_rows(rows: pd.DataFrame, book: ScanBook | None = None) -> pd.DataFrame:
    """Group listed files into volumes (:func:`pvol.group_partial_rows`) by nominal scan.

    Without a ``book`` the scans are those of ``rows`` alone, found in time order.
    """
    if book is None:
        book = ScanBook()
        for key in rows.sort_values(["time", "key"])["key"]:
            book.series(key)
    return pvol.group_partial_rows(rows, book.lookup)


def list_site_days(country: str, site: str, days, store=None) -> pd.DataFrame:
    """The PVOL files of one radar under the given day prefixes, time ascending."""
    import obstore

    store = store if store is not None else source_store()
    rows = []
    for day in days:
        prefix = f"{day:%Y/%m/%d}/{country}/{site}/PVOL/"

        def once(prefix=prefix):
            return [o for batch in obstore.list(store, prefix=prefix) for o in batch]

        for obj in ledger.with_retries(once):
            parsed = parse_key(obj["path"])
            if parsed is None:
                continue
            modified = pd.Timestamp(obj["last_modified"]).tz_convert("UTC").tz_localize(None)
            rows.append(
                {
                    "key": obj["path"],
                    "time": parsed[0],
                    "size": int(obj["size"]),
                    "last_modified": modified.floor("s"),
                }
            )
    frame = pd.DataFrame(rows, columns=COLUMNS)
    return frame.sort_values(["time", "key"]).reset_index(drop=True)


def _prefixes(store, prefix: str) -> list[str]:
    import obstore

    found = ledger.with_retries(lambda: obstore.list_with_delimiter(store, prefix=prefix))
    return [p.rstrip("/").rsplit("/", 1)[-1] for p in found["common_prefixes"]]


def listed_sites(day: dt.date, store=None) -> list[tuple[str, str]]:
    """The ``(country, radar)`` pairs with PVOL files on ``day``, sorted."""
    store = store if store is not None else source_store()
    sites = []
    for country in _prefixes(store, f"{day:%Y/%m/%d}/"):
        if not COUNTRY.fullmatch(country):
            continue
        for site in _prefixes(store, f"{day:%Y/%m/%d}/{country}/"):
            if (country, site) not in REFUSED and SITE.fullmatch(site) and "PVOL" in _prefixes(
                store, f"{day:%Y/%m/%d}/{country}/{site}/"
            ):
                sites.append((country, site))
    return sorted(sites)


def _set_attribution(repo) -> None:
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    wanted = {
        "license": LICENSE,
        "attribution": ATTRIBUTION,
        "source": SOURCE,
        "read_cost": READ_COST,
        "ord_type": "PVOL",
    }
    if all(root.attrs.get(k) == v for k, v in wanted.items()):
        return
    root.attrs.update(wanted)
    session.commit("ORD attribution")


def ingest(rows, repo, store, fetcher: Callable = fetch, start=None, workers: int = 4, **kw):
    """Index and reference listed PVOL files as volumes (:func:`pvol.ingest_rows`).

    Files already in the store (``/volumes`` or ``/late``) are left out first. Of the rest,
    only those that can reach the time axis (at or after ``start``, not skipped as
    ``read_failed``, and newer than the newest volume of their scan) are classified, and
    any new scans are recorded in the store before a volume is written, so a rerun names
    the groups the same way and no scan is made for a file that is not indexed.
    """
    from functools import partial

    pvol.require_series(repo)
    book = ScanBook.load(repo)
    held = pvol._held_keys(repo)
    again = set()
    if kw.get("retry_problems"):
        again |= pvol._problem_keys(repo)
    if kw.get("retry_read_failed"):
        again |= pvol._open_read_failed_keys(repo)
    held -= {part for key in again for part in key.split(pvol.KEY_SEP)}
    rows = rows[~rows["key"].isin(held)]
    reach = rows
    if start is not None:
        reach = reach[reach["time"] >= pd.Timestamp(start)]
    failed = {part for key in pvol._read_failed_keys(repo) for part in key.split(pvol.KEY_SEP)}
    reach = reach[~reach["key"].isin(failed - {part for k in again for part in k.split(pvol.KEY_SEP)})]
    floors = pvol.series_newest(repo)
    for key, time in zip(reach["key"], reach["time"], strict=True):
        found = book.match(key)
        if found is None or pvol._seconds(time) > floors.get(found, -(2**62)):
            book.series(key)
    book.save(repo)
    out = pvol.ingest_rows(
        rows,
        repo,
        SOURCE,
        store,
        fetcher,
        start=start,
        batch_volumes=None,
        workers=workers,
        indexer=partial(pvol.index_partial, tolerance=book.tolerance),
        grouper=lambda r: group_rows(r, book),
        **kw,
    )
    _set_attribution(repo)
    return out


def store_start(repo):
    """The start a store records, or None for a new store or one without a start."""
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return None
    return root.attrs.get("start") or None


def forward(
    country: str,
    site: str,
    repo=None,
    now: dt.datetime | None = None,
    store=None,
    lister: Callable = list_site_days,
    fetcher: Callable = fetch,
    start=None,
    workers: int = 4,
    **kw,
) -> dict:
    """Reference the settled days of one radar after its store's newest volume.

    Lists from :data:`FORWARD_RELIST_DAYS` before the newest volume's day (or the last
    :data:`FORWARD_START_DAYS` days, never before ``start``, for a new store) to today and
    indexes the UTC days that ended at least :data:`FORWARD_SETTLE` ago, a commit a day.
    A run with nothing new returns before any commit; otherwise the store's writer is
    claimed as :data:`WRITER`.

    ``start`` defaults to the store's recorded start (a backfilled store starts earlier than
    :data:`FORWARD_START`), or :data:`FORWARD_START` for a new store, so forward continues
    from the newest volume of a backfill.

    Raises:
        UnsupportedSite: The radar is in :data:`REFUSED`.
        ValueError: The store records another start, or holds volumes and records none.
        pvol.WriterError: Another writer holds the store.
    """
    import zarr
    from zarr.errors import GroupNotFoundError

    check_site(country, site)
    now = now or dt.datetime.now(dt.timezone.utc)
    today = now.date()
    repo = repo or open_site_repo(country, site)
    if start is None:
        start = store_start(repo) or FORWARD_START
    start = pd.Timestamp(start)
    start = start.tz_convert(None) if start.tz is not None else start
    try:
        pvol.refuse_start(zarr.open_group(repo.readonly_session("main").store, mode="r"), start)
    except GroupNotFoundError:
        pass
    last = pvol.last_volume(repo)
    if last is None:
        first = max(today - dt.timedelta(days=FORWARD_START_DAYS), pd.Timestamp(start).date())
    else:
        newest = dt.datetime.fromtimestamp(last[0], dt.timezone.utc).date()
        first = max(newest - dt.timedelta(days=FORWARD_RELIST_DAYS), pd.Timestamp(start).date())
    empty = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "late": 0, "before_start": 0}
    if first > today:
        return empty
    store = store if store is not None else source_store()
    days = [first + dt.timedelta(days=i) for i in range((today - first).days + 1)]
    rows = lister(country, site, days, store)
    settled = pd.Timestamp(now - FORWARD_SETTLE).tz_convert("UTC").tz_localize(None)
    rows = rows[rows["time"] < settled.floor("D")]
    table = pvol.skipped(repo)
    done = pvol._held_keys(repo) | {
        part
        for key in table[table["kind"].isin(["read_failed", "before_start"])]["key"]
        for part in key.split(pvol.KEY_SEP)
    }
    if not (~rows["key"].isin(done)).any():
        return empty
    pvol.claim_writer(repo, WRITER)
    return ingest(rows, repo, store, fetcher, start=start, workers=workers, now=now, **kw)


def survey(day: dt.date, store=None, fetcher: Callable = fetch) -> pd.DataFrame:
    """Files, volumes and references per day of every radar with PVOL files on ``day``.

    Counts come from the listing; references per volume from indexing one volume (its
    files) of each radar, so a radar costs one volume's download.
    """
    store = store if store is not None else source_store()
    out = []
    for country, site in listed_sites(day, store):
        rows = list_site_days(country, site, [day], store)
        if rows.empty:
            continue
        volumes = group_rows(rows)
        sample = volumes.iloc[len(volumes) // 2]
        got = pvol.index_partial(sample, store, fetcher, TOLERANCE)
        refs = (
            sum(len(q.refs) for s in got.index.sweeps for q in s.quantities.values())
            if got.index
            else None
        )
        out.append(
            {
                "country": country,
                "site": site,
                "files": len(rows),
                "volumes": len(volumes),
                "scans": volumes["series"].nunique(),
                "gb": round(rows["size"].sum() / 1e9, 2),
                "sweeps": len(got.index.sweeps) if got.index else None,
                "refs_per_volume": refs,
                "refs_per_day": refs * len(volumes) if refs else None,
                "problem": got.problem or "",
            }
        )
    return pd.DataFrame(out)


def main(argv=None) -> None:
    """Index a time range of one radar, read some volumes back, or survey a day."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--site", help="CC/site, for example BE/behel")
    parser.add_argument("--start", help="first volume time, ISO (UTC)")
    parser.add_argument("--end", help="end (exclusive), ISO (UTC)")
    parser.add_argument(
        "--store-start",
        help="the start the store records (default FORWARD_START); a pilot before it must "
        "run on a local store (ICECHUNK_LOCAL_PATH)",
    )
    parser.add_argument("--survey", metavar="DAY", help="print refs per day of every radar")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--readback", type=int, default=0, help="volumes to compare")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--retry-problems", action="store_true")
    parser.add_argument("--retry-read-failed", action="store_true")
    args = parser.parse_args(argv)
    if args.survey:
        print(survey(pd.Timestamp(args.survey).date()).to_string(index=False))
        return
    if not (args.site and args.start and args.end):
        parser.error("--site, --start and --end are required without --survey")
    country, site = args.site.split("/")
    check_site(country, site)
    start, end = pd.Timestamp(args.start), pd.Timestamp(args.end)
    store, repo = source_store(), open_site_repo(country, site)
    days = pd.date_range(start.floor("D"), end - pd.Timedelta("1ns"), freq="D").date
    rows = list_site_days(country, site, days, store)
    rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
    store_at = pd.Timestamp(args.store_start) if args.store_start else None
    store_at = store_at or store_start(repo) or FORWARD_START
    with pvol.writer_claim(repo, BACKFILL_WRITER):
        out = ingest(
            rows,
            repo,
            store,
            workers=args.workers,
            start=pd.Timestamp(store_at),
            retry_problems=args.retry_problems,
            retry_read_failed=args.retry_read_failed,
        )
    logger.info(f"{args.site}: {out}")
    if args.readback:
        volumes = group_rows(rows, ScanBook.load(repo))
        sample = volumes.sample(min(args.readback, len(volumes)), random_state=args.seed)
        result = pvol.readback(repo, sample, store, fetch)
        logger.info(
            f"readback {result['volumes']} volumes, {result['quantities']} quantity sweeps, "
            f"{len(result['mismatches'])} mismatches: {result['mismatches'][:20]}"
        )


if __name__ == "__main__":
    main()
