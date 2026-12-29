"""ORD radar data from EUMETSAT's monthly archive buckets, into new stores.

The ORD archive left CloudFerro on 2026-11-11 (its last objects) and now lives on EUMETSAT
S3, anonymous, one bucket per month, ``openradar-archive-YYYYMM`` at
``https://s3.r1.cloud.eumetsat.int``, with the keys of :mod:`ord_pvol` and :mod:`ord_comp`.
Some files there are revisions of the CloudFerro ones (BE behel, 2026-11-07, 286 of 576 files
differ in size), so these are NEW stores with their own time axes under ``bkr/precipradar/ord/``;
the CloudFerro stores are left as they are and nothing is ever appended across the two:

- ``pvol_eumetsat/<CC>/<site>.icechunk``: a radar's volumes (:mod:`ord_pvol`);
- ``pvol_eumetsat/<CC>/<site>_files.icechunk``: a radar stored per file (:mod:`ord_pvol_files`);
- ``opera_comp_eumetsat.icechunk``: the OPERA composites (:mod:`ord_comp`).

Only ``.h5`` objects are referenced; the ``.tiff`` COGs are another product. The references
point into the month's bucket (a virtual chunk container per month), never the 24-hour cache
(``openradar-24h``, objects expire) nor the ECMWF backup, whose copies are not the archive's.

The single-site archive is still being restored. A month of a radar is backfilled only when
it is complete (:func:`month_complete`): every day of the month must hold at least 95% of
the radar's median day of that month. Incomplete radar-months are recorded in a manifest (:class:`Manifest`) and
checked again by :func:`recheck`; once restored, their files reach a store that has moved on
only as late data (the time axis only grows). One writer per store, under a name no other
process shares (:func:`pvol.unique_writer`).

Attribution: "Contains EUMETNET OPERA radar data (ORD), CC BY 4.0".
"""

from __future__ import annotations

import calendar
import datetime as dt
import json
import pathlib
from collections.abc import Callable
from dataclasses import dataclass

import pandas as pd
from loguru import logger

from planetary_datasets.providers.nexrad import ledger
from planetary_datasets.providers.odim import ord_comp, ord_pvol, ord_pvol_files, pvol

ENDPOINT = "https://s3.r1.cloud.eumetsat.int"
ARCHIVE = "openradar-archive-{month}"
#: Months with a virtual chunk container in every store; a month's bucket need not exist yet.
FIRST_MONTH, LAST_MONTH = "201209", "203012"
PVOL_STORE = "bkr/precipradar/ord/pvol_eumetsat/{cc}/{site}.icechunk"
FILES_STORE = "bkr/precipradar/ord/pvol_eumetsat/{cc}/{site}_files.icechunk"
COMP_STORE = "bkr/precipradar/ord/opera_comp_eumetsat.icechunk"
#: Where the single-site stores start: after the CloudFerro stores' first ingest window.
PVOL_START = pd.Timestamp("2026-10-01")
COMP_START = ord_comp.BACKFILL_START
READ_COST = (
    "one range GET per source chunk over HTTPS from EUMETSAT's openradar-archive-YYYYMM "
    "buckets (a quantity-sweep is one chunk for most radars)"
)
#: A day is complete at this share of the radar's median day in the month.
COMPLETE_SHARE = 0.95
FORWARD_RELIST_DAYS = 2
SETTLE = ord_pvol.FORWARD_SETTLE
SAMPLE = 12
#: Files per day whose first bytes are read before a month is written.
READ_SAMPLE = 3
KINDS = ("pvol", "files", "comp")


@dataclass(frozen=True)
class Target:
    """One store: a radar's volumes, a radar's files, or the composites."""

    kind: str
    country: str = ""
    site: str = ""

    def __post_init__(self):
        if self.kind not in KINDS:
            raise ValueError(f"kind {self.kind!r} is not one of {KINDS}")
        if self.kind == "files":
            ord_pvol_files.check_site(self.country, self.site)
        elif self.kind == "pvol":
            ord_pvol.check_site(self.country, self.site)
            ord_pvol.store_prefix(self.country, self.site)

    @property
    def label(self) -> str:
        return "comp" if self.kind == "comp" else f"{self.country}/{self.site}:{self.kind}"

    @property
    def prefix(self) -> str:
        if self.kind == "comp":
            return COMP_STORE
        template = FILES_STORE if self.kind == "files" else PVOL_STORE
        return template.format(cc=self.country, site=self.site)

    @property
    def first(self) -> pd.Timestamp:
        return COMP_START if self.kind == "comp" else PVOL_START


def month_of(day) -> str:
    """``YYYYMM`` of a date."""
    return f"{pd.Timestamp(day):%Y%m}"


def source_url(month: str) -> str:
    """The URL prefix the references of ``month`` point into."""
    return f"{ENDPOINT}/{ARCHIVE.format(month=month)}/"


def months_between(first, last) -> list[str]:
    """Every ``YYYYMM`` from the month of ``first`` to the month of ``last``."""
    return [p.strftime("%Y%m") for p in pd.period_range(first, last, freq="M")]


def container_urls() -> list[str]:
    """The virtual chunk containers of a store: every month's bucket."""
    return [source_url(m) for m in months_between(f"{FIRST_MONTH}01", f"{LAST_MONTH}01")]


def month_store(month: str):
    """The anonymous obstore client of one month's bucket, with a generic User-Agent."""
    from obstore.store import S3Store

    return S3Store(
        ARCHIVE.format(month=month),
        endpoint=ENDPOINT,
        region="us-east-1",
        skip_signature=True,
        virtual_hosted_style_request=False,
        client_options={"user_agent": ledger.USER_AGENT, "timeout": dt.timedelta(seconds=120)},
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


def open_repo(target: Target, config=None, create: bool = True):
    """Open (or create) the store of ``target`` with a container per month's bucket."""
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    return open_virtual_repo(
        target.prefix,
        virtual_buckets=container_urls(),
        split_size=ord_pvol.SPLIT,
        split_dim="time",
        config=config,
        create=create,
    )


def month_days(month: str) -> list[dt.date]:
    """Every date of a ``YYYYMM``."""
    year, number = int(month[:4]), int(month[4:])
    return [dt.date(year, number, d) for d in range(1, calendar.monthrange(year, number)[1] + 1)]


def list_rows(target: Target, days, store) -> pd.DataFrame:
    """The listed ``.h5`` files of ``target`` on ``days`` in one month's ``store``."""
    if target.kind == "comp":
        return ord_comp.list_days(days, store)
    return ord_pvol.list_site_days(target.country, target.site, days, store)


def radars_in(month: str, store, lister: Callable = ord_pvol.listed_sites) -> list[tuple]:
    """The ``(country, radar)`` pairs with PVOL files on any day of ``month``."""
    found: set[tuple[str, str]] = set()
    for day in month_days(month):
        found |= set(lister(day, store))
    return sorted(found)


def month_complete(rows: pd.DataFrame, month: str, group: pd.Series | None = None) -> dict:
    """Whether ``rows`` (a radar's files of a month) hold its usual number of files each day.

    The radar's own usual day is the median over the month of the distinct file times per
    day; a day below :data:`COMPLETE_SHARE` of it, or with no file, is short, and a month
    with a short day is incomplete. This sees outages and part-restored days, not a month
    thinned evenly. ``group`` splits rows with their own cadence (the composite's
    products). Returns ``{"complete", "files", "usual_day", "short_days": {day: files}}``.
    """
    if not len(rows):
        return {"complete": False, "files": 0, "usual_day": 0, "short_days": {}}
    groups = [("", rows)] if group is None else list(rows.groupby(group, sort=True))
    short: dict[str, int] = {}
    usual: dict[str, int] = {}
    for name, part in groups:
        per_day = part.assign(day=part["time"].dt.date).groupby("day")["time"].nunique()
        usual[str(name)] = int(per_day.median())
        need = COMPLETE_SHARE * per_day.median()
        for day in month_days(month):
            if per_day.get(day, 0) < need:
                short[f"{name}:{day}" if name else str(day)] = int(per_day.get(day, 0))
    return {
        "complete": not short,
        "files": len(rows),
        "usual_day": usual if group is not None else next(iter(usual.values())),
        "short_days": dict(sorted(short.items())[:40]),
    }


def unreadable(rows: pd.DataFrame, store, per_day: int = READ_SAMPLE, probe=None) -> list[str]:
    """The keys of a sample of ``per_day`` files a day that cannot be read (first bytes).

    The restored archive lists files whose GET is still denied (anonymous access is set per
    object while the restore runs), so a month is written only once its sample reads.
    """
    import obstore

    probe = probe or (lambda key: obstore.get_range(store, key, start=0, length=8))
    day = rows["time"].dt.date
    parts = [part.iloc[:: max(1, len(part) // per_day)][:per_day] for _, part in rows.groupby(day)]
    sample = pd.concat(parts)
    denied = []
    for key in sample["key"]:
        try:
            probe(key)
        except Exception as exc:  # noqa: BLE001 - recorded as the reason
            denied.append(f"{key}: {type(exc).__name__}")
    return denied


class Manifest:
    """The radar-months not yet written, in a JSON file, with when each was last checked.

    Updates take an exclusive lock on ``<path>.lock``, so a backfill, a recheck and
    ``--accept`` on one file never overwrite each other. An accepted entry stays until its
    month is written.
    """

    def __init__(self, path):
        self.path = pathlib.Path(path)

    def load(self) -> dict:
        return json.loads(self.path.read_text()) if self.path.exists() else {}

    def _update(self, change: Callable[[dict], None]) -> None:
        import fcntl
        import os

        self.path.parent.mkdir(parents=True, exist_ok=True)
        with open(self.path.with_suffix(".lock"), "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            data = self.load()
            change(data)
            temp = self.path.with_suffix(f".{os.getpid()}.tmp")
            temp.write_text(json.dumps(data, indent=1, sort_keys=True))
            temp.replace(self.path)

    @staticmethod
    def key(target: Target, month: str) -> str:
        return f"{target.label}|{month}"

    def record(self, target: Target, month: str, check: dict, now=None) -> None:
        now = now or dt.datetime.now(dt.timezone.utc)
        key = self.key(target, month)

        def change(data):
            kept = {"accepted": True} if data.get(key, {}).get("accepted") else {}
            data[key] = {**check, **kept, "checked": now.isoformat(timespec="seconds")}

        self._update(change)

    def resolve(self, target: Target, month: str) -> None:
        self._update(lambda data: data.pop(self.key(target, month), None))

    def accept(self, target: Target, month: str) -> None:
        """Mark a month final (a real outage): the next run or recheck writes it as it is."""
        key = self.key(target, month)
        self._update(lambda data: data.__setitem__(key, {**data.get(key, {}), "accepted": True}))

    def accepted(self, target: Target, month: str) -> bool:
        return bool(self.load().get(self.key(target, month), {}).get("accepted"))

    def pending(self) -> list[tuple[str, str]]:
        """``(target label, month)`` of every entry to check again, in order."""
        return [tuple(k.split("|")) for k in sorted(self.load())]


def _ingest_month(target, rows, repo, store, month, start, workers, fetcher, now):
    source = source_url(month)
    kwargs = {"start": start, "workers": workers, "source": source, "now": now}
    if fetcher is not None:
        kwargs["fetcher"] = fetcher
    if target.kind == "comp":
        return ord_comp.ingest(rows, repo, store, **kwargs)
    if target.kind == "files":
        return ord_pvol_files.ingest(rows, repo, store, **kwargs)
    return ord_pvol.ingest(rows, repo, store, **kwargs)


def set_through(repo, month: str) -> None:
    """Record that the backfill has dealt with every month up to ``month`` (never backwards)."""
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    held = root.attrs.get("backfilled_through", "")
    if held and held >= month:
        return
    root.attrs["backfilled_through"] = month
    session.commit(f"backfill through {month}")


def store_start(repo):
    """The start a store records (naive UTC), or None."""
    start = ord_pvol.store_start(repo)
    return pd.Timestamp(start).tz_localize(None) if start else None


def sample_readback(target: Target, repo, rows, store, fetcher=None, seed: int = 0) -> dict:
    """Read a sample of the stored files of ``rows`` back against the source files.

    ``vacuous`` is true when nothing stored was compared.
    """
    import zarr

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    held = {part for k in root["volumes"]["key"][:] for part in str(k).split(pvol.KEY_SEP)}
    rows = rows[rows["key"].isin(held)]
    if rows.empty:
        return {"volumes": 0, "quantities": 0, "mismatches": [], "vacuous": True}
    take = rows.sample(min(SAMPLE, len(rows)), random_state=seed)
    if target.kind == "comp":
        got = ord_comp.readback(repo, take, store, fetcher or ord_comp.fetch)
        out = {"volumes": got["files"], "quantities": got["layers"]}
    elif target.kind == "files":
        got = pvol.readback(repo, take, store, fetcher or ord_pvol.fetch, by_shape=True)
        out = {"volumes": got["volumes"], "quantities": got["quantities"]}
    else:
        volumes = ord_pvol.group_rows(take, ord_pvol.ScanBook.load(repo))
        volumes = volumes[volumes["key"].isin({str(k) for k in root["volumes"]["key"][:]})]
        got = pvol.readback(repo, volumes, store, fetcher or ord_pvol.fetch)
        out = {"volumes": got["volumes"], "quantities": got["quantities"]}
    return {**out, "mismatches": got["mismatches"][:20], "vacuous": not out["quantities"]}


def backfill_month(
    target: Target,
    month: str,
    repo,
    manifest: Manifest,
    store=None,
    workers: int = 4,
    lister: Callable = list_rows,
    fetcher=None,
    now=None,
    readback: bool = True,
    probe=None,
) -> dict:
    """Backfill one complete month of ``target`` (the caller holds the writer claim).

    An incomplete month, unless accepted, and a month whose sampled files cannot be read
    (:func:`unreadable`) are recorded in the manifest and left unwritten. Returns the
    ingest totals plus ``state``: ``written``, ``incomplete``, ``unreadable`` or ``empty``,
    and ``readback`` for a written month.
    """
    store = store if store is not None else month_store(month)
    rows = lister(target, month_days(month), store)
    if rows.empty:
        if manifest.accepted(target, month):
            manifest.resolve(target, month)
        return {"state": "empty", "month": month, "files": 0}
    group = rows["key"].str.rsplit("@", n=1).str[-1] if target.kind == "comp" else None
    check = month_complete(rows, month, group)
    if not check["complete"] and not manifest.accepted(target, month):
        manifest.record(target, month, check, now=now)
        logger.warning(f"{target.label} {month}: incomplete, {check}")
        set_through(repo, month)
        return {"state": "incomplete", "month": month, **check}
    denied = unreadable(rows, store, probe=probe)
    if denied:
        check = {**check, "complete": False, "unreadable": denied[:10], "unreadable_count": len(denied)}
        manifest.record(target, month, check, now=now)
        logger.warning(f"{target.label} {month}: {len(denied)} sampled files unreadable")
        set_through(repo, month)
        return {"state": "unreadable", "month": month, **check}
    start = store_start(repo) or target.first
    out = _ingest_month(target, rows, repo, store, month, start, workers, fetcher, now)
    manifest.resolve(target, month)
    set_through(repo, month)
    result = {"state": "written", "month": month, "files": len(rows), **out}
    if readback and out.get("referenced"):
        result["readback"] = sample_readback(target, repo, rows, store, fetcher)
    return result


def writer_label(kind: str) -> str:
    """The writer name base of a backfill or forward run."""
    return f"ord_eumetsat_{kind}"


def backfill(
    target: Target,
    first,
    last,
    manifest: Manifest,
    workers: int = 4,
    repo=None,
    **kwargs,
) -> list[dict]:
    """Backfill ``target`` over the months of ``first`` to ``last``, oldest to newest.

    A month whose first-day readback has mismatches or nothing compared stops the run:
    the result list ends with it and its ``readback`` says why.
    """
    repo = repo or open_repo(target)
    results = []
    with pvol.writer_claim(repo, pvol.unique_writer(writer_label("backfill"))):
        for month in months_between(first, last):
            result = backfill_month(target, month, repo, manifest, workers=workers, **kwargs)
            results.append(result)
            check = result.get("readback")
            if check and (check["mismatches"] or check["vacuous"]):
                logger.error(f"{target.label} {month}: readback failed, stopping: {check}")
                break
    return results


def recheck(manifest: Manifest, targets: dict[str, Target], workers: int = 4, **kwargs) -> list:
    """Check the manifest's incomplete months again and write the ones now complete.

    Their files arrive after the store moved past them, so the store sends them to
    ``/late`` (pvol) or its late groups; nothing is appended out of time order.
    """
    out = []
    for label, month in manifest.pending():
        target = targets.get(label)
        if target is None:
            continue
        repo = open_repo(target, create=False)
        with pvol.writer_claim(repo, pvol.unique_writer(writer_label("recheck"))):
            out.append(backfill_month(target, month, repo, manifest, workers=workers, **kwargs))
    return out


def forward(
    target: Target,
    now: dt.datetime | None = None,
    repo=None,
    workers: int = 4,
    lister: Callable = list_rows,
    fetcher=None,
    store_for: Callable = month_store,
) -> dict:
    """Reference the settled days after the store's newest file, a commit a day.

    Lists from :data:`FORWARD_RELIST_DAYS` before the newest volume's day, month by month,
    and indexes the UTC days that ended at least :data:`SETTLE` ago, never before the month
    after the store's ``backfilled_through`` (the backfill's gates cover the months up to
    it; forward does not write a month it held back). A store that does not exist, or has
    no ``backfilled_through``, is left alone: ``{"state": "no store"}`` or
    ``{"state": "not backfilled"}``.

    Raises:
        pvol.WriterError: Another writer holds the store; the next pass catches up.
    """
    import zarr
    from zarr.errors import GroupNotFoundError

    now = now or dt.datetime.now(dt.timezone.utc)
    if repo is None:
        try:
            repo = open_repo(target, create=False)
        except Exception as exc:  # noqa: BLE001 - a store not made yet
            logger.info(f"{target.label}: no store yet ({type(exc).__name__})")
            return {"state": "no store"}
    try:
        held = zarr.open_group(repo.readonly_session("main").store, mode="r").attrs.get("writer")
    except GroupNotFoundError:
        return {"state": "no store"}
    if held:
        logger.info(f"{target.label}: waiting for writer claim: the store's writer is {held!r}")
        raise pvol.WriterError(f"the store's writer is {held!r}")
    start = store_start(repo) or target.first
    through = zarr.open_group(repo.readonly_session("main").store, mode="r").attrs.get(
        "backfilled_through"
    )
    if not through:
        logger.info(f"{target.label}: not backfilled yet, forward leaves it")
        return {"state": "not backfilled"}
    last = pvol.last_volume(repo)
    first = max(start.date(), (pd.Period(through, freq="M") + 1).start_time.date())
    if last is not None:
        newest = dt.datetime.fromtimestamp(last[0], dt.timezone.utc).date()
        first = max(first, newest - dt.timedelta(days=FORWARD_RELIST_DAYS))
    today = now.date()
    empty = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "late": 0, "before_start": 0}
    if first > today:
        return empty
    days = [first + dt.timedelta(days=i) for i in range((today - first).days + 1)]
    settled = pd.Timestamp(now - SETTLE).tz_convert("UTC").tz_localize(None).floor("D")
    done = pvol._held_keys(repo) | pvol._late_keys(repo)
    totals = dict(empty)
    batches = []
    for month in sorted({month_of(d) for d in days}):
        store = store_for(month)
        try:
            rows = lister(target, [d for d in days if month_of(d) == month], store)
        except Exception as exc:  # noqa: BLE001 - a month bucket not there yet; the next pass lists it
            logger.warning(f"{target.label} {month}: listing failed ({type(exc).__name__}), stopping")
            break
        rows = rows[rows["time"] < settled]
        if (~rows["key"].isin(done)).any():
            batches.append((month, store, rows))
    if not batches:
        return empty
    with pvol.writer_claim(repo, pvol.unique_writer(writer_label("forward"))):
        for month, store, rows in batches:
            out = _ingest_month(target, rows, repo, store, month, start, workers, fetcher, now)
            for key in totals:
                totals[key] += out.get(key, 0)
    return totals


def release(target: Target, name: str, repo=None) -> None:
    """Clear the claim ``name`` of a holder the caller has checked is dead (exact match).

    A killed run keeps its unique claim; nothing here detects that, so this is the one
    manual way to free the store. A different name is refused.
    """
    pvol.release_writer(repo or open_repo(target, create=False), name)
