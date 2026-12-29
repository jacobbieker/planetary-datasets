"""ORD PVOL radars stored one file at a time, for radars :mod:`ord_pvol` refuses to group.

HU ``hubud`` sends files of 1 to 10 elevations whose values and times change from file to
file (``1.09``, ``1.1``, ``1.12``; files at 00:00, 00:03, 00:05, ...), so they form neither
scans nor volumes. Their bytes are not lost: this store references every file as it is.

One store per radar, ``bkr/precipradar/ord/pvol/<CC>/<site>_files.icechunk``, in the layout of
:mod:`planetary_datasets.providers.odim.pvol` with these differences. ``/volumes`` has one
row per file (the time of its key, the key, its size), so the time axis is the files'.
A sweep goes to the group ``sweep_shape_<nrays>x<nbins>_<rscale>m``
(:func:`pvol.name_by_shape`): its measured elevation, start time and ray count stay exactly
as in the file, in the group's ``elangle`` and ``time`` arrays, one entry per sweep. Nothing
is resampled, masked or merged. A file that shares its time with an earlier one goes to
``/late`` with that reason (the time axis only grows).

Forward continues from the store's newest file; the store starts at :data:`FILES_START`.
One writer per store.

Attribution: "Contains EUMETNET OPERA radar data (ORD), CC BY 4.0".
"""

from __future__ import annotations

import argparse
import datetime as dt
from collections.abc import Callable
from functools import partial

import pandas as pd
from loguru import logger

from planetary_datasets.providers.odim import ord_pvol, pvol

STORE = "bkr/precipradar/ord/pvol/{cc}/{site}_files.icechunk"
#: Radars stored per file, which :mod:`ord_pvol` refuses.
FILE_SITES = {("HU", "hubud")}
#: The first day the radar's files are looked for; the first hubud files date from Oct 2026.
FILES_START = pd.Timestamp("2026-10-01")
WRITER = "ord_pvol_files_forward"
BACKFILL_WRITER = "ord_pvol_files_backfill"
SAME_TIME = "same time as an earlier file of the radar"
fetch, source_store = ord_pvol.fetch, ord_pvol.source_store


def check_site(country: str, site: str) -> None:
    """Raise ValueError unless the radar is one stored per file."""
    if (country, site) not in FILE_SITES:
        raise ValueError(f"{country}/{site} is not stored per file")


def open_site_repo(country: str, site: str, config=None, create: bool = True):
    """Open (or create) the per-file store of one radar with its anonymous HTTPS container."""
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    check_site(country, site)
    return open_virtual_repo(
        STORE.format(cc=country, site=site),
        virtual_buckets=ord_pvol.SOURCE,
        split_size=ord_pvol.SPLIT,
        split_dim="time",
        config=config,
        create=create,
    )


def _set_attribution(repo, source: str | None = None) -> None:
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    wanted = {
        "license": ord_pvol.LICENSE,
        "attribution": ord_pvol.ATTRIBUTION,
        "source": source or ord_pvol.SOURCE,
        "read_cost": ord_pvol.READ_COST,
        "ord_type": "PVOL",
        "layout": "one entry per file; groups by sweep shape",
    }
    if all(root.attrs.get(k) == v for k, v in wanted.items()):
        return
    root.attrs.update(wanted)
    session.commit("ORD attribution")


OVERLAP = "a sweep starts at or before the newest sweep of its shape group"


def split_overlapping(repo, batch):
    """``(kept, late)`` of a batch: late files have a sweep not after its group's newest.

    The time of a group only grows, so such a file cannot join it; it is recorded in
    ``/late`` (:data:`OVERLAP`) instead of as a problem. Kept files advance the newest
    start of their groups for the files after them in the batch.
    """
    import zarr
    from zarr.errors import GroupNotFoundError

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        root = None
    newest: dict[str, int] = {}

    def last(name):
        if name not in newest:
            newest[name] = pvol._newest(root, name) if root is not None else -(2**62)
        return newest[name]

    def target(sweep):
        """The group :func:`pvol._place` would take the sweep to: the first compatible one."""
        for n in range(1, pvol.MAX_VARIANTS + 1):
            name = sweep.base if n == 1 else f"{sweep.base}_v{n}"
            if root is None or name not in root:
                return name
            if pvol._compatible(dict(root[name].attrs["layout"]), sweep.layout):
                return name
        return name

    kept, late = [], []
    for item in batch:
        sweeps = item.index.sweeps if item.index is not None else []
        names = [target(sweep) for sweep in sweeps]
        if any(sweep.start <= last(name) for sweep, name in zip(sweeps, names, strict=True)):
            late.append(item)
            continue
        for sweep, name in zip(sweeps, names, strict=True):
            newest[name] = max(last(name), sweep.start)
        kept.append(item)
    return kept, late


def write_batch(repo, batch, source, message, start=None):
    """:func:`pvol.write_batch` after sending files that overlap their group to ``/late``."""
    kept, late = split_overlapping(repo, batch)
    out = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "groups": 0}
    if kept:
        out = pvol.write_batch(repo, kept, source, message, start=start)
    if late:
        frame = pd.DataFrame([i.row._asdict() for i in late])
        pvol.record_late(repo, frame, reason=OVERLAP)
    return {**out, "late": len(late)}


def ingest(
    rows,
    repo,
    store,
    fetcher: Callable = fetch,
    start=None,
    workers: int = 4,
    source: str | None = None,
    **kw,
):
    """Index and reference listed files, one commit per UTC day (:func:`pvol.ingest_rows`).

    Files already in the store are left out; of those sharing a time, the first by key is
    kept and the rest are recorded in ``/late`` (:data:`SAME_TIME`).
    """
    source = source or ord_pvol.SOURCE
    held = pvol._held_keys(repo) | pvol._late_keys(repo)
    rows = rows[~rows["key"].isin(held)].sort_values(["time", "key"])
    last = pvol.last_volume(repo)
    last_time = pd.Timestamp(last[0], unit="s") if last is not None else None
    same = rows["time"].duplicated()
    if last_time is not None:
        same |= rows["time"] == last_time
    same_time = pvol.record_late(repo, rows[same], reason=SAME_TIME)
    rows = rows[~same]
    out = pvol.ingest_rows(
        rows,
        repo,
        source,
        store,
        fetcher,
        start=start,
        batch_volumes=None,
        workers=workers,
        indexer=partial(pvol.index_row, index=pvol.index_per_file),
        writer=write_batch,
        **kw,
    )
    _set_attribution(repo, source)
    out["late"] += same_time
    out["problems"] = out["volumes"] - out["referenced"]
    if out["problems"]:
        logger.warning(f"{out['problems']} files recorded with a problem (see /skipped)")
    return out


def forward(
    country: str,
    site: str,
    repo=None,
    now: dt.datetime | None = None,
    store=None,
    lister: Callable = ord_pvol.list_site_days,
    fetcher: Callable = fetch,
    start=None,
    workers: int = 4,
    **kw,
) -> dict:
    """Reference the settled days of one radar after its store's newest file.

    Like :func:`ord_pvol.forward`: lists from the newest file's day (or ``start``), indexes
    the UTC days that ended at least :data:`ord_pvol.FORWARD_SETTLE` ago, a commit a day,
    and claims the store as :data:`WRITER` only when a file is new.

    Raises:
        pvol.WriterError: Another writer holds the store.
        ValueError: The store records another start, or the radar is not stored per file.
    """
    check_site(country, site)
    now = now or dt.datetime.now(dt.timezone.utc)
    repo = repo or open_site_repo(country, site)
    start = pd.Timestamp(start or ord_pvol.store_start(repo) or FILES_START)
    last = pvol.last_volume(repo)
    first = start.date()
    if last is not None:
        newest = dt.datetime.fromtimestamp(last[0], dt.timezone.utc).date()
        first = max(newest - dt.timedelta(days=ord_pvol.FORWARD_RELIST_DAYS), first)
    empty = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "late": 0, "before_start": 0}
    today = now.date()
    if first > today:
        return empty
    store = store if store is not None else source_store()
    days = [first + dt.timedelta(days=i) for i in range((today - first).days + 1)]
    rows = lister(country, site, days, store)
    settled = pd.Timestamp(now - ord_pvol.FORWARD_SETTLE).tz_convert("UTC").tz_localize(None)
    rows = rows[rows["time"] < settled.floor("D")]
    done = pvol._held_keys(repo) | pvol._late_keys(repo)
    if not (~rows["key"].isin(done)).any():
        return empty
    with pvol.writer_claim(repo, WRITER):
        return ingest(rows, repo, store, fetcher, start=start, workers=workers, now=now, **kw)


def main(argv=None) -> None:
    """Index a time range of one per-file radar and read a sample back."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--site", required=True, help="CC/site, for example HU/hubud")
    parser.add_argument("--start", required=True, help="first file time, ISO (UTC)")
    parser.add_argument("--end", required=True, help="end (exclusive), ISO (UTC)")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--readback", type=int, default=0, help="files to compare")
    parser.add_argument("--seed", type=int, default=0)
    args = parser.parse_args(argv)
    country, site = args.site.split("/")
    check_site(country, site)
    start, end = pd.Timestamp(args.start), pd.Timestamp(args.end)
    store, repo = source_store(), open_site_repo(country, site)
    days = pd.date_range(start.floor("D"), end - pd.Timedelta("1ns"), freq="D").date
    rows = ord_pvol.list_site_days(country, site, days, store)
    rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
    store_at = pd.Timestamp(ord_pvol.store_start(repo) or FILES_START)
    with pvol.writer_claim(repo, BACKFILL_WRITER):
        out = ingest(rows, repo, store, workers=args.workers, start=store_at)
    logger.info(f"{args.site}: {out}")
    if args.readback:
        sample = rows.sample(min(args.readback, len(rows)), random_state=args.seed)
        result = pvol.readback(repo, sample, store, fetch, by_shape=True)
        logger.info(
            f"readback {result['volumes']} files, {result['quantities']} quantity sweeps, "
            f"{len(result['mismatches'])} mismatches: {result['mismatches'][:20]}"
        )


if __name__ == "__main__":
    main()
