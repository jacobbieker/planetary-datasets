"""FMI radar polar volumes (ODIM_H5 PVOL) referenced in place, one store per radar.

Source: ``s3://fmi-opendata-radar-volume-hdf5`` (eu-west-1, anonymous), the Finnish
Meteorological Institute's open data, CC BY 4.0. Keys are
``YYYY/MM/DD/<site>/YYYYMMDDHHMM_<site>_PVOL.h5``, one volume every 5 minutes per radar
(12 radars in 2025, 6 in 2007), each about 20-35 MB.

Stores: ``bkr/precipradar/fmi_pvol/<site>.icechunk`` with the layout of
:mod:`planetary_datasets.providers.odim.pvol`. The forward stores start at
:data:`FORWARD_START`; the archive before it (2007 on) is not indexed here.

Reading a quantity-sweep costs about 450 range GETs (the source's 20x20 HDF5 chunks are
kept as they are); the store records this in its ``read_cost`` attribute. Manifests are split
about one day per array (:data:`SPLIT`) and the forward run commits once per day.

Attribution: "Contains data from the Finnish Meteorological Institute (FMI), CC BY 4.0".
"""

from __future__ import annotations

import argparse
import datetime as dt
import re
from collections.abc import Callable

import pandas as pd
from loguru import logger

from planetary_datasets.providers.nexrad import ledger
from planetary_datasets.providers.odim import pvol

BUCKET = "fmi-opendata-radar-volume-hdf5"
REGION = "eu-west-1"
SOURCE = f"s3://{BUCKET}/"
STORE = "bkr/precipradar/fmi_pvol/{site}.icechunk"
#: Manifest split along time: about one day of sweeps per quantity array. A commit rewrites
#: every split it touches, so daily commits with daily splits add a day of refs each.
SPLIT = 288
#: How a reader pays for the references, recorded in the store attributes.
READ_COST = (
    "every quantity-sweep is about 450 virtual chunks (HDF5 20x20 chunks, ~600 B each): "
    "about 450 range GETs to read one"
)
LICENSE = "CC-BY-4.0"
ATTRIBUTION = "Contains data from the Finnish Meteorological Institute (FMI), CC BY 4.0"
FORWARD_START = pd.Timestamp("2027-01-01T00:00:00")
#: Volumes are uploaded within minutes; a day is indexed once it has been over this long.
FORWARD_SETTLE = dt.timedelta(hours=1)
FORWARD_START_DAYS = 2
#: Settled days before the newest volume's day listed again, so late uploads reach /late.
FORWARD_RELIST_DAYS = 2
KEY = re.compile(r"^(\d{4})/(\d{2})/(\d{2})/([a-z]{5})/(\d{12})_\4_PVOL\.h5$")
SITE = re.compile(r"^[a-z]{5}$")


def store_prefix(site: str) -> str:
    """The store prefix of one radar (``fianj`` and the like)."""
    if not SITE.fullmatch(site):
        raise ValueError(f"not an FMI radar name: {site!r}")
    return STORE.format(site=site)


def open_site_repo(site: str, config=None, create: bool = True):
    """Open (or create) the store of one radar with its anonymous virtual container."""
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    return open_virtual_repo(
        store_prefix(site),
        virtual_buckets=SOURCE,
        source_region=REGION,
        split_size=SPLIT,
        split_dim="time",
        config=config,
        create=create,
    )


def source_store():
    """The anonymous obstore client of the bucket, with retries and a generic User-Agent."""
    from obstore.store import S3Store

    return S3Store(
        BUCKET,
        region=REGION,
        skip_signature=True,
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


def fetch(key: str, store) -> bytes:
    """One object of the bucket, retried."""
    import obstore

    return ledger.with_retries(lambda: bytes(obstore.get(store, key).bytes()))


def parse_key(key: str) -> pd.Timestamp | None:
    """The volume time of a PVOL key, or None if the key is not one."""
    match = KEY.fullmatch(key)
    if not match or match[5][:8] != "".join(match.group(1, 2, 3)):
        return None
    return pd.Timestamp(dt.datetime.strptime(match[5], "%Y%m%d%H%M"))


def list_site_days(site: str, days, store=None) -> pd.DataFrame:
    """The PVOL objects of ``site`` under the given day prefixes, time ascending."""
    import obstore

    store = store if store is not None else source_store()
    rows = []
    for day in days:
        prefix = f"{day:%Y/%m/%d}/{site}/"

        def once(prefix=prefix):
            return [o for batch in obstore.list(store, prefix=prefix) for o in batch]

        for obj in ledger.with_retries(once):
            time = parse_key(obj["path"])
            if time is None:
                continue
            modified = pd.Timestamp(obj["last_modified"]).tz_convert("UTC").tz_localize(None)
            rows.append(
                {
                    "key": obj["path"],
                    "time": time,
                    "size": int(obj["size"]),
                    "last_modified": modified.floor("s"),
                }
            )
    frame = pd.DataFrame(rows, columns=["key", "time", "size", "last_modified"])
    return frame.sort_values(["time", "key"]).reset_index(drop=True)


def listed_sites(day: dt.date, store=None) -> list[str]:
    """The radars with a prefix on ``day``."""
    import obstore

    store = store if store is not None else source_store()
    found = ledger.with_retries(
        lambda: obstore.list_with_delimiter(store, prefix=f"{day:%Y/%m/%d}/")
    )
    sites = {p.rstrip("/").rsplit("/", 1)[-1] for p in found["common_prefixes"]}
    return sorted(s for s in sites if SITE.fullmatch(s))


def _set_attribution(repo) -> None:
    import zarr

    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="a")
    wanted = {
        "license": LICENSE,
        "attribution": ATTRIBUTION,
        "source": SOURCE,
        "read_cost": READ_COST,
    }
    if all(root.attrs.get(k) == v for k, v in wanted.items()):
        return
    root.attrs.update(wanted)
    session.commit("FMI attribution")


def forward(
    site: str,
    repo=None,
    now: dt.datetime | None = None,
    store=None,
    lister: Callable = list_site_days,
    fetcher: Callable = fetch,
    start=FORWARD_START,
    workers: int = 4,
    retry_problems: bool = False,
    retry_read_failed: bool = False,
) -> dict:
    """Reference the settled days of ``site`` after its store's newest volume, a commit a day.

    Lists from the day of the newest volume (or the last :data:`FORWARD_START_DAYS` days,
    never before ``start``, for a new store) to today, and indexes the UTC days that ended
    at least :data:`FORWARD_SETTLE` ago, so data lands about 01:00 UTC the next day. The
    :data:`FORWARD_RELIST_DAYS` days before the newest volume's day are listed again, so
    files uploaded late are recorded in ``/late``.

    Raises:
        ValueError: The store records another start, or holds volumes and records none.
    """
    import zarr
    from zarr.errors import GroupNotFoundError

    now = now or dt.datetime.now(dt.timezone.utc)
    today = now.date()
    repo = repo or open_site_repo(site)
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
    empty = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "late": 0}
    if first > today:
        return {**empty, "before_start": 0}
    store = store if store is not None else source_store()
    days = [first + dt.timedelta(days=i) for i in range((today - first).days + 1)]
    rows = lister(site, days, store)
    settled = pd.Timestamp(now - FORWARD_SETTLE).tz_convert("UTC").tz_localize(None)
    rows = rows[rows["time"] < settled.floor("D")]
    out = pvol.ingest_rows(
        rows,
        repo,
        SOURCE,
        store,
        fetcher,
        start=start,
        batch_volumes=None,
        workers=workers,
        now=now,
        retry_problems=retry_problems,
        retry_read_failed=retry_read_failed,
    )
    _set_attribution(repo)
    return out


def main(argv=None) -> None:
    """Index a time range of one radar, then optionally read some volumes back."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--site", required=True)
    parser.add_argument("--start", required=True, help="first volume time, ISO (UTC)")
    parser.add_argument("--end", required=True, help="end (exclusive), ISO (UTC)")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--readback", type=int, default=0, help="volumes to compare")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument(
        "--retry-problems", action="store_true", help="read volumes recorded with a problem again"
    )
    parser.add_argument(
        "--retry-read-failed",
        action="store_true",
        help="read volumes skipped after repeated failed reads again",
    )
    args = parser.parse_args(argv)
    start, end = pd.Timestamp(args.start), pd.Timestamp(args.end)
    store = source_store()
    repo = open_site_repo(args.site)
    days = pd.date_range(start.floor("D"), end - pd.Timedelta("1ns"), freq="D").date
    rows = list_site_days(args.site, days, store)
    rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
    out = pvol.ingest_rows(
        rows,
        repo,
        SOURCE,
        store,
        fetch,
        batch_volumes=None,
        workers=args.workers,
        retry_problems=args.retry_problems,
        retry_read_failed=args.retry_read_failed,
    )
    _set_attribution(repo)
    logger.info(f"{args.site}: {out}")
    if args.readback:
        sample = rows.sample(min(args.readback, len(rows)), random_state=args.seed)
        result = pvol.readback(repo, sample, store, fetch)
        logger.info(
            f"readback {result['volumes']} volumes, {result['quantities']} quantity sweeps, "
            f"{len(result['mismatches'])} mismatches: {result['mismatches'][:20]}"
        )


if __name__ == "__main__":
    main()
