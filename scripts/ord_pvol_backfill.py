"""ORD per-site PVOL backfill of a date range, one shard of the radars at a time.

Each radar is a store with one writer: the backfill claims the store as
``ord_pvol_backfill`` (a forward run waits for the claim) and releases it when the radar is
done. For each radar it indexes the range, reads a sample of its volumes back against the
source files and appends one receipt line to ``<logs>/receipts-<shard>.jsonl``: volumes,
referenced, refs, late, problems, manifest bytes, readback.

Radars are the ones with PVOL files on the first, middle and last day of the range, sorted
by size and dealt to the shards in turn. A radar whose receipt already exists is skipped,
so a restart resumes.

Usage: ``python scripts/ord_pvol_backfill.py <shard> <shards> <logs dir> <start> <end>``
(AWS profile with write access to the bkr bucket in ``AWS_PROFILE``).
"""

import json
import pathlib
import sys
import time

import pandas as pd
from loguru import logger

from planetary_datasets.providers.odim import ord_pvol, pvol

READBACK_VOLUMES = 12
WORKERS = 4


def radars(start: pd.Timestamp, end: pd.Timestamp, store) -> list[tuple[str, str]]:
    """The radars with PVOL files on the first, middle and last day of the range."""
    last = (end - pd.Timedelta("1ns")).date()
    days = {start.date(), (start + (end - start) / 2).date(), last}
    found = set()
    for day in sorted(days):
        found |= set(ord_pvol.listed_sites(day, store))
    return sorted(found)


def manifest_bytes(country: str, site: str) -> int:
    """Total bytes of the store's objects."""
    import fsspec

    from planetary_datasets.config import get_config

    cfg = get_config()
    fs = fsspec.filesystem("s3", **cfg.fsspec_storage_options())
    path = cfg.store_path(ord_pvol.store_prefix(country, site)).removeprefix("s3://")
    if cfg.use_local_store:
        import subprocess

        out = subprocess.run(["du", "-sb", path], capture_output=True, text=True, check=True)
        return int(out.stdout.split()[0])
    return int(sum(v["size"] for v in fs.find(path, detail=True).values()))


def do_radar(country: str, site: str, start, end, store) -> dict:
    """Backfill and read back one radar; its receipt."""
    t = time.time()
    repo = ord_pvol.open_site_repo(country, site)
    days = pd.date_range(start.floor("D"), end - pd.Timedelta("1ns"), freq="D").date
    rows = ord_pvol.list_site_days(country, site, days, store)
    rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
    store_at = ord_pvol.store_start(repo) or start
    pvol.claim_writer(repo, ord_pvol.BACKFILL_WRITER)
    try:
        out = ord_pvol.ingest(rows, repo, store, start=pd.Timestamp(store_at), workers=WORKERS)
    finally:
        pvol.release_writer(repo, ord_pvol.BACKFILL_WRITER)
    volumes = ord_pvol.group_rows(rows, ord_pvol.ScanBook.load(repo))
    sample = volumes.sample(min(READBACK_VOLUMES, len(volumes)), random_state=0)
    check = pvol.readback(repo, sample, store, ord_pvol.fetch)
    return {
        "radar": f"{country}/{site}",
        "files": len(rows),
        **{k: out.get(k, 0) for k in ("volumes", "referenced", "refs", "late", "read_failed")},
        "problems": out.get("volumes", 0) - out.get("referenced", 0),
        "scans": len(ord_pvol.ScanBook.load(repo).sets),
        "manifest_bytes": manifest_bytes(country, site),
        "readback": {
            "volumes": check["volumes"],
            "quantities": check["quantities"],
            "mismatches": check["mismatches"][:20],
        },
        "wall_h": round((time.time() - t) / 3600, 3),
    }


def main() -> None:
    """Backfill this shard's radars, one receipt line each."""
    shard, shards = int(sys.argv[1]), int(sys.argv[2])
    logs = pathlib.Path(sys.argv[3])
    start, end = pd.Timestamp(sys.argv[4]), pd.Timestamp(sys.argv[5])
    logs.mkdir(parents=True, exist_ok=True)
    logger.add(logs / f"backfill-{shard}.log", rotation="100 MB", retention=20)
    receipts = logs / f"receipts-{shard}.jsonl"
    done = (
        {json.loads(line)["radar"] for line in receipts.read_text().splitlines()}
        if receipts.exists()
        else set()
    )
    store = ord_pvol.source_store()
    sizes = {}
    for country, site in radars(start, end, store):
        rows = ord_pvol.list_site_days(country, site, [(start + (end - start) / 2).date()], store)
        sizes[country, site] = int(rows["size"].sum())
    order = sorted(sizes, key=lambda k: -sizes[k])
    mine = [r for i, r in enumerate(order) if i % shards == shard]
    logger.info(f"shard {shard}/{shards}: {len(mine)} radars")
    for country, site in mine:
        if f"{country}/{site}" in done:
            continue
        try:
            receipt = do_radar(country, site, start, end, store)
        except Exception as exc:  # noqa: BLE001 - recorded; the next radar goes on
            receipt = {"radar": f"{country}/{site}", "error": f"{type(exc).__name__}: {exc}"[:400]}
            logger.error(f"{country}/{site}: {receipt['error']}")
            with open(logs / f"errors-{shard}.jsonl", "a") as f:
                f.write(json.dumps(receipt) + "\n")
            continue
        with open(receipts, "a") as f:
            f.write(json.dumps(receipt) + "\n")
        logger.info(f"{receipt}")


if __name__ == "__main__":
    main()
