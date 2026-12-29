"""ORD per-site PVOL backfill of a date range, one shard of the radars at a time.

Each radar is a store with one writer: the backfill claims the store as
``ord_pvol_backfill`` (a forward run waits for the claim) and releases it when the radar is
done. For each radar it indexes the range, reads a sample of its volumes back against the
source files and appends one receipt file: volumes,
referenced, refs, late, problems, manifest bytes, readback.

Radars are those with a prefix on any day of the range, sorted by size (middle day) and
dealt to the shards in turn. Receipts are one file per radar, ``<logs>/receipts/<CC>-<site>.json``,
so they do not depend on the shard count; a radar with a receipt is skipped, so a restart
resumes. Run in time order and before forward writes the stores.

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
    """Every radar with a prefix on any day of the range (a radar without PVOL files has none)."""
    found = set()
    for day in pd.date_range(start.floor("D"), end - pd.Timedelta("1ns"), freq="D").date:
        for country in ord_pvol._prefixes(store, f"{day:%Y/%m/%d}/"):
            if not ord_pvol.COUNTRY.fullmatch(country):
                continue
            for site in ord_pvol._prefixes(store, f"{day:%Y/%m/%d}/{country}/"):
                if ord_pvol.SITE.fullmatch(site) and (country, site) not in ord_pvol.REFUSED:
                    found.add((country, site))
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


def sample_readback(repo, rows: pd.DataFrame, store, fetcher) -> dict:
    """Read a sample of the stored volumes of ``rows`` back against the source files."""
    import zarr

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    held = {str(k) for k in root["volumes"]["key"][:]}
    volumes = ord_pvol.group_rows(rows, ord_pvol.ScanBook.load(repo))
    volumes = volumes[volumes["key"].isin(held)]
    if volumes.empty:
        return {"volumes": 0, "quantities": 0, "mismatches": [], "vacuous": True}
    sample = volumes.sample(min(READBACK_VOLUMES, len(volumes)), random_state=0)
    check = pvol.readback(repo, sample, store, fetcher)
    return {
        "volumes": check["volumes"],
        "quantities": check["quantities"],
        "mismatches": check["mismatches"][:20],
    }


def do_radar(country: str, site: str, start, end, store, fetcher=ord_pvol.fetch) -> dict:
    """Backfill and read back one radar; its receipt."""
    import zarr

    t = time.time()
    days = pd.date_range(start.floor("D"), end - pd.Timedelta("1ns"), freq="D").date
    rows = ord_pvol.list_site_days(country, site, days, store)
    rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
    if rows.empty:
        return {"radar": f"{country}/{site}", "files": 0, "note": "no PVOL files in the range"}
    repo = ord_pvol.open_site_repo(country, site)
    store_at = ord_pvol.store_start(repo) or start
    out = {}
    first_day = None
    with pvol.writer_claim(repo, ord_pvol.BACKFILL_WRITER):
        for day in sorted({t.date() for t in rows["time"]}):
            of_day = rows[rows["time"].dt.date == day]
            got = ord_pvol.ingest(
                of_day, repo, store, fetcher, start=pd.Timestamp(store_at), workers=WORKERS
            )
            for key, value in got.items():
                if isinstance(value, int):
                    out[key] = out.get(key, 0) + value
            if first_day is None and got.get("referenced"):
                span = [str(of_day["time"].min()), str(of_day["time"].max())]
                first_day = {
                    "day": str(day),
                    "range": span,
                    **sample_readback(repo, of_day, store, fetcher),
                }
                logger.info(f"{country}/{site} first-day readback: {first_day}")
                if first_day["mismatches"] or not first_day["quantities"]:
                    logger.error(f"{country}/{site}: first-day readback failed, stopping")
                    break
    if first_day and (first_day["mismatches"] or not first_day["quantities"]):
        return {
            "radar": f"{country}/{site}",
            "failed": "first-day readback has mismatches or is vacuous",
            "first_day_readback": first_day,
            "volumes": out.get("volumes", 0),
        }
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    if "volumes" not in root or not root["volumes"]["key"].shape[0]:
        return {
            "radar": f"{country}/{site}",
            "files": len(rows),
            "volumes": 0,
            "note": "no volume written (files before the store's start, late, or skipped)",
            **{k: out.get(k, 0) for k in ("late", "read_failed", "before_start")},
        }
    check = sample_readback(repo, rows, store, fetcher)
    return {
        "radar": f"{country}/{site}",
        "files": len(rows),
        **{k: out.get(k, 0) for k in ("volumes", "referenced", "refs", "late", "read_failed")},
        "problems": out.get("volumes", 0) - out.get("referenced", 0),
        "scans": len(ord_pvol.ScanBook.load(repo).sets),
        "first_day_readback": first_day,
        "manifest_bytes": manifest_bytes(country, site),
        "readback": check,
        "wall_h": round((time.time() - t) / 3600, 3),
    }


def main() -> None:
    """Backfill this shard's radars, one receipt file each (keyed by radar, not by shard)."""
    shard, shards = int(sys.argv[1]), int(sys.argv[2])
    logs = pathlib.Path(sys.argv[3])
    start, end = pd.Timestamp(sys.argv[4]), pd.Timestamp(sys.argv[5])
    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    end = min(end, (now - ord_pvol.FORWARD_SETTLE).floor("D"))
    (logs / "receipts").mkdir(parents=True, exist_ok=True)
    logger.add(logs / f"backfill-{shard}.log", rotation="100 MB", retention=20)
    store = ord_pvol.source_store()
    sizes = {}
    middle = (start + (end - start) / 2).date()
    for country, site in radars(start, end, store):
        rows = ord_pvol.list_site_days(country, site, [middle], store)
        sizes[country, site] = int(rows["size"].sum())
    order = sorted(sizes, key=lambda k: (-sizes[k], k))
    mine = [r for i, r in enumerate(order) if i % shards == shard]
    logger.info(f"shard {shard}/{shards}: {len(mine)} of {len(order)} radars")
    for country, site in mine:
        path = logs / "receipts" / f"{country}-{site}.json"
        if path.exists():
            continue
        try:
            receipt = do_radar(country, site, start, end, store)
        except Exception as exc:  # noqa: BLE001 - recorded; the next radar goes on
            error = f"{type(exc).__name__}: {exc}"[:400]
            logger.error(f"{country}/{site}: {error}")
            (logs / "receipts" / f"{country}-{site}.error").write_text(error)
            continue
        if receipt.get("failed"):
            logger.error(f"{country}/{site}: {receipt['failed']}")
            (logs / "receipts" / f"{country}-{site}.error").write_text(json.dumps(receipt))
            continue
        path.write_text(json.dumps(receipt))
        logger.info(f"{receipt}")


if __name__ == "__main__":
    main()
