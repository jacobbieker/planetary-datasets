"""NEXRAD Level II backfill of a date range, one shard of the radars at a time.

Each radar's store (``bkr/precipradar/nexrad_level2/<SITE>.icechunk``) runs oldest to newest
over ``[start, end)`` (its time axis only grows), one commit per UTC day, listing the day
prefixes directly. The run claims each store as its one writer under a unique name
(``nexrad_backfill@host:pid:token``): a forward pass that finds the claim waits and catches
up afterwards, and a backfill that finds forward's claim waits. After a radar's first
referenced day it reads a sample back against xradar; when the radar is done it writes a
receipt, ``<logs>/receipts/<SITE>.json`` (volumes, referenced, refs, late, problems, bytes
read, first readback), independent of the shard count. A radar with a receipt is skipped,
and a rerun resumes from the store's newest volume. A claim left by a crashed run stays
until released with ``--release SITE NAME``.

Usage: ``python scripts/nexrad_backfill.py <shard> <shards> <logs dir> <start> <end>``
or ``python scripts/nexrad_backfill.py --release SITE NAME`` (AWS profile with write access
to the bkr bucket in ``AWS_PROFILE``).
"""

import json
import os
import pathlib
import secrets
import socket
import sys
import time
import traceback

import numpy as np
import pandas as pd
from loguru import logger

from planetary_datasets.providers.nexrad import ledger, sweeps
from planetary_datasets.providers.odim import pvol

WORKERS = 4
READBACK_VOLUMES = 6
#: Seconds to wait before trying a store whose writer is another run again.
WAIT = 600


def writer_name() -> str:
    """A claim name unique to this run."""
    return f"nexrad_backfill@{socket.gethostname()}:{os.getpid()}:{secrets.token_hex(4)}"


def sites_in(start: pd.Timestamp, end: pd.Timestamp, store) -> list[str]:
    """Every radar with a prefix on any day of the range."""
    found: set[str] = set()
    for day in pd.date_range(start.floor("D"), end - pd.Timedelta("1ns"), freq="D").date:
        found |= set(sweeps.listed_sites(day, store))
    return sorted(found)


def first_readback(repo, rows: pd.DataFrame, store, fetcher=sweeps.fetch) -> dict:
    """Read a sample of the referenced volumes of ``rows`` back against xradar."""
    import zarr

    root = zarr.open_group(repo.readonly_session("main").store, mode="r")["volumes"]
    keys = {
        str(k)
        for k, status in zip(root["key"][:], root["status"][:], strict=True)
        if status == sweeps.STATUS_REFERENCED
    }
    held = rows[rows["key"].isin(keys)]
    sample = held.iloc[np.random.default_rng(0).permutation(len(held))[:READBACK_VOLUMES]]
    out = sweeps.readback(repo, list(sample.itertuples(index=False)), store=store, fetcher=fetcher)
    return {k: out[k] for k in ("volumes", "sweeps", "moments")} | {
        "mismatches": out["mismatches"][:10]
    }


def do_site(site: str, start, end, store, lister=sweeps.list_site_days, fetcher=sweeps.fetch):
    """Backfill one radar oldest to newest; its receipt."""
    t = time.time()
    repo = sweeps.open_site_repo(site)
    name = writer_name()
    totals = {"volumes": 0, "referenced": 0, "refs": 0, "late": 0, "bytes": 0, "before_start": 0}
    readback = None
    day_range = None
    release_failed = None
    while True:
        try:
            pvol.claim_writer(repo, name)
            break
        except pvol.WriterError as exc:
            logger.info(f"{site}: waiting for the writer claim: {exc}")
            time.sleep(WAIT)
    try:
        recorded = sweeps.store_start(repo)
        if recorded is not None and pd.Timestamp(recorded) > pd.Timestamp(start):
            raise ValueError(
                f"the store starts at {recorded}, after the backfill start {start}: "
                "its older history cannot be added to an existing time axis"
            )
        start_at = pd.Timestamp(recorded or start)
        last = sweeps.last_volume(repo)
        first = pd.Timestamp(start).floor("D")
        if last is not None:
            first = max(first, pd.Timestamp(last[0], unit="s").floor("D"))
        for day in pd.date_range(first, end - pd.Timedelta("1ns"), freq="D").date:
            rows = lister(site, [day], store)
            rows = rows[(rows["time"] >= start) & (rows["time"] < end)]
            if rows.empty:
                continue
            out = sweeps.ingest_rows(
                site,
                rows,
                repo,
                batch_volumes=None,
                workers=WORKERS,
                store=store,
                fetcher=fetcher,
                start=start_at,
            )
            for key in totals:
                totals[key] += out.get(key, 0)
            if readback is None and out["referenced"]:
                readback = first_readback(repo, rows, store, fetcher)
                day_range = [str(rows["time"].min()), str(rows["time"].max())]
                logger.info(f"{site} first readback {day}: {readback}")
                if readback["mismatches"] or not readback["moments"]:
                    logger.error(f"{site}: first readback failed, stopping")
                    break
    finally:
        try:
            pvol.release_writer(repo, name)
        except Exception as exc:  # noqa: BLE001 - never hides the run's own error
            release_failed = f"{type(exc).__name__}: {exc}"[:300]
            logger.error(f"{site}: releasing {name}: {release_failed}")
    if readback and (readback["mismatches"] or not readback["moments"]):
        return {
            "site": site,
            "failed": "first readback has mismatches or is vacuous",
            "first_readback": readback,
            "first_day": day_range,
            "release_failed": release_failed,
            **totals,
        }
    return {
        "site": site,
        **totals,
        "problems": totals["volumes"] - totals["referenced"],
        "first_readback": readback,
        "first_day": day_range,
        "release_failed": release_failed,
        "wall_h": round((time.time() - t) / 3600, 3),
    }


def release(site: str, name: str) -> None:
    """Clear the stale claim ``name`` of one radar's store."""
    pvol.release_writer(sweeps.open_site_repo(site, create=False), name)


def main() -> None:
    """Backfill this shard's radars, one receipt file each."""
    if sys.argv[1] == "--release":
        release(sys.argv[2], sys.argv[3])
        return
    shard, shards = int(sys.argv[1]), int(sys.argv[2])
    logs = pathlib.Path(sys.argv[3])
    start, end = pd.Timestamp(sys.argv[4]), pd.Timestamp(sys.argv[5])
    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    end = min(end, (now - sweeps.FORWARD_SETTLE).floor("D"))
    (logs / "receipts").mkdir(parents=True, exist_ok=True)
    logger.add(logs / f"backfill-{shard}.log", rotation="100 MB", retention=20)
    store = ledger.source_store()
    sites = sites_in(start, end, store)
    mine = sites[shard::shards]
    logger.info(f"shard {shard}/{shards}: {len(mine)} of {len(sites)} radars, {start}..{end}")
    for site in mine:
        path = logs / "receipts" / f"{site}.json"
        if path.exists():
            continue
        try:
            receipt = do_site(site, start, end, store)
        except Exception as exc:  # noqa: BLE001 - recorded; the next radar goes on
            error = f"{type(exc).__name__}: {exc}"[:400]
            logger.error(f"{site}: {error}\n{traceback.format_exc()[-1500:]}")
            (logs / "receipts" / f"{site}.error").write_text(error)
            continue
        if receipt.get("failed"):
            logger.error(f"{site}: {receipt['failed']}")
            (logs / "receipts" / f"{site}.error").write_text(json.dumps(receipt))
            continue
        path.write_text(json.dumps(receipt))
        if receipt.get("release_failed"):
            logger.error(f"{site}: writer claim left held: {receipt['release_failed']}")
        logger.info(f"{receipt}")


if __name__ == "__main__":
    main()
