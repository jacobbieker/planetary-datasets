"""EUMETNET ORD composite forward service loop: one commit per settled UTC day.

Runs from a merged-main export of planetary-datasets after the backfill. While the backfill
(or any other writer) holds the store, a pass raises WriterError, is logged, and is tried
again 30 minutes later, so the loop can be started before the backfill ends and takes over
when the backfill releases its claim. Each pass that referenced files reads a sample of the
newest settled day back and appends one JSON line each to stats.jsonl and readback.jsonl.
The pass runs daily at 01:10 UTC (2 h after a failed pass).

Usage: ``python scripts/ord_forward_loop.py <logs dir>`` (AWS profile with write access to
the bkr bucket in ``AWS_PROFILE``).
"""

import datetime as dt
import json
import pathlib
import random
import resource
import sys
import time
import traceback

import pandas as pd
import zarr
from loguru import logger

from planetary_datasets.providers.odim import ord_comp, pvol

LOGS = pathlib.Path(".")
WORKERS = 4
#: Files read back after a pass that referenced files.
SAMPLE = 8
HOUR_UTC, MINUTE_UTC = 1, 10
WRITER_RETRY = pd.Timedelta(minutes=30)
FAILED_RETRY = pd.Timedelta(hours=2)


def cpu_hours() -> float:
    """CPU hours used by this process so far."""
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return (usage.ru_utime + usage.ru_stime) / 3600


def readback(repo, day: dt.date, store) -> dict:
    """Compare SAMPLE referenced composites of ``day`` with the source files."""
    rows = ord_comp.list_days([day], store)
    held = zarr.open_group(repo.readonly_session("main").store, mode="r")["volumes"]
    rows = rows[rows["key"].isin({str(k) for k in held["key"][:]})]
    out = {"day": str(day), "files": 0, "layers": 0, "mismatches": [], "errors": ""}
    if rows.empty:
        return out
    rng = random.Random(day.toordinal())
    sample = rows.iloc[sorted(rng.sample(range(len(rows)), min(SAMPLE, len(rows))))]
    got = ord_comp.readback(repo, sample, store)
    return {**out, **got}


def one_pass() -> dict | None:
    """Forward once and log the lines; None if another writer holds the store."""
    now = dt.datetime.now(dt.timezone.utc)
    cpu0, wall0 = cpu_hours(), time.time()
    store = ord_comp.source_store()
    repo = ord_comp.open_repo()
    try:
        out = ord_comp.forward(repo=repo, store=store, workers=WORKERS)
        error = ""
    except pvol.WriterError as exc:
        logger.info(f"waiting for the writer claim: {exc}")
        return None
    except Exception as exc:  # noqa: BLE001 - reported in the stats line, retried in 2 h
        out = {}
        error = f"{type(exc).__name__}: {exc}"[:300]
        logger.error(f"forward: {error}\n{traceback.format_exc()[-2000:]}")
    stats = {
        "pass_start": now.isoformat(timespec="seconds"),
        **{k: out.get(k, 0) for k in ("volumes", "referenced", "sweeps", "refs", "late")},
        "problems": out.get("volumes", 0) - out.get("referenced", 0),
        "error": error,
        "cpu_h": round(cpu_hours() - cpu0, 2),
        "wall_h": round((time.time() - wall0) / 3600, 2),
    }
    with open(LOGS / "stats.jsonl", "a") as f:
        f.write(json.dumps(stats) + "\n")
    logger.info(f"pass: {stats}")
    if stats["referenced"]:
        day = (now - ord_comp.FORWARD_SETTLE).date() - dt.timedelta(days=1)
        try:
            check = readback(repo, day, store)
        except Exception as exc:  # noqa: BLE001 - reported in the readback line
            check = {"day": str(day), "errors": f"{type(exc).__name__}: {exc}"[:300]}
        with open(LOGS / "readback.jsonl", "a") as f:
            f.write(json.dumps(check) + "\n")
        logger.info(f"readback: {check}")
    return stats


def main() -> None:
    """Run passes forever, one a settled day."""
    global LOGS
    LOGS = pathlib.Path(sys.argv[1])
    LOGS.mkdir(parents=True, exist_ok=True)
    logger.add(LOGS / "forward.log", rotation="100 MB", retention=20)
    while True:
        try:
            stats = one_pass()
        except Exception as exc:  # noqa: BLE001 - a network error must not end the service
            logger.error(f"pass: {type(exc).__name__}: {exc}\n{traceback.format_exc()[-2000:]}")
            stats = {"error": str(exc)}
        now = pd.Timestamp.now(tz="UTC")
        next_pass = now.floor("D") + pd.Timedelta(hours=HOUR_UTC, minutes=MINUTE_UTC)
        if next_pass <= now:
            next_pass += pd.Timedelta(days=1)
        if stats is None:
            next_pass = min(next_pass, now + WRITER_RETRY)
        elif stats["error"]:
            next_pass = min(next_pass, now + FAILED_RETRY)
        logger.info(f"next pass at {next_pass}")
        time.sleep(max(60.0, (next_pass - now).total_seconds()))


if __name__ == "__main__":
    main()
