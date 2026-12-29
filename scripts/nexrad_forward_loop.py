"""NEXRAD Level II forward service loop: every radar, one commit per site per settled day.

Runs from a merged-main export of planetary-datasets. Before the first settled day after
FORWARD_START nothing is opened or written. Each pass: forward every radar listed today or
yesterday, then the monthly ledger catch-up from FORWARD_FIRST_MONTH, then one JSON stats
line in stats.jsonl (store bytes and objects once a week, else null). Sleeps until the next
day's settle time (or 2 h after a failed pass).

Usage: ``python scripts/nexrad_forward_loop.py <logs dir>`` (AWS profile with write access
to the bkr bucket in ``AWS_PROFILE``).
"""

import datetime as dt
import json
import pathlib
import resource
import sys
import time
import traceback

import pandas as pd
from loguru import logger

from planetary_datasets.config import get_config
from planetary_datasets.providers.nexrad import ledger, sweeps

LOGS = pathlib.Path(".")
WORKERS = 4
#: How often the stores are sized: a recursive listing grows with every object written.
SIZE_EVERY = pd.Timedelta(days=7)
FIRST_PASS = (
    pd.Timestamp(sweeps.FORWARD_START, tz="UTC")
    + pd.Timedelta(days=1)
    + pd.Timedelta(sweeps.FORWARD_SETTLE)
    + pd.Timedelta(minutes=10)
)


def cpu_hours() -> float:
    """CPU hours used by this process so far."""
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return (usage.ru_utime + usage.ru_stime) / 3600


def store_bytes() -> tuple[int, int]:
    """Total bytes and objects of the NEXRAD stores on Source Cooperative."""
    import subprocess

    total = count = 0
    for prefix in ("nexrad_level2/", "nexrad_level2_ledger.icechunk/",
                   "nexrad_level2_ledger_late.icechunk/"):
        out = subprocess.run(
            ["aws", "s3", "ls", "--recursive", "--summarize", "--profile", "default",
             f"s3://us-west-2.opendata.source.coop/bkr/precipradar/{prefix}"],
            capture_output=True, text=True, check=False,
        ).stdout
        for line in out.splitlines():
            line = line.strip()
            if line.startswith("Total Objects:"):
                count += int(line.split(":")[1])
            elif line.startswith("Total Size:"):
                total += int(line.split(":")[1])
    return total, count


def last_sized(stats_path: pathlib.Path) -> pd.Timestamp | None:
    """When the stores were last sized, from the stats lines, or None if never."""
    if not stats_path.exists():
        return None
    when = None
    for text in stats_path.read_text().splitlines():
        line = json.loads(text)
        if line.get("store_bytes") is not None and line["store_bytes"] >= 0:
            when = pd.Timestamp(line["pass_start"])
    return when


def size_due(now: pd.Timestamp, stats_path: pathlib.Path) -> bool:
    """Whether this pass should size the stores (weekly)."""
    last = last_sized(stats_path)
    return last is None or now - last >= SIZE_EVERY


def one_pass() -> dict:
    """Forward every listed radar and the ledger once, and log a stats line."""
    now = dt.datetime.now(dt.timezone.utc)
    cpu0, wall0 = cpu_hours(), time.time()
    store = ledger.source_store()
    today = now.date()
    sites = sorted(
        set(sweeps.listed_sites(today, store))
        | set(sweeps.listed_sites(today - dt.timedelta(1), store))
    )
    totals = {"volumes": 0, "referenced": 0, "sweeps": 0, "late": 0, "before_start": 0}
    failed = {}
    for site in sites:
        try:
            out = sweeps.forward(site, store=store, workers=WORKERS)
        except Exception as exc:  # noqa: BLE001 - one radar must not stop the others
            failed[site] = f"{type(exc).__name__}: {exc}"[:300]
            logger.error(f"{site}: {failed[site]}\n{traceback.format_exc()[-2000:]}")
            continue
        logger.info(f"{site}: {out}")
        for key in totals:
            totals[key] += out.get(key, 0)
    cfg = get_config()
    try:
        led = ledger.catch_up(
            cfg.icechunk_repo(ledger.PREFIX),
            cfg.icechunk_repo(ledger.LATE_PREFIX),
            reconcile_months=2,
            store=store,
            first_month=ledger.FORWARD_FIRST_MONTH,
        )
        led = {"rows": led["rows"], "late": {str(k): v for k, v in led["late"].items()}}
    except Exception as exc:  # noqa: BLE001 - reported in the stats line
        led = {"error": f"{type(exc).__name__}: {exc}"[:300]}
        logger.error(f"ledger: {led['error']}")
    size = objects = None
    if size_due(pd.Timestamp(now), LOGS / "stats.jsonl"):
        try:
            size, objects = store_bytes()
        except Exception as exc:  # noqa: BLE001
            size, objects = -1, -1
            logger.error(f"store size: {exc}")
    stats = {
        "pass_start": now.isoformat(timespec="seconds"),
        "radars": len(sites),
        **totals,
        "problems": totals["volumes"] - totals["referenced"],
        "failed_radars": failed,
        "ledger": led,
        "cpu_h": round(cpu_hours() - cpu0, 2),
        "wall_h": round((time.time() - wall0) / 3600, 2),
        "store_bytes": size,
        "store_objects": objects,
    }
    with open(LOGS / "stats.jsonl", "a") as out:
        out.write(json.dumps(stats) + "\n")
    logger.info(f"pass: {stats}")
    return stats


def main() -> None:
    """Run passes forever, one a settled day."""
    global LOGS
    LOGS = pathlib.Path(sys.argv[1])
    LOGS.mkdir(parents=True, exist_ok=True)
    logger.add(LOGS / "forward.log", rotation="100 MB", retention=20)
    while True:
        now = pd.Timestamp.now(tz="UTC")
        if now < FIRST_PASS:
            wait = min((FIRST_PASS - now).total_seconds(), 6 * 3600)
            logger.info(f"waiting for the first settled day, first pass at {FIRST_PASS}")
            time.sleep(wait)
            continue
        stats = one_pass()
        now = pd.Timestamp.now(tz="UTC")
        next_pass = (now.floor("D") + pd.Timedelta(days=1)) + sweeps.FORWARD_SETTLE + pd.Timedelta(
            minutes=10
        )
        if stats["failed_radars"] or "error" in stats["ledger"]:
            next_pass = min(next_pass, now + pd.Timedelta(hours=2))
        logger.info(f"next pass at {next_pass}")
        time.sleep(max(60.0, (next_pass - now).total_seconds()))


if __name__ == "__main__":
    main()
