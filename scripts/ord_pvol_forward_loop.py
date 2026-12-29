"""ORD PVOL forward service loop: every radar, one commit per site per settled day.

Runs from a merged-main export of planetary-datasets. Before the first settled day after
FORWARD_START nothing is opened or written. Each pass: forward every radar listed today or
yesterday, read back a sample of the newest settled day against the source files, and append
one JSON line each to stats.jsonl and readback.jsonl. Sleeps until the next day's settle time
(or 2 h after a failed pass).

Usage: ``python scripts/ord_pvol_forward_loop.py <logs dir>`` (AWS profile with write access to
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

from planetary_datasets.providers.odim import ord_pvol, ord_pvol_files, pvol

LOGS = pathlib.Path(".")
WORKERS = 4
#: Radars read back after each pass, one random volume of the settled day each.
SAMPLE = 6
FIRST_PASS = (
    pd.Timestamp(ord_pvol.FORWARD_START, tz="UTC")
    + pd.Timedelta(days=1)
    + pd.Timedelta(ord_pvol.FORWARD_SETTLE)
    + pd.Timedelta(minutes=10)
)


def cpu_hours() -> float:
    """CPU hours used by this process so far."""
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return (usage.ru_utime + usage.ru_stime) / 3600


def readback(sites: list[tuple[str, str]], day: dt.date, store) -> dict:
    """Compare a random volume of ``day`` of up to SAMPLE radars with the source files."""
    out = {"day": str(day), "volumes": 0, "quantities": 0, "mismatches": [], "errors": {}}
    sites = sorted(sites)
    rng = random.Random(day.toordinal())
    rng.shuffle(sites)
    for country, site in sites:
        if out["volumes"] >= SAMPLE:
            break
        name = f"{country}/{site}"
        try:
            repo = ord_pvol.open_site_repo(country, site, create=False)
            rows = ord_pvol.group_rows(
                ord_pvol.list_site_days(country, site, [day], store), ord_pvol.ScanBook.load(repo)
            )
            if rows.empty:
                continue
            held = zarr.open_group(repo.readonly_session("main").store, mode="r")["volumes"]
            rows = rows[rows["key"].isin({str(k) for k in held["key"][:]})]
            if rows.empty:
                continue
            row = rows.iloc[[rng.randrange(len(rows))]]
            got = pvol.readback(repo, row, store, ord_pvol.fetch)
        except Exception as exc:  # noqa: BLE001 - reported, the next radar is tried
            out["errors"][name] = f"{type(exc).__name__}: {exc}"[:200]
            continue
        out["volumes"] += got["volumes"]
        out["quantities"] += got["quantities"]
        out["mismatches"] += got["mismatches"]
    return out


def read_back(day: dt.date) -> bool:
    """Whether readback.jsonl already has a line for ``day``."""
    path = LOGS / "readback.jsonl"
    return path.exists() and any(
        json.loads(line).get("day") == str(day) for line in path.read_text().splitlines()
    )


def one_pass() -> dict:
    """Forward every listed radar once, read a sample back, and log the lines."""
    now = dt.datetime.now(dt.timezone.utc)
    cpu0, wall0 = cpu_hours(), time.time()
    store = ord_pvol.source_store()
    today = now.date()
    sites = sorted(
        set(ord_pvol.listed_sites(today, store)) | set(ord_pvol.listed_sites(today - dt.timedelta(1), store))
    )
    totals = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "late": 0, "before_start": 0}
    failed = {}
    for site in sites:
        name = "/".join(site)
        try:
            out = ord_pvol.forward(*site, store=store, workers=WORKERS)
        except Exception as exc:  # noqa: BLE001 - one radar must not stop the others
            failed[name] = f"{type(exc).__name__}: {exc}"[:300]
            logger.error(f"{name}: {failed[name]}\n{traceback.format_exc()[-2000:]}")
            continue
        logger.info(f"{name}: {out}")
        for key in totals:
            totals[key] += out.get(key, 0)
    for site in sorted(ord_pvol_files.FILE_SITES):
        name = "/".join(site) + " (files)"
        try:
            out = ord_pvol_files.forward(*site, store=store, workers=WORKERS)
        except Exception as exc:  # noqa: BLE001 - one radar must not stop the others
            failed[name] = f"{type(exc).__name__}: {exc}"[:300]
            logger.error(f"{name}: {failed[name]}\n{traceback.format_exc()[-2000:]}")
            continue
        logger.info(f"{name}: {out}")
        for key in totals:
            totals[key] += out.get(key, 0)
    stats = {
        "pass_start": now.isoformat(timespec="seconds"),
        "radars": len(sites),
        **totals,
        "problems": totals["volumes"] - totals["referenced"],
        "failed_radars": failed,
        "cpu_h": round(cpu_hours() - cpu0, 2),
        "wall_h": round((time.time() - wall0) / 3600, 2),
    }
    with open(LOGS / "stats.jsonl", "a") as f:
        f.write(json.dumps(stats) + "\n")
    logger.info(f"pass: {stats}")
    day = (now - ord_pvol.FORWARD_SETTLE).date() - dt.timedelta(days=1)
    if not read_back(day):
        check = readback([s for s in sites if "/".join(s) not in failed], day, store)
        if check["volumes"]:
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
        now = pd.Timestamp.now(tz="UTC")
        if now < FIRST_PASS:
            wait = min((FIRST_PASS - now).total_seconds(), 6 * 3600)
            logger.info(f"waiting for the first settled day, first pass at {FIRST_PASS}")
            time.sleep(wait)
            continue
        try:
            failed = bool(one_pass()["failed_radars"])
        except Exception as exc:  # noqa: BLE001 - a network error must not end the service
            logger.error(f"pass: {type(exc).__name__}: {exc}\n{traceback.format_exc()[-2000:]}")
            failed = True
        now = pd.Timestamp.now(tz="UTC")
        next_pass = now.floor("D") + pd.Timedelta(ord_pvol.FORWARD_SETTLE) + pd.Timedelta(minutes=10)
        if next_pass <= now:
            next_pass += pd.Timedelta(days=1)
        if failed:
            next_pass = min(next_pass, now + pd.Timedelta(hours=2))
        logger.info(f"next pass at {next_pass}")
        time.sleep(max(60.0, (next_pass - now).total_seconds()))


if __name__ == "__main__":
    main()
