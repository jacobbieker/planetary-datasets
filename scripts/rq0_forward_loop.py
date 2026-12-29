"""rq0 (Australian BoM) radar volume forward service loop: one commit per radar per settled day.

Runs from a merged-main export of planetary-datasets. Before the first settled day after
FORWARD_START nothing is opened or written. Each pass: forward every radar with a zip in the
last days, read back a sample of a settled day against the source files, and append one JSON
line each to stats.jsonl and readback.jsonl. Sleeps until 02:30 UTC the next day (or 2 h after
a failed pass). One radar at a time, at most rq0.MAX_WORKERS connections.

Usage: ``python scripts/rq0_forward_loop.py <logs dir>`` (AWS profile with write access to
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

from planetary_datasets.providers.odim import pvol, rq0

LOGS = pathlib.Path(".")
WORKERS = 16
#: Radars read back after each pass, one random volume of the settled day each.
SAMPLE = 4
#: Quantity-sweeps compared per volume; each read costs a whole volume entry.
PER_VOLUME = 6
#: A day's zip is written about 20:00 UTC the next day; passes run after it has settled.
PASS_AT = pd.Timedelta(hours=2, minutes=30)
FIRST_PASS = pd.Timestamp(rq0.FORWARD_START, tz="UTC") + pd.Timedelta(days=2) + PASS_AT
#: Days back a radar's catalogue is checked for a zip before it is forwarded.
RECENT_DAYS = 8


def cpu_hours() -> float:
    """CPU hours used by this process so far."""
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return (usage.ru_utime + usage.ru_stime) / 3600


def readback(sites: list[str], day: dt.date, store) -> dict:
    """Compare a random volume of ``day`` of up to SAMPLE radars with the source files."""
    out = {"day": str(day), "volumes": 0, "quantities": 0, "mismatches": [], "errors": {}}
    sites = sorted(sites)
    rng = random.Random(day.toordinal())
    rng.shuffle(sites)
    for site in sites:
        if out["volumes"] >= SAMPLE:
            break
        try:
            rows = rq0.list_site_days(site, [day], store)
            if rows.empty:
                continue
            repo = rq0.open_site_repo(site, create=False)
            held = zarr.open_group(repo.readonly_session("main").store, mode="r")["volumes"]
            rows = rows[rows["key"].isin({str(k) for k in held["key"][:]})]
            if rows.empty:
                continue
            row = rows.iloc[[rng.randrange(len(rows))]]
            got = pvol.readback(
                repo, row, store, rq0.fetch, per_volume=PER_VOLUME, number_sweeps=True
            )
        except Exception as exc:  # noqa: BLE001 - reported, the next radar is tried
            out["errors"][site] = f"{type(exc).__name__}: {exc}"[:200]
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


def active_sites(source, days) -> list[str]:
    """The radars with a zip on any of ``days``; the others get no store."""
    wanted = {f"{d:%Y%m%d}" for d in days}
    years = {d.year for d in days}
    return [
        site
        for site in rq0.list_sites(source)
        if any(
            name.split("_")[1].split(".")[0] in wanted
            for year in years
            for name in rq0._year_catalog(source, site, year)
        )
    ]


def one_pass() -> dict:
    """Forward every listed radar once, read a sample back, and log the lines."""
    now = dt.datetime.now(dt.timezone.utc)
    cpu0, wall0 = cpu_hours(), time.time()
    store = rq0.Source()
    today = now.date()
    recent = [today - dt.timedelta(days=i) for i in range(RECENT_DAYS)]
    sites = active_sites(store, recent)
    totals = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "late": 0, "before_start": 0}
    failed = {}
    for site in sites:
        try:
            out = rq0.forward(site, source=store, workers=WORKERS)
        except Exception as exc:  # noqa: BLE001 - one radar must not stop the others
            failed[site] = f"{type(exc).__name__}: {exc}"[:300]
            logger.error(f"{site}: {failed[site]}\n{traceback.format_exc()[-2000:]}")
            continue
        logger.info(f"{site}: {out}")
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
    day = (now - rq0.FORWARD_SETTLE).date() - dt.timedelta(days=2)
    if not read_back(day):
        check = readback([s for s in sites if s not in failed], day, store)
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
        next_pass = now.floor("D") + PASS_AT
        if next_pass <= now:
            next_pass += pd.Timedelta(days=1)
        if failed:
            next_pass = min(next_pass, now + pd.Timedelta(hours=2))
        logger.info(f"next pass at {next_pass}")
        time.sleep(max(60.0, (next_pass - now).total_seconds()))


if __name__ == "__main__":
    main()
