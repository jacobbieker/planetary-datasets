"""rq0 (Australian BoM) radar volume forward service loop: one commit per radar per settled day.

Runs from a merged-main export of planetary-datasets. Before the first settled day after
FORWARD_START nothing is opened or written. Each pass: forward every radar with a zip in the
last days, read back a sample of a settled day against the source files, and append one JSON
line each to stats.jsonl and readback.jsonl. Sleeps until 02:30 UTC the next day, or until the
earliest failed radar is due again. A radar that fails is retried after BACKOFF_BASE, doubling
per failure up to BACKOFF_CAP; its state is kept in state.json. A stale writer claim (a killed
run) is reported in stats.jsonl and the log with its holder and is never released here:
``--release <radar> <claim name>`` clears it by hand. Radars that already have a store are
forwarded every pass, so late old zips are found. One radar at a time, at most
rq0.MAX_WORKERS connections.

Usage: ``python scripts/rq0_forward_loop.py <logs dir>`` (AWS profile with write access to
the bkr bucket in ``AWS_PROFILE``); ``python scripts/rq0_forward_loop.py <logs dir> --release
<radar> <claim name>``.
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
BACKOFF_BASE = pd.Timedelta(hours=2)
BACKOFF_CAP = pd.Timedelta(hours=24)


def backoff(failures: int) -> pd.Timedelta:
    """The wait before a radar that has failed ``failures`` passes in a row is tried again."""
    return min(BACKOFF_BASE * 2 ** max(failures - 1, 0), BACKOFF_CAP)


def load_state() -> dict:
    """The per-radar failure state: ``{radar: {"failures": n, "retry_at": iso}}``."""
    path = LOGS / "state.json"
    return json.loads(path.read_text()) if path.exists() else {}


def save_state(state: dict) -> None:
    """Write the failure state."""
    (LOGS / "state.json").write_text(json.dumps(state, indent=1))


def due(state: dict, site: str, now: pd.Timestamp) -> bool:
    """Whether the radar is not waiting out a backoff."""
    entry = state.get(site)
    return entry is None or pd.Timestamp(entry["retry_at"]) <= now


def next_pass_at(state: dict, now: pd.Timestamp) -> pd.Timestamp:
    """The next daily pass, or the earliest retry of a failed radar if that is sooner."""
    daily = now.floor("D") + PASS_AT
    if daily <= now:
        daily += pd.Timedelta(days=1)
    retries = [pd.Timestamp(e["retry_at"]) for e in state.values()]
    retries = [at for at in retries if at > now]
    return min([daily, *retries]) if retries else daily


def readback_day(now: dt.datetime) -> dt.date:
    """The settled day whose sample is read back: two days before the newest settled one."""
    return (now - rq0.FORWARD_SETTLE).date() - dt.timedelta(days=2)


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
        if got["quantities"] <= 0:
            out["errors"][site] = "nothing was compared"
            continue
        out["volumes"] += got["volumes"]
        out["quantities"] += got["quantities"]
        out["mismatches"] += got["mismatches"]
    return out


def read_back(day: dt.date) -> bool:
    """Whether readback.jsonl has an accepted line for ``day``: quantities compared, no errors."""
    path = LOGS / "readback.jsonl"
    if not path.exists():
        return False
    for line in path.read_text().splitlines():
        got = json.loads(line)
        if got.get("day") == str(day) and got.get("quantities", 0) > 0 and not got.get("errors"):
            return True
    return False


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
    """Forward every active radar and every radar with a store once, read a sample back."""
    now = dt.datetime.now(dt.timezone.utc)
    stamp = pd.Timestamp(now)
    cpu0, wall0 = cpu_hours(), time.time()
    store = rq0.Source()
    today = now.date()
    recent = [today - dt.timedelta(days=i) for i in range(RECENT_DAYS)]
    active = active_sites(store, recent)
    sites = sorted(set(active) | {s for s in rq0.list_sites(store) if rq0.store_exists(s)})
    state = load_state()
    totals = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "late": 0, "before_start": 0}
    failed, stale, waiting = {}, {}, []
    for site in sites:
        if not due(state, site, stamp):
            waiting.append(site)
            continue
        try:
            out = rq0.forward(site, source=store, workers=WORKERS)
        except Exception as exc:  # noqa: BLE001 - one radar must not stop the others
            failed[site] = f"{type(exc).__name__}: {exc}"[:300]
            if isinstance(exc, pvol.WriterError):
                stale[site] = failed[site]
                logger.error(f"STALE WRITER CLAIM on radar {site}: {exc}; release by hand")
            logger.error(f"{site}: {failed[site]}\n{traceback.format_exc()[-2000:]}")
            failures = state.get(site, {}).get("failures", 0) + 1
            retry_at = stamp + backoff(failures)
            state[site] = {"failures": failures, "retry_at": retry_at.isoformat()}
            continue
        state.pop(site, None)
        logger.info(f"{site}: {out}")
        for key in totals:
            totals[key] += out.get(key, 0)
    save_state({site: entry for site, entry in state.items() if site in sites})
    stats = {
        "pass_start": now.isoformat(timespec="seconds"),
        "radars": len(sites),
        **totals,
        "problems": totals["volumes"] - totals["referenced"],
        "failed_radars": failed,
        "stale_claims": stale,
        "backoff_radars": waiting,
        "cpu_h": round(cpu_hours() - cpu0, 2),
        "wall_h": round((time.time() - wall0) / 3600, 2),
    }
    with open(LOGS / "stats.jsonl", "a") as f:
        f.write(json.dumps(stats) + "\n")
    logger.info(f"pass: {stats}")
    day = readback_day(now)
    if not read_back(day):
        bad = set(failed) | set(waiting)
        check = readback([s for s in sites if s not in bad], day, store)
        if check["quantities"] > 0:
            with open(LOGS / "readback.jsonl", "a") as f:
                f.write(json.dumps(check) + "\n")
        logger.info(f"readback: {check}")
    return stats


def release(site: str, name: str) -> None:
    """Clear the radar's writer claim ``name`` by hand (the only way a stale claim is cleared)."""
    pvol.release_writer(rq0.open_site_repo(site, create=False), name)
    logger.info(f"released claim {name!r} on radar {site}")


def main() -> None:
    """Run passes forever, one a settled day, failed radars retried with a capped backoff."""
    global LOGS
    LOGS = pathlib.Path(sys.argv[1])
    LOGS.mkdir(parents=True, exist_ok=True)
    logger.add(LOGS / "forward.log", rotation="100 MB", retention=20)
    if sys.argv[2:3] == ["--release"]:
        release(sys.argv[3], sys.argv[4])
        return
    while True:
        now = pd.Timestamp.now(tz="UTC")
        if now < FIRST_PASS:
            wait = min((FIRST_PASS - now).total_seconds(), 6 * 3600)
            logger.info(f"waiting for the first settled day, first pass at {FIRST_PASS}")
            time.sleep(wait)
            continue
        try:
            one_pass()
        except Exception as exc:  # noqa: BLE001 - a network error must not end the service
            logger.error(f"pass: {type(exc).__name__}: {exc}\n{traceback.format_exc()[-2000:]}")
            state = load_state()
            state["_pass"] = {"failures": 1, "retry_at": (now + BACKOFF_BASE).isoformat()}
            save_state(state)
        now = pd.Timestamp.now(tz="UTC")
        state = load_state()
        next_pass = next_pass_at(state, now)
        state.pop("_pass", None)
        save_state(state)
        logger.info(f"next pass at {next_pass}")
        time.sleep(max(60.0, (next_pass - now).total_seconds()))


if __name__ == "__main__":
    main()
