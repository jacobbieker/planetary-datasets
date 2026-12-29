"""NEXRAD Level II daily sampled readback against the Source Cooperative stores.

Once a day (after the forward pass has had time to commit yesterday) reads back about
SAMPLE volumes of yesterday, chosen at random across radars, with xradar as the reference,
and appends one JSON line to readback.jsonl. Retries are counted, never silent.

Usage: ``python scripts/nexrad_readback_loop.py <logs dir>``.
"""

import datetime as dt
import json
import pathlib
import random
import sys
import time
from types import SimpleNamespace

import numpy as np
import pandas as pd
import zarr
from loguru import logger

from planetary_datasets.providers.nexrad import ledger, sweeps

LOGS = pathlib.Path(".")
SAMPLE = 10
HOUR_UTC = 9


def yesterday_rows(site: str, day: dt.date):
    """The store of ``site`` and its referenced volumes of ``day``."""
    repo = sweeps.open_site_repo(site, create=False)
    volumes = zarr.open_group(repo.readonly_session("main").store, mode="r")["volumes"]
    times = volumes["time"][:]
    lo = int(pd.Timestamp(day).value // 10**9)
    keep = np.flatnonzero(
        (times >= lo) & (times < lo + 86400) & (volumes["status"][:] == sweeps.STATUS_REFERENCED)
    )
    return repo, [
        SimpleNamespace(time=pd.to_datetime(int(times[i]), unit="s"), key=str(volumes["key"][i]))
        for i in keep
    ]


def one_pass() -> dict:
    """Read back about SAMPLE volumes of yesterday and log a line."""
    day = dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=1)
    store = ledger.source_store()
    sites = sweeps.listed_sites(day, store)
    rng = random.Random(day.toordinal())
    rng.shuffle(sites)
    out = {"day": str(day), "volumes": 0, "sweeps": 0, "moments": 0, "mismatches": [],
           "retries": 0, "retried": [], "errors": {}}
    for site in sites:
        if out["volumes"] >= SAMPLE:
            break
        try:
            repo, rows = yesterday_rows(site, day)
        except Exception as exc:  # noqa: BLE001 - a radar without a store yet
            out["errors"][site] = f"{type(exc).__name__}: {exc}"[:200]
            continue
        if not rows:
            continue
        row = rng.choice(rows)
        try:
            got = sweeps.readback(repo, [row], store=store)
        except Exception as exc:  # noqa: BLE001 - reported, the next radar is tried
            out["errors"][row.key] = f"{type(exc).__name__}: {exc}"[:200]
            continue
        for key in ("volumes", "sweeps", "moments", "retries"):
            out[key] += got[key]
        out["mismatches"] += got["mismatches"]
        out["retried"] += got["retried"]
    with open(LOGS / "readback.jsonl", "a") as f:
        f.write(json.dumps(out) + "\n")
    logger.info(f"readback: {out}")
    return out


def first_readback() -> pd.Timestamp:
    """The first readback: the morning after the first forward day."""
    start = pd.Timestamp(sweeps.FORWARD_START, tz="UTC")
    return start + pd.Timedelta(days=1) + pd.Timedelta(hours=HOUR_UTC)


def main() -> None:
    """Read back once a day at HOUR_UTC, forever."""
    global LOGS
    LOGS = pathlib.Path(sys.argv[1])
    LOGS.mkdir(parents=True, exist_ok=True)
    logger.add(LOGS / "readback.log", rotation="50 MB", retention=10)
    while True:
        now = pd.Timestamp.now(tz="UTC")
        target = now.floor("D") + pd.Timedelta(hours=HOUR_UTC)
        if target <= now:
            target += pd.Timedelta(days=1)
        target = max(target, first_readback())
        logger.info(f"next readback at {target}")
        time.sleep(max(60.0, (target - now).total_seconds()))
        one_pass()


if __name__ == "__main__":
    main()
