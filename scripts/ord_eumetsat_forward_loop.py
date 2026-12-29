"""ORD EUMETSAT forward loop: every store, one commit per settled day.

Runs from a merged-main export. Each pass forwards every radar with files today or yesterday
(volumes, plus the per-file radars) and the composites; a store that does not exist is left
for the backfill (:func:`ord_eumetsat.forward`). One JSON line per pass goes to stats.jsonl.
Sleeps until the next settled day (2 h after a failed pass).

Usage: ``python scripts/ord_eumetsat_forward_loop.py <logs dir>``.
"""

import datetime as dt
import json
import pathlib
import sys
import time
import traceback

import pandas as pd
from loguru import logger

from planetary_datasets.providers.odim import ord_eumetsat, ord_pvol, ord_pvol_files, pvol

WORKERS = 4


def targets(now: dt.datetime) -> list[ord_eumetsat.Target]:
    """The stores to forward: composites, per-file radars, radars listed today or yesterday."""
    found: set[tuple[str, str]] = set()
    for day in (now.date(), now.date() - dt.timedelta(days=1)):
        found |= set(ord_pvol.listed_sites(day, ord_eumetsat.month_store(ord_eumetsat.month_of(day))))
    out = [ord_eumetsat.Target("comp")]
    out += [ord_eumetsat.Target("files", c, s) for c, s in sorted(ord_pvol_files.FILE_SITES)]
    out += [ord_eumetsat.Target("pvol", c, s) for c, s in sorted(found)]
    return out


def one_pass(logs: pathlib.Path) -> bool:
    """Forward every store once; whether any failed."""
    now = dt.datetime.now(dt.timezone.utc)
    totals = {"volumes": 0, "referenced": 0, "sweeps": 0, "refs": 0, "late": 0, "before_start": 0}
    failed, waiting = {}, []
    for target in targets(now):
        try:
            out = ord_eumetsat.forward(target, now=now, workers=WORKERS)
        except pvol.WriterError:
            waiting.append(target.label)
            continue
        except Exception as exc:  # noqa: BLE001 - one store must not stop the others
            failed[target.label] = f"{type(exc).__name__}: {exc}"[:300]
            logger.error(f"{target.label}: {failed[target.label]}\n{traceback.format_exc()[-2000:]}")
            continue
        logger.info(f"{target.label}: {out}")
        for key in totals:
            totals[key] += out.get(key, 0)
    stats = {
        "pass_start": now.isoformat(timespec="seconds"),
        **totals,
        "problems": totals["volumes"] - totals["referenced"],
        "waiting_for_writer": waiting,
        "failed": failed,
    }
    with open(logs / "stats.jsonl", "a") as f:
        f.write(json.dumps(stats) + "\n")
    logger.info(f"pass: {stats}")
    return bool(failed)


def main() -> None:
    logs = pathlib.Path(sys.argv[1])
    logs.mkdir(parents=True, exist_ok=True)
    logger.add(logs / "forward.log", rotation="100 MB", retention=20)
    while True:
        try:
            failed = one_pass(logs)
        except Exception as exc:  # noqa: BLE001 - a network error must not end the service
            logger.error(f"pass: {type(exc).__name__}: {exc}\n{traceback.format_exc()[-2000:]}")
            failed = True
        now = pd.Timestamp.now(tz="UTC")
        next_pass = now.floor("D") + pd.Timedelta(ord_eumetsat.SETTLE) + pd.Timedelta(minutes=10)
        if next_pass <= now:
            next_pass += pd.Timedelta(days=1)
        if failed:
            next_pass = min(next_pass, now + pd.Timedelta(hours=2))
        logger.info(f"next pass at {next_pass}")
        time.sleep(max(60.0, (next_pass - now).total_seconds()))


if __name__ == "__main__":
    main()
