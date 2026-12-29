"""Backfill ORD radar data from EUMETSAT's monthly buckets into the EUMETSAT stores.

Usage: ``python scripts/ord_eumetsat_backfill.py <kind> <shard> <shards> <logs dir> <first
month> <last month> [--recheck | --accept <label> <month> |
--release <label> <writer name>]`` with kind ``pvol``, ``files`` or ``comp`` and months as
``YYYYMM``. Each radar's months run oldest to newest under one writer claim; only complete
radar-months are written, the rest go to ``<logs>/manifest-<kind>-<shard>.json`` and are
written by a later ``--recheck`` run once the archive has restored them (as late data);
``--accept`` marks a month final (a real outage, a feed that ran only part of it); the next
``--recheck`` writes it as it is. ``--release`` clears the claim of a killed run, given its
exact name, after the caller has checked that process is dead. A
month whose readback has mismatches or compares nothing stops that radar: its receipt is
``<logs>/receipts/<radar>.error`` and nothing is rerun automatically.
"""

import json
import pathlib
import sys
import traceback

import pandas as pd
from loguru import logger

from planetary_datasets.providers.odim import ord_eumetsat, ord_pvol, ord_pvol_files

WORKERS = 4


def last_settled_month(now: pd.Timestamp | None = None) -> str:
    """The newest month whose last day has settled."""
    now = now if now is not None else pd.Timestamp.now(tz="UTC").tz_localize(None)
    day = (now - ord_eumetsat.SETTLE).floor("D")
    for month in reversed(ord_eumetsat.months_between(f"{day:%Y}0101", day)):
        if ord_eumetsat.month_days(month)[-1] < day.date():
            return month
    return f"{day.year - 1}12"


def targets_for(kind: str, first: str, last: str) -> list[ord_eumetsat.Target]:
    """Every store of ``kind`` with files in the months, ordered by name."""
    if kind == "comp":
        return [ord_eumetsat.Target("comp")]
    if kind == "files":
        return [ord_eumetsat.Target("files", c, s) for c, s in sorted(ord_pvol_files.FILE_SITES)]
    found: set[tuple[str, str]] = set()
    for month in ord_eumetsat.months_between(f"{first}01", f"{last}01"):
        found |= set(ord_eumetsat.radars_in(month, ord_eumetsat.month_store(month)))
    return [ord_eumetsat.Target("pvol", c, s) for c, s in sorted(found)]


def receipt_name(target: ord_eumetsat.Target) -> str:
    return target.label.replace("/", "-").replace(":", "-")


def main() -> None:
    kind, shard, shards = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
    logs = pathlib.Path(sys.argv[4])
    first, last = sys.argv[5], min(sys.argv[6], last_settled_month())
    (logs / "receipts").mkdir(parents=True, exist_ok=True)
    logger.add(logs / f"eumetsat-{kind}-{shard}.log", rotation="100 MB", retention=20)
    manifest = ord_eumetsat.Manifest(logs / f"manifest-{kind}-{shard}.json")
    if "--release" in sys.argv:
        label, name = sys.argv[sys.argv.index("--release") + 1 : sys.argv.index("--release") + 3]
        country, site = (label.split(":")[0].split("/") + [""])[:2]
        ord_eumetsat.release(ord_eumetsat.Target(kind, country, site), name)
        return
    if "--accept" in sys.argv:
        label, month = sys.argv[sys.argv.index("--accept") + 1 : sys.argv.index("--accept") + 3]
        country, site = (label.split(":")[0].split("/") + [""])[:2]
        manifest.accept(ord_eumetsat.Target(kind, country, site), month)
        return
    targets = targets_for(kind, first, last)
    mine = targets[shard::shards]
    logger.info(f"{kind} shard {shard}/{shards}: {len(mine)} of {len(targets)} stores, {first}..{last}")
    if "--recheck" in sys.argv:
        by_label = {t.label: t for t in mine}
        for result in ord_eumetsat.recheck(manifest, by_label, workers=WORKERS):
            logger.info(f"recheck: {result}")
        return
    for target in mine:
        path = logs / "receipts" / f"{receipt_name(target)}.json"
        if path.exists() and (json.loads(path.read_text()) or [{}])[-1].get("month", "") >= last:
            continue
        try:
            months = ord_eumetsat.backfill(target, first, last, manifest, workers=WORKERS)
        except Exception as exc:  # noqa: BLE001 - recorded; the next store goes on
            error = f"{type(exc).__name__}: {exc}"[:400]
            logger.error(f"{target.label}: {error}\n{traceback.format_exc()[-1500:]}")
            (logs / "receipts" / f"{receipt_name(target)}.error").write_text(error)
            continue
        bad = [m for m in months if (m.get("readback") or {}).get("mismatches")
               or (m.get("readback") or {}).get("vacuous")]
        if bad:
            logger.error(f"{target.label}: readback failed in {bad[0]['month']}")
            (logs / "receipts" / f"{receipt_name(target)}.error").write_text(json.dumps(months))
            continue
        path.write_text(json.dumps(months, default=str))
        logger.info(f"{target.label}: {months}")


if __name__ == "__main__":
    main()
