r"""Backfill the ENTSO-E Transparency Platform store, safe to resume.

Writes ``bkr/obs/grid/entsoe.icechunk`` one complete window at a time (a UTC day, or a year
for installed capacity). A window already in the store is skipped, so a rerun picks up where
the last stopped. Needs the API token in ``~/.config/pd-ingest/entsoe_api_key`` (mode 600)
or ``ENTSOE_API_KEY``; refuses before any request if it is missing.

Datasets that are not on ENTSO-E's free re-use list (everything but ``load_forecast_da`` and
``flows``) need ``--allow-research``.

The default ``--chunk-days 31`` fetches a month per request round; a day for one zone is one
request, so a decade for all zones is a long run (the API allows about 400 requests a minute).
Revisions after a window is written are not re-fetched.

Example::

    python scripts/entsoe_backfill.py --start 2023-01-01 --end 2024-01-01 \\
        --datasets load_forecast_da,flows --zones DE_LU,FR,GB --partial-ok
"""

from __future__ import annotations

import argparse
import sys

from loguru import logger

from planetary_datasets.providers.entsoe import (
    DATASETS,
    ZONE_CODES,
    EntsoeProvider,
    read_api_key,
)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--start", required=True, help="first day (UTC), YYYY-MM-DD")
    ap.add_argument("--end", required=True, help="end, exclusive (UTC), YYYY-MM-DD")
    ap.add_argument("--zones", default="all", help="comma-separated zone codes, or 'all'")
    ap.add_argument("--datasets", default="all", help=f"comma-separated of {sorted(DATASETS)}")
    ap.add_argument(
        "--chunk-days",
        type=int,
        default=None,
        help="days fetched per request round; default 365 (60 for generation_actual, "
        "which is large)",
    )
    ap.add_argument("--workers", type=int, default=12, help="concurrent requests")
    ap.add_argument("--oldest-first", action="store_true", help="default is newest first")
    ap.add_argument(
        "--partial-ok",
        action="store_true",
        help="allow --zones: a day written for some zones is never refilled for the rest",
    )
    ap.add_argument(
        "--allow-research", action="store_true", help="include research opt-in datasets"
    )
    args = ap.parse_args(argv)

    datasets = sorted(DATASETS) if args.datasets == "all" else args.datasets.split(",")
    unknown = [d for d in datasets if d not in DATASETS]
    zones = None if args.zones == "all" else args.zones.split(",")
    unknown_z = [z for z in (zones or []) if z not in ZONE_CODES]
    if unknown or unknown_z:
        ap.error(f"unknown datasets {unknown} or zones {unknown_z}")
    if zones and not args.partial_ok:
        ap.error("--zones writes days that are never refilled for other zones; add --partial-ok")
    if args.datasets == "all" and not args.allow_research:
        datasets = [d for d in datasets if DATASETS[d].open_reuse]
        logger.info(f"no --allow-research: only {datasets}")

    read_api_key()  # refuse before any work if there is no token
    failed = skipped = 0
    for name in datasets:
        provider = EntsoeProvider(
            name,
            allow_research=args.allow_research,
            chunk_days=args.chunk_days or (60 if name == "generation_actual" else 365),
            zones=zones,
            workers=args.workers,
        )
        due = provider.partitions(args.start, args.end)
        todo = provider.missing_timesteps(due)
        logger.info(f"{provider.name}: {len(todo)} of {len(due)} windows to write")
        order = list(todo) if args.oldest_first else list(reversed(todo))
        for attempt in range(3):  # a failed window (an outage, say) gets two more passes
            retry = []
            for it in order:
                try:
                    if not provider.run_partition(it, check_present=False):
                        skipped += 1
                        logger.warning(f"{provider.name}: {it} not written (empty or incomplete)")
                except Exception as exc:  # noqa: BLE001 - one bad window must not stop the backfill
                    retry.append(it)
                    logger.error(f"{provider.name}: {it} failed: {type(exc).__name__}: {exc}")
            order = retry
            if not order:
                break
        failed += len(order)
    if skipped:
        logger.warning(f"{skipped} windows were not written; rerun later to retry them")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
