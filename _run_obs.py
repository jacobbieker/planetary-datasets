"""Backfill one observation source over a range of partitions, then exit.

    python _run_obs.py MODULE CLASS START FREQ SETTLE_HOURS [JSON_KWARGS] [--end END]
        [--kw KEY=VALUE ...]

MODULE is a module of ``planetary_datasets.providers.observations`` and CLASS a provider in
it. The range runs from START to END, or to the present less SETTLE_HOURS; FREQ ``once``
writes the single partition START. Partitions already in the store are skipped, so a rerun
resumes where the last one stopped.

Run from the repository root so ``planetary_datasets`` resolves here rather than to an
editable install elsewhere.
"""

import argparse
import importlib
import json

import pandas as pd
from loguru import logger

from planetary_datasets.config import get_config


def main() -> None:
    """Run one observation provider over its partition range."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("module")
    parser.add_argument("cls")
    parser.add_argument("start")
    parser.add_argument("freq")
    parser.add_argument("settle_hours", type=float)
    parser.add_argument("kwargs", nargs="?", default="{}")
    parser.add_argument("--end")
    parser.add_argument("--kw", action="append", default=[], help="KEY=VALUE constructor argument")
    args = parser.parse_args()

    module = importlib.import_module(f"planetary_datasets.providers.observations.{args.module}")
    provider = getattr(module, args.cls)(
        config=get_config(),
        **json.loads(args.kwargs),
        **dict(kv.split("=", 1) for kv in args.kw),
    )
    if args.freq == "once":
        stamps = pd.DatetimeIndex([pd.Timestamp(args.start)])
    else:
        end = (
            pd.Timestamp(args.end)
            if args.end
            else pd.Timestamp.now(tz="UTC").tz_localize(None)
            - pd.Timedelta(hours=args.settle_hours)
        )
        stamps = pd.date_range(args.start, end, freq=args.freq)
    logger.info(
        f"{args.module}.{args.cls}: {len(stamps)} partition(s) "
        f"{stamps[:1].tolist()}..{stamps[-1:].tolist()}"
    )
    written = provider.run_range(stamps)
    logger.info(f"{args.module}.{args.cls}: done, {written} partition(s) written")


# Process pools (forkserver/spawn) re-import this file in each worker.
if __name__ == "__main__":
    main()
