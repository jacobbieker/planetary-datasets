"""Repair bkr/ifs/hres_analysis: reversed level slabs, then the time axis, then a missing day.

Run from merged main, nothing else writing the store. Every step is a new commit recorded in
the root ``revisions`` attribute; nothing is deleted.

    python scripts/repair_hres_analysis.py plan                  # read-only, anonymous
    python scripts/repair_hres_analysis.py flips --start 15700   # --apply to commit
    python scripts/repair_hres_analysis.py sort                  # --apply to commit
    python scripts/repair_hres_analysis.py fill --day 2017-06-27 # --apply to commit

Level flips come first: they are addressed by write position, which the sort changes.
Writing uses the configured credentials (``AWS_PROFILE=default``); ``plan`` is anonymous.
"""

from __future__ import annotations

import argparse

import icechunk
import pandas as pd
import zarr
from loguru import logger

from planetary_datasets.common import hres_repair as repair
from planetary_datasets.common.densify import axis_problems
from planetary_datasets.providers.ifs import IFSAnalysisProvider

GRID_START = "2016-01-01"


def anonymous_repo() -> icechunk.Repository:
    """The public store, read-only."""
    storage = icechunk.s3_storage(
        bucket="us-west-2.opendata.source.coop",
        prefix="bkr/ifs/hres_analysis.icechunk",
        region="us-west-2",
        anonymous=True,
    )
    return icechunk.Repository.open(storage)


def _not_negative(text: str) -> int:
    """An argparse type for a non-negative integer."""
    value = int(text)
    if value < 0:
        raise argparse.ArgumentTypeError(f"must not be negative, got {value}")
    return value


def main() -> None:
    """Run one repair step."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("step", choices=["plan", "flips", "sort", "fill"])
    parser.add_argument("--apply", action="store_true", help="commit (default is a dry run)")
    parser.add_argument("--start", type=int, default=15700, help="first write position to scan")
    parser.add_argument("--day", default="2017-06-27", help="day to fill (fill step)")
    parser.add_argument("--stride", type=int, default=50, help="sample every Nth slab")
    parser.add_argument("--offset", type=int, default=0, help="first sampled slab below the tail")
    parser.add_argument(
        "--first", type=int, default=None, help="flips: skip the search, start at this slab"
    )
    parser.add_argument(
        "--retries", type=_not_negative, default=3, help="retries on storage errors"
    )
    parser.add_argument(
        "--verify", type=int, default=None, help="flips: only read back this committed slab"
    )
    parser.add_argument("--workers", type=int, default=3, help="variables flipped at once")
    parser.add_argument("--blosc-threads", type=int, default=None, help="threads per encode")
    parser.add_argument("--memory-gb", type=float, default=4.0, help="slab data in flight (GB)")
    args = parser.parse_args()

    writing = args.apply and args.step != "plan"
    provider = IFSAnalysisProvider()
    repo = provider.get_icechunk_repo() if writing or args.step == "fill" else anonymous_repo()
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")

    if args.step == "plan":
        boundary, flipped = repair.find_flipped(group, args.start, args.stride, args.offset)
        logger.info(
            f"flipped tail from {boundary}; {len(flipped)} flipped slab(s) found; sampled every "
            f"{args.stride}th from {args.offset}, every slab from the tail on"
        )
        old = repair._axis_values(group, "time")
        plan = repair.plan_time_axis(old, pd.date_range(GRID_START, old.max(), freq="6h"))
        logger.info(f"duplicates {plan['dropped']}, missing {list(plan['missing'])}")
        logger.info(f"duplicates differ in {repair.duplicates_identical(group, plan['dropped'])}")
    elif args.step == "flips":
        total = group[repair.HEIGHT_VARIABLE].shape[0]
        if args.verify is not None:
            commit = repair.verify_committed(repo, args.verify)
            logger.info(f"slab {args.verify} reads back from commit {commit}")
            return
        if args.first is not None:
            try:
                boundary, positions = args.first, repair.slabs_from(group, args.first)
            except repair.RepairError as error:
                raise SystemExit(str(error)) from error
        else:
            boundary, positions = repair.find_flipped(group, args.start, args.stride, args.offset)
        if not positions:
            raise SystemExit("no flipped slab found: nothing to do")
        logger.info(f"{len(positions)} flipped slab(s); the tail starts at {boundary}")
        done = repair.flip_slabs(
            repo,
            positions,
            commit=args.apply,
            on_slab=lambda i, _: logger.info(f"slab {i} done"),
            workers=args.workers,
            blosc_threads=args.blosc_threads,
            memory_budget=int(args.memory_gb * 2**30),
            retries=args.retries,
        )
        logger.info(f"{len(done)} slab(s) {'corrected' if args.apply else 'would be corrected'}")
    elif args.step == "sort":
        _, summary = repair.sort_to_grid(
            repo, grid_start=GRID_START, flip_stride=args.stride,
            flip_offset=args.offset, commit=args.apply
        )
        logger.info(f"{summary}  (flip scan: {summary['flip_scan']})")
        if args.apply:
            logger.info(f"axis problems after: {axis_problems(repo)}")
    else:
        day = pd.Timestamp(args.day)
        files = provider.fetch(day)
        if not files:
            raise SystemExit(f"{args.day} is not in the archive: record it as absent")
        named = provider.prepare_names(provider.process(files, day), repo)
        dataset = provider.prepare_for_write(named)
        if args.apply:
            logger.info(f"filled {repair.fill_slots(repo, dataset)} step(s)")
        else:
            logger.info(f"dry run: {dataset.sizes['time']} step(s) built, nothing written")


if __name__ == "__main__":
    main()
