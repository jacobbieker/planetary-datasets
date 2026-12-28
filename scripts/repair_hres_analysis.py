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


def grid_to(repo: icechunk.Repository) -> pd.DatetimeIndex:
    """The dense 6-hourly grid from 2016-01-01 to the store's latest time."""
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    last = repair._axis_values(group, "time").max()
    return pd.date_range(GRID_START, last, freq="6h")


def main() -> None:
    """Run one repair step."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("step", choices=["plan", "flips", "sort", "fill"])
    parser.add_argument("--apply", action="store_true", help="commit (default is a dry run)")
    parser.add_argument("--start", type=int, default=15700, help="first write position to scan")
    parser.add_argument("--day", default="2017-06-27", help="day to fill (fill step)")
    args = parser.parse_args()

    writing = args.apply and args.step != "plan"
    provider = IFSAnalysisProvider()
    repo = provider.get_icechunk_repo() if writing or args.step == "fill" else anonymous_repo()
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")

    if args.step == "plan":
        boundary = repair.find_flip_boundary(group, args.start, group["time"].shape[0] - 1)
        flipped = repair.flipped_positions(group, boundary)
        logger.info(f"first flipped position {boundary}; {len(flipped)} flipped from there")
        plan = repair.plan_time_axis(repair._axis_values(group, "time"), grid_to(repo))
        logger.info(f"duplicates {plan['dropped']}, missing {list(plan['missing'])}")
        logger.info(f"duplicates differ in {repair.duplicates_identical(group, plan['dropped'])}")
    elif args.step == "flips":
        boundary = repair.find_flip_boundary(group, args.start, group["time"].shape[0] - 1)
        positions = repair.flipped_positions(group, boundary)
        logger.info(f"{len(positions)} flipped slab(s) from position {boundary}")
        done = repair.flip_slabs(
            repo, positions, commit=args.apply, on_slab=lambda i, _: logger.info(f"slab {i} done")
        )
        logger.info(f"{len(done)} slab(s) {'corrected' if args.apply else 'would be corrected'}")
    elif args.step == "sort":
        _, summary = repair.sort_to_grid(repo, grid_to(repo), commit=args.apply)
        logger.info(f"{summary}")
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
