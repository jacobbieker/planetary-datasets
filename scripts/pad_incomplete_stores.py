"""Pad the arrays a partial append left short, and flag the missing steps.

    python scripts/pad_incomplete_stores.py [--apply] [--dir ROOT] [--append-dim DIM]
        [--sentinel-fill] PREFIX ...

Without ``--apply`` every store gets a dry run: the plan is printed and nothing is written or
staged. With it, each store gets one new commit (see
:mod:`planetary_datasets.common.pad_incomplete`) and a readback that does not use the plan's
row positions: no axis problem is left, ``complete`` flags the planned steps, every row that
moved equals the same row of the corrected snapshot, and every other position holds no chunk.
``--dir`` runs against a local copy of the store metadata without chunks (``ROOT/PREFIX``),
where values cannot be read: positions and fill are still checked. ``--sentinel-fill`` lets a
short integer array whose fill real data can take (an integer time with fill 0) switch to a
fill its data does not hold, with a matching ``_FillValue``, so the padded steps are masked;
without it such an array is refused. String arrays are padded with their empty-string fill.
"""

from __future__ import annotations

import argparse
import sys

import icechunk
import zarr

from planetary_datasets.common.densify import axis_problems
from planetary_datasets.common.pad_incomplete import (
    COMPLETE,
    PadError,
    check_padding,
    pad_incomplete_axis,
)
from planetary_datasets.config import StoreMissing, get_config


def readback(
    repo: icechunk.Repository,
    summary: dict,
    append_dim: str = "time",
    values: bool = True,
    branch: str = "main",
) -> list[str]:
    """Everything that does not match the plan after the commit, empty if the store is sound.

    Duplicated or unsorted values on the axis are printed, not counted: padding never touches
    the axis array, so they were there before (and are the reorder tool's job).
    """
    problems = []
    for problem in axis_problems(repo, append_dim, branch):
        if "differ from" in problem:
            problems.append(problem)
        else:
            print(f"  note, not changed by padding: {problem}", flush=True)
    tip = repo.readonly_session(snapshot_id=summary["snapshot_after"]).store
    before = zarr.open_group(
        repo.readonly_session(snapshot_id=summary["snapshot"]).store, mode="r", zarr_format=3
    )
    flag = zarr.open_group(tip, mode="r", zarr_format=3)[COMPLETE][:]
    if int((~flag).sum()) != summary["incomplete"]:
        flagged = int((~flag).sum())
        problems.append(f"complete flags {flagged} step(s), plan {summary['incomplete']}")
    return problems + check_padding(tip, before, summary, append_dim, values)


def main() -> int:
    """Dry-run or apply the repair to each store given."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("prefixes", nargs="+")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--dir", help="root of local store copies")
    parser.add_argument("--append-dim", default="time")
    parser.add_argument("--branch", default="main")
    parser.add_argument("--sentinel-fill", action="store_true")
    args = parser.parse_args()
    failed = 0
    for prefix in args.prefixes:
        if args.dir:
            repo = icechunk.Repository.open(
                icechunk.local_filesystem_storage(f"{args.dir}/{prefix}")
            )
        else:
            try:
                repo = get_config().icechunk_repo_existing(prefix)
            except StoreMissing as err:
                print(f"{prefix}: REFUSED, {err}", flush=True)
                failed += 1
                continue
        try:
            _, summary = pad_incomplete_axis(
                repo,
                args.append_dim,
                commit=args.apply,
                branch=args.branch,
                values=not args.dir,
                sentinel=args.sentinel_fill,
            )
        except PadError as err:
            print(f"{prefix}: REFUSED, {err}", flush=True)
            failed += 1
            continue
        brief = {k: v for k, v in summary.items() if k not in ("rows", "materialized")}
        print(f"{prefix}: {'applied' if args.apply else 'dry run'} {brief}", flush=True)
        if args.apply and summary["padded"]:
            problems = readback(repo, summary, args.append_dim, not args.dir, args.branch)
            print(f"{prefix}: readback {'OK' if not problems else problems}", flush=True)
            print(f"{prefix}: tip {summary['snapshot_after']}", flush=True)
            failed += bool(problems)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
