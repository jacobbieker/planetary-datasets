"""Pad the arrays a partial append left short, and flag the missing steps.

    python scripts/pad_incomplete_stores.py [--apply] [--dir ROOT] [--append-dim DIM] PREFIX ...

Without ``--apply`` every store gets a dry run: the plan is printed and nothing is written.
With it, each store gets one new commit (see
:mod:`planetary_datasets.common.pad_incomplete`) and a readback: no axis problem is left, the
``complete`` flag matches the plan, and rows sampled from the corrected snapshot read back
identical at the steps the history places them. ``--dir`` runs against a local copy of the
store metadata without chunks (``ROOT/PREFIX``), which cannot read values back.
"""

from __future__ import annotations

import argparse
import sys

import icechunk
import numpy as np
import zarr

from planetary_datasets.common.densify import axis_problems
from planetary_datasets.common.pad_incomplete import (
    COMPLETE,
    _History,
    locate_rows,
    pad_incomplete_axis,
)
from planetary_datasets.common.store import _axis_arrays
from planetary_datasets.config import get_config

SAMPLE_ROWS = 3


def readback(
    repo: icechunk.Repository, summary: dict, append_dim: str = "time", values: bool = True
) -> list[str]:
    """Everything that does not match the plan after the commit, empty if the store is sound."""
    problems = axis_problems(repo, append_dim)
    tip = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    before = zarr.open_group(
        repo.readonly_session(snapshot_id=summary["snapshot"]).store, mode="r", zarr_format=3
    )
    flag = tip[COMPLETE][:]
    if int((~flag).sum()) != summary["incomplete"]:
        flagged = int((~flag).sum())
        problems.append(f"complete flags {flagged} step(s), plan {summary['incomplete']}")
    history = _History(repo, "main", append_dim)
    arrays = {p: ax for p, _, ax in _axis_arrays(tip, append_dim)}
    for path in summary["short"] if values else []:
        rows = locate_rows(history, path, arrays[path])
        for src in sorted({0, len(rows) // 2, len(rows) - 1})[:SAMPLE_ROWS]:
            index = [slice(None)] * tip[path].ndim
            index[arrays[path]] = src
            old = before[path][tuple(index)]
            index[arrays[path]] = rows[src]
            new = tip[path][tuple(index)]
            if not np.array_equal(old, new, equal_nan=True):
                problems.append(f"{path}: row {src} differs at step {rows[src]}")
    return problems


def main() -> int:
    """Dry-run or apply the repair to each store given."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("prefixes", nargs="+")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--dir", help="root of local store copies")
    parser.add_argument("--append-dim", default="time")
    args = parser.parse_args()
    failed = 0
    for prefix in args.prefixes:
        if args.dir:
            storage = icechunk.local_filesystem_storage(f"{args.dir}/{prefix}")
            repo = icechunk.Repository.open(storage)
        else:
            repo = get_config().icechunk_repo(prefix)
        _, summary = pad_incomplete_axis(repo, args.append_dim, commit=args.apply)
        print(f"{prefix}: {'applied' if args.apply else 'dry run'} {summary}", flush=True)
        if args.apply and summary["padded"]:
            problems = readback(repo, summary, args.append_dim, values=not args.dir)
            tip = repo.lookup_branch("main")
            print(f"{prefix}: readback {'OK' if not problems else problems} tip {tip}", flush=True)
            failed += bool(problems)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
