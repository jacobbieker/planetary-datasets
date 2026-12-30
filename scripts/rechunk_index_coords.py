"""Rewrite a store's one-value-per-chunk index coordinates into large chunks.

    python scripts/rechunk_index_coords.py [--apply] [--group G ...] [--chunk N] PREFIX ...

Without ``--apply`` the plan is printed and nothing is written. With it, each store gets one
commit (see :mod:`planetary_datasets.common.index_coords`), then an independent readback
compares every rewritten coordinate with the snapshot before it. ``--group`` limits the
rewrite to coordinates under those groups (for a store whose groups have different writers:
pause only the writers of the groups named, and add ``--rebase`` so the commit rebases past
the other groups' writers). Run only while nothing writes to those groups.
"""

from __future__ import annotations

import argparse
import sys

import zarr

from planetary_datasets.common.index_coords import (
    INDEX_COORD_CHUNK,
    IndexCoordError,
    check_rewrite,
    index_coords,
    rechunk_index_coords,
)
from planetary_datasets.config import StoreMissing, get_config


def main() -> int:
    """Dry-run or apply the rewrite to each store given."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("prefixes", nargs="+")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--group", action="append", default=[])
    parser.add_argument("--chunk", type=int, default=INDEX_COORD_CHUNK)
    parser.add_argument("--rebase", action="store_true", help="rebase past commits to other groups")
    args = parser.parse_args()
    failed = 0
    for prefix in args.prefixes:
        try:
            repo = get_config().icechunk_repo_existing(prefix)
        except StoreMissing as err:
            print(f"{prefix}: REFUSED, {err}", flush=True)
            failed += 1
            continue
        root = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
        paths = [
            p
            for p in index_coords(root, args.chunk)
            if not args.group or any(p.startswith(f"{g.strip('/')}/") for g in args.group)
        ]
        try:
            summary = rechunk_index_coords(
                repo, paths=paths, chunk=args.chunk, commit=args.apply, rebase=args.rebase
            )
        except IndexCoordError as err:
            print(f"{prefix}: REFUSED, {err}", flush=True)
            failed += 1
            continue
        print(
            f"{prefix}: {'applied' if args.apply else 'dry run'} {len(paths)} coordinate(s), "
            f"{summary['chunks_before']} -> {summary['chunks_after']} chunks, from "
            f"{summary['snapshot']}",
            flush=True,
        )
        if args.apply and paths:
            old = zarr.open_group(
                repo.readonly_session(snapshot_id=summary["snapshot"]).store, mode="r"
            )
            new = zarr.open_group(
                repo.readonly_session(snapshot_id=summary["snapshot_after"]).store, mode="r"
            )
            problems = [
                f"{p}: {q}" for p in paths for q in check_rewrite(old[p], new[p], args.chunk)
            ]
            print(f"{prefix}: readback {'OK' if not problems else problems[:5]}", flush=True)
            print(f"{prefix}: tip {summary['snapshot_after']}", flush=True)
            failed += bool(problems)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
