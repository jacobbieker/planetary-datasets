"""Move a point store's rows off an indexed ``time`` dimension onto unindexed ``observation``.

xarray builds a pandas index from every dimension coordinate when it opens a store, about
32 bytes a row: a store of a billion rows along ``time`` needs 30 GB just to open. After
this, ``time`` is an ordinary coordinate on ``observation`` and opening reads metadata
only (see :mod:`planetary_datasets.common.row_dim`).

Only array metadata is rewritten, in one commit per store: each array's
``dimension_names``, and ``time`` added to its ``coordinates`` attribute. Before the commit
every changed array's shape, chunks, dtype and first and last values are compared with the
base snapshot; after it, the commit's diff must hold no chunk change. Then the store is
opened with xarray, which must find no index on ``observation``.

Stop the store's writer first (one writer per store), and deploy writer code that appends
along the stored row dimension before restarting it. The commit is not rebased, so a writer
committing meanwhile makes this fail instead of racing it.

Usage: python scripts/unindex_store_rows.py PREFIX [PREFIX ...] [--apply]
       [--old time] [--new observation]
"""

from __future__ import annotations

import argparse
import sys
import time

import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.common.row_dim import ROW_DIM, MigrationError, migrate
from planetary_datasets.config import get_config


def open_check(repo, new: str) -> str:
    """Open the store's main branch with xarray; fail if ``new`` is indexed anywhere."""
    store = repo.readonly_session("main").store
    root = zarr.open_group(store, mode="r")
    started = time.monotonic()
    if any(True for _ in root.groups()):
        nodes = [
            node.to_dataset(inherit=False)
            for node in xr.open_datatree(store, engine="zarr", consolidated=False).subtree
        ]
    else:
        nodes = [xr.open_zarr(store, consolidated=False)]
    indexed = [i for ds in nodes for i in ds.indexes if i == "time" or new in ds[i].dims]
    if indexed:
        raise MigrationError(f"still indexed after migration: {indexed}")
    sizes = {k: v for ds in nodes for k, v in ds.sizes.items() if k == new}
    return f"opens in {time.monotonic() - started:.1f} s, {new} {sizes.get(new)}"


def main() -> int:
    """Migrate (or, without --apply, plan) each store; non-zero exit if any failed."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("prefixes", nargs="+", help="store prefixes, e.g. bkr/obs/loon.icechunk")
    parser.add_argument("--apply", action="store_true", help="commit; default is a dry run")
    parser.add_argument("--old", default="time", help="indexed row dimension (default time)")
    parser.add_argument("--new", default=ROW_DIM, help=f"row dimension (default {ROW_DIM})")
    args = parser.parse_args()
    config = get_config()
    failed = 0
    for prefix in args.prefixes:
        try:
            repo = config.icechunk_repo_existing(prefix)
            result = migrate(repo, args.old, args.new, dry_run=not args.apply)
        except (MigrationError, ValueError) as exc:
            logger.error(f"{prefix}: {exc}")
            failed += 1
            continue
        plan = result.plan
        if not plan.paths:
            logger.info(f"{prefix}: nothing to do (already on {args.new}: {plan.already})")
            continue
        if not args.apply:
            logger.info(
                f"{prefix}: would move {len(plan.dims)} array(s) onto {args.new!r} and add "
                f"the coordinate to {len(plan.coordinates)} (base {result.base})"
            )
            continue
        logger.info(f"{prefix}: committed {result.snapshot} on base {result.base}")
        try:
            logger.info(f"{prefix}: {open_check(repo, args.new)}")
        except MigrationError as exc:
            logger.error(f"{prefix}: {exc}")
            failed += 1
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
