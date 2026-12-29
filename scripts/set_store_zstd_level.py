"""Lower the zstd level a store's later appends compress with.

Stores created with the default level 9 keep it for every append, and on the large swath
stores (VIIRS M-band, METimage) that level is where nearly all of a backfill's time goes.
This rewrites only array metadata, in one commit; chunks already written are untouched and
read back exactly as before.

Stop the store's writer first (one writer per store). A writer that races it fails its
commit and redoes the partition, so nothing is lost, but the work is wasted.

Usage: python scripts/set_store_zstd_level.py <store prefix> [--group G] [--clevel 7]
       [--dry-run]
"""

from __future__ import annotations

import argparse

from loguru import logger

from planetary_datasets.common.store import set_zstd_level
from planetary_datasets.config import get_config


def main() -> None:
    """Parse the arguments and change (or, with --dry-run, list) the arrays."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("store", help="store prefix, e.g. bkr/polar/jpss.icechunk")
    parser.add_argument("--group", default=None, help="only the arrays under this group")
    parser.add_argument("--clevel", type=int, default=7, help="Blosc level, 1-9 (default 7)")
    parser.add_argument("--dry-run", action="store_true", help="list the arrays; write nothing")
    args = parser.parse_args()
    repo = get_config().icechunk_repo(args.store)
    changed = set_zstd_level(repo, args.clevel, group=args.group, dry_run=args.dry_run)
    verb = "would change" if args.dry_run else "changed"
    logger.info(f"{args.store}: {verb} {len(changed)} array(s) to zstd level {args.clevel}")
    for path in changed:
        logger.debug(f"  {path}")


if __name__ == "__main__":
    main()
