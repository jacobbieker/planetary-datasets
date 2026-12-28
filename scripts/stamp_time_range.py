"""Write the ``time_range`` marker onto a finished point store and read it back.

Run once per store, only after its backfill has finished (never while a writer is running):
the marker is metadata on the append coordinate, committed as one extra snapshot, so the
store stays append-only. It records the first and last stored time and the coordinate's row
count, which ``stored_windows`` uses to skip windows outside the range.

Also checks that time is ascending (``--allow-unsorted`` for stores that are not) and reports
the number of unique times, then re-reads the marker and compares it with the coordinate.

Usage: python scripts/stamp_time_range.py <provider module>:<Class> [--dry-run]
"""

from __future__ import annotations

import argparse
import importlib
import json

import numpy as np
import zarr
from loguru import logger

from planetary_datasets.providers.observations._points import (
    COORD_SCAN_BLOCK,
    MARKER_KEY,
    _decode_block,
)


def read_time(array) -> np.ndarray:
    """The whole time coordinate as ``datetime64[ns]``, read in blocks."""
    attrs = dict(array.attrs)
    return np.concatenate(
        [
            _decode_block(np.asarray(array[o : o + COORD_SCAN_BLOCK]), attrs)
            for o in range(0, int(array.shape[0]), COORD_SCAN_BLOCK)
        ]
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("provider", help="module:Class of the point provider")
    parser.add_argument("--dry-run", action="store_true", help="check only; write nothing")
    parser.add_argument("--allow-unsorted", action="store_true")
    args = parser.parse_args()
    module, name = args.provider.rsplit(":", 1)
    provider = getattr(importlib.import_module(module), name)()
    repo = provider.get_icechunk_repo()
    dim = provider.append_dim
    try:
        array = zarr.open_group(repo.readonly_session("main").store, mode="r")[dim]
    except (KeyError, zarr.errors.GroupNotFoundError):
        logger.info(f"{provider.name}: store is empty, nothing to stamp")
        return
    rows = int(array.shape[0])
    times = read_time(array) if rows else np.array([], "datetime64[ns]")
    times = times[~np.isnat(times)]
    if times.size == 0:
        logger.info(f"{provider.name}: no stored times, nothing to stamp")
        return
    ascending = bool((np.diff(times.astype("int64")) >= 0).all())
    logger.info(
        f"{provider.name}: {rows} rows, {times[0]} .. {times[-1]}, "
        f"ascending={ascending}, unique times={np.unique(times).size}"
    )
    if not ascending and not args.allow_unsorted:
        raise SystemExit("time is not ascending; refusing to stamp (use --allow-unsorted)")
    marker = {"first": str(times.min()), "last": str(times.max()), "rows": rows}
    if args.dry_run:
        logger.info(f"would write {marker}")
        return
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+")[dim].attrs[MARKER_KEY] = json.dumps(marker)
    session.commit(f"time_range marker: {marker['rows']} rows")
    check = zarr.open_group(repo.readonly_session("main").store, mode="r")[dim]
    stored = json.loads(check.attrs[MARKER_KEY])
    ok = stored == marker and stored["rows"] == int(check.shape[0])
    logger.info(f"readback marker {stored}: {'match' if ok else 'MISMATCH'}")
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
