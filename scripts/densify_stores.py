"""Sort the append axis of stores and put every array on all of it (C9), one new commit each.

    python scripts/densify_stores.py [--apply] [--dim DIM] PREFIX [PREFIX ...]

PREFIX is ``dmi/amps_d1`` or ``bkr/dmi/amps_d1.icechunk``. Without ``--apply`` the work is
done in an uncommitted session and only a summary is printed. With it, each store gets one new
commit (:func:`planetary_datasets.common.densify.densify_append_axis`; nothing is deleted and
the snapshot it corrects stays in the history), then a readback: no axis problems remain, the
axis is ascending, and sampled rows of every array equal the row they came from in the old
snapshot. A store whose axis holds duplicated values is reported and left alone, because
dropping a duplicate is only safe once the copies are known to be identical.
"""

from __future__ import annotations

import argparse
import sys

import numpy as np
import zarr

from planetary_datasets.common.densify import (
    DenseLayoutError,
    _axis_values,
    axis_problems,
    densify_append_axis,
)
from planetary_datasets.common.store import _axis_arrays
from planetary_datasets.config import get_config

CANDIDATE_DIMS = ("init_time", "time", "valid_time")
SAMPLES_PER_ARRAY = 6


def pick_dim(group: zarr.Group) -> str | None:
    """The first candidate append axis that is not ascending, or None."""
    for name in CANDIDATE_DIMS:
        if name in group and group[name].ndim == 1:
            values = _axis_values(group, name)
            if not values.is_monotonic_increasing:
                return name
    return None


def spot_check(repo, before_snapshot: str, dim: str, after_snapshot: str) -> list[str]:
    """Rows of the new snapshot against the old rows they were moved from."""
    old = zarr.open_group(repo.readonly_session(snapshot_id=before_snapshot).store, mode="r")
    new = zarr.open_group(repo.readonly_session(snapshot_id=after_snapshot).store, mode="r")
    old_axis = _axis_values(old, dim)
    new_axis = _axis_values(new, dim)
    forward = new_axis.get_indexer(old_axis)
    total = len(new_axis)
    rng = np.random.default_rng(0)
    problems = []
    for path, array, position in _axis_arrays(old, dim):
        length = array.shape[position]
        first = total - length
        for src in sorted(set(rng.integers(0, length, SAMPLES_PER_ARRAY).tolist())):
            dst = int(forward[first + src])
            index = [slice(None)] * array.ndim
            index[position] = src
            a = np.asarray(array[tuple(index)])
            index[position] = dst
            b = np.asarray(new[path][tuple(index)])
            same = (
                np.array_equal(a, b, equal_nan=True)
                if a.dtype.kind in "fc"
                else np.array_equal(a, b)
            )
            if not same:
                problems.append(f"{path}: old row {src} differs from new row {dst}")
    return problems


def main() -> int:
    """Dry-run or apply the densify to each store given."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("prefixes", nargs="+")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--dim", help="append axis (default: first unsorted of init_time, time)")
    args = parser.parse_args()
    failed = 0
    for given in args.prefixes:
        key = given.removeprefix("bkr/").removesuffix(".icechunk")
        repo = get_config().icechunk_repo(f"bkr/{key}.icechunk")
        group = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
        dim = args.dim or pick_dim(group)
        if dim is None:
            print(f"{key}: no unsorted axis, nothing to do", flush=True)
            continue
        problems = axis_problems(repo, dim)
        if any("duplicated" in p for p in problems):
            print(f"{key}: SKIPPED, {problems}; resolve duplicates first", flush=True)
            failed += 1
            continue
        try:
            _, summary = densify_append_axis(repo, dim, commit=args.apply)
        except DenseLayoutError as err:
            print(f"{key}: REFUSED {err}", flush=True)
            failed += 1
            continue
        line = f"{key}: dim {dim} before {problems} summary {summary}"
        if not args.apply:
            print(f"{line} (dry run)", flush=True)
            continue
        tip = repo.lookup_branch("main")
        left = axis_problems(repo, dim)
        left += spot_check(repo, summary["snapshot"], dim, tip)
        print(f"{line} tip {tip} readback {left or 'OK'}", flush=True)
        failed += bool(left)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
