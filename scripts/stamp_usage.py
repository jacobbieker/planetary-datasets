"""Write a ``usage`` root attribute that tells a reader how to open a store.

    python scripts/stamp_usage.py [--apply] (--preset NAME | --text TEXT) PREFIX ...

Presets:

``chunks-none``
    For stores whose largest array has so many native chunks that xarray's default open
    (one dask task per chunk) runs out of memory on the first compute: the GOES RadF stores
    hold about 1e8 chunks per array. The text names the array and its chunk count.
``one-group``
    For stores with one group per source file (``<year>/<month>/<orbit>/...``), where
    opening the whole tree loads every group. The text names an example group.
``per-group-coords``
    For grouped stores whose index coordinates are stored one value per chunk, so an open
    of the whole tree reads them value by value. The text gives the number of such reads.

Without ``--apply`` the text is printed and nothing is written. With it, each store gets one
attribute-only commit (:func:`planetary_datasets.common.store.record_revision`). Run it only
while nothing is writing to the store.
"""

from __future__ import annotations

import argparse
import math
import sys

import zarr

from planetary_datasets.common.store import record_revision
from planetary_datasets.config import StoreMissing, get_config

PRESETS = ("chunks-none", "one-group", "per-group-coords")


def _arrays(group: zarr.Group) -> list[tuple[str, zarr.Array]]:
    return [(k, v) for k, v in group.members(max_depth=None) if isinstance(v, zarr.Array)]


def _chunk_count(array: zarr.Array) -> int:
    return math.prod(math.ceil(n / c) for n, c in zip(array.shape, array.chunks))


def chunks_none_text(group: zarr.Group) -> str:
    """How to open a store whose largest array has too many native chunks for dask."""
    path, array = max(_arrays(group), key=lambda kv: _chunk_count(kv[1]))
    dims = list(array.metadata.dimension_names or ())
    first = dims[0] if dims else "time"
    chunks = ", ".join([f"'{first}': 1", *(f"'{d}': -1" for d in dims[1:])])
    return (
        "Open with xr.open_zarr(store, consolidated=False, chunks=None) for lazy reads "
        f"without dask, or chunks={{{chunks}}} for dask with one {first} step per task. "
        f"The default (one dask task per native chunk, {array.chunks}) is "
        f"{_chunk_count(array):,} tasks for {path} and runs out of memory on the first "
        "compute."
    )


def one_group_text(group: zarr.Group, depth: int = 3) -> str:
    """How to open a store with one group per source file, ``depth`` levels down.

    Walks group names only (no arrays), so a store with tens of thousands of files is listed
    in seconds.
    """
    level = [("", group)]
    for _ in range(depth):
        level = [
            (f"{path}/{name}".lstrip("/"), child)
            for path, node in level
            for name, child in sorted(node.groups(), key=lambda kv: kv[0])
        ]
    example = level[0][0] if level else ""
    return (
        f"One group per source file ({len(level):,} files). Open one file's tree with "
        f"xr.open_datatree(store, engine='zarr', group='{example}', consolidated=False, "
        "chunks=None); opening the whole tree loads every group and needs many GB."
    )


def per_group_coords_text(group: zarr.Group) -> str:
    """How to open a grouped store whose index coordinates are one value per chunk."""
    reads = 0
    example = ""
    for path, array in sorted(_arrays(group), key=lambda kv: kv[0]):
        name = path.rpartition("/")[2]
        dims = tuple(array.metadata.dimension_names or ())
        if array.ndim == 1 and dims == (name,) and array.chunks[0] == 1:
            reads += array.shape[0]
            example = example or path.rpartition("/")[0]
    return (
        f"Index coordinates are stored one value per chunk ({reads:,} small reads to open "
        "every group). Open one group with xr.open_dataset(store, engine='zarr', "
        f"group='{example}', consolidated=False, chunks=None), or raise zarr's concurrency "
        "first: zarr.config.set({'async.concurrency': 128})."
    )


TEXTS = {
    "chunks-none": chunks_none_text,
    "one-group": one_group_text,
    "per-group-coords": per_group_coords_text,
}


def main() -> int:
    """Print or commit the usage text for each store given."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("prefixes", nargs="+")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--preset", choices=PRESETS)
    source.add_argument("--text")
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    failed = 0
    for prefix in args.prefixes:
        try:
            repo = get_config().icechunk_repo_existing(prefix)
        except StoreMissing as err:
            print(f"{prefix}: REFUSED, {err}", flush=True)
            failed += 1
            continue
        group = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
        text = args.text or TEXTS[args.preset](group)
        if group.attrs.get("usage") == text:
            print(f"{prefix}: usage already set", flush=True)
            continue
        print(f"{prefix}: usage = {text}", flush=True)
        if args.apply:
            snapshot = record_revision(repo, "usage attribute: how to open", {"usage": text})
            print(f"{prefix}: committed {snapshot}", flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
