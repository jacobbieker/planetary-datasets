"""A time-sorted granule index for stores whose granule axis is not in time order.

The padded EUMETSAT swath stores (MHS, AMSU-A, ASCAT, ...) stack one orbit or granule per
step of ``time`` in the order the backfills ran, so an hour of data can sit in several runs
far apart on the axis. Rewriting the data arrays is not an option for an append-only store, so
this module adds a small sidecar group, ``granule_index``, inside the same Icechunk
repository: one row per granule, sorted by time, naming where that granule is.

Arrays of the group (all of length ``count``, sorted by ``time`` then ``position``):

``time``       raw stored values of the store's ``time`` array, with its ``units`` and
               ``calendar`` attributes (decode with ``xarray.coding``); the granule start
``end_time``   raw stored ``end_time`` (same units) when the store has one
``position``   int32 index of the granule on the store's ``time`` axis
``chunk``      int32 index of the data chunk holding it along that axis (``position // chunk``)
``platform``   the store's per-granule ``platform_name`` when it has one

Group attributes record the source (``source_dim``, ``source_snapshot``, ``code_sha``),
``count`` and ``out_of_order_blocks`` (decreases of ``time`` along the axis).

A reader finds the granules of ``[start, end)`` with :func:`locate` (a ``searchsorted`` on
``time``) and reads only their ``position`` rows of the data arrays.
"""

from __future__ import annotations

import numpy as np

GROUP = "granule_index"


def axis_arrays(
    store_group, dim: str = "time", end: str = "end_time", platform: str = "platform_name"
):
    """The raw granule axis of an open zarr group.

    Returns:
        ``(time, end_time or None, platform or None, attrs, chunk_length)``; ``attrs`` are the
        ``time`` array's attributes.
    """
    time = store_group[dim]
    values = time[:]
    ends = store_group[end][:] if end in store_group else None
    platforms = store_group[platform][:] if platform in store_group else None
    return values, ends, platforms, dict(time.attrs), int(time.chunks[0])


def build_index(
    time: np.ndarray,
    end: np.ndarray | None = None,
    platform: np.ndarray | None = None,
    chunk_length: int = 1,
) -> dict[str, np.ndarray]:
    """Sort the granule axis by time.

    Args:
        time: Stored granule start values.
        end: Stored granule end values, or None.
        platform: Per-granule platform names, or None.
        chunk_length: Granules per chunk of the store's append dimension.

    Returns:
        The arrays of the index, sorted by ``(time, position)``.
    """
    position = np.arange(time.shape[0], dtype="int32")
    order = np.lexsort((position, time))
    out = {
        "time": time[order],
        "position": position[order],
        "chunk": (position[order] // chunk_length).astype("int32"),
    }
    if end is not None:
        out["end_time"] = end[order]
    if platform is not None:
        out["platform"] = platform[order]
    return out


def out_of_order_blocks(time: np.ndarray) -> int:
    """Number of places where ``time`` decreases along the axis."""
    return int((np.diff(time) < 0).sum())


def write_index(
    repo,
    *,
    code_sha: str,
    group: str = GROUP,
    dim: str = "time",
    branch: str = "main",
    overwrite: bool = False,
    local_dir=None,
) -> str | None:
    """Build the index of a repository's granule axis and commit it as a new group.

    Only ``group`` is written; the data arrays are untouched. A group that exists is left alone
    unless ``overwrite``, which replaces it in a new commit (the old one stays in history).

    Args:
        repo: The Icechunk repository.
        code_sha: Git SHA of the code building the index, recorded in the commit message.
        group: Name of the group.
        dim: The store's append dimension.
        branch: Branch to commit to.
        overwrite: Rewrite an existing group.
        local_dir: Dry run: write the index arrays as ``.npy`` files here and commit nothing.

    Returns:
        The new snapshot id, or None for a dry run.

    Raises:
        FileExistsError: ``group`` exists and ``overwrite`` is False.
    """
    import pathlib

    import zarr

    session = repo.writable_session(branch)
    root = zarr.open_group(session.store, mode="r+")
    if group in root and not overwrite and local_dir is None:
        raise FileExistsError(f"{group} already exists; pass overwrite=True to replace it")
    time, end, platform, time_attrs, chunk_length = axis_arrays(root, dim)
    index = build_index(time, end, platform, chunk_length)
    blocks = out_of_order_blocks(time)
    if local_dir is not None:
        target = pathlib.Path(local_dir)
        target.mkdir(parents=True, exist_ok=True)
        for name, values in index.items():
            np.save(target / f"{name}.npy", values)
        return None
    source_snapshot = repo.lookup_branch(branch)
    if group in root:
        del root[group]
    out = root.create_group(group)
    chunks = (min(len(time), 1 << 16),)
    for name, values in index.items():
        array = out.create_array(name, shape=values.shape, dtype=values.dtype, chunks=chunks)
        array[:] = values
        if name in ("time", "end_time"):
            array.attrs.update({k: v for k, v in time_attrs.items() if k in ("units", "calendar")})
    out.attrs.update(
        {
            "title": "time-sorted granule index of the parent store",
            "source_dim": dim,
            "source_snapshot": source_snapshot,
            "code_sha": code_sha,
            "count": int(len(time)),
            "out_of_order_blocks": blocks,
            "chunk_length": chunk_length,
        }
    )
    return session.commit(
        f"{group}: time-sorted index of {len(time)} granules, source snapshot {source_snapshot}, "
        f"code {code_sha}"
    )


def locate(index_group, start, end) -> np.ndarray:
    """Positions on the store's granule axis of the granules starting in ``[start, end)``.

    Args:
        index_group: The open ``granule_index`` zarr group.
        start: Raw stored value (in the group's ``time`` units) of the first instant.
        end: Raw stored value of the first instant not wanted.

    Returns:
        The ``position`` values, ascending in time.
    """
    times = index_group["time"][:]
    lo, hi = np.searchsorted(times, [start, end], side="left")
    return index_group["position"][lo:hi]


def main(argv=None) -> int:
    """Command line: ``python -m planetary_datasets.common.granule_index STORE --code-sha SHA``."""
    import argparse

    from planetary_datasets.config import get_config

    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("store", help="store prefix, e.g. bkr/polar/metop_mhs.icechunk")
    parser.add_argument("--code-sha", required=True)
    parser.add_argument("--dim", default="time")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--dry-run", metavar="DIR", help="write .npy arrays here, commit nothing")
    args = parser.parse_args(argv)
    repo = get_config().icechunk_repo(args.store)
    snapshot = write_index(
        repo,
        code_sha=args.code_sha,
        dim=args.dim,
        overwrite=args.overwrite,
        local_dir=args.dry_run,
    )
    print(snapshot or "dry run")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
