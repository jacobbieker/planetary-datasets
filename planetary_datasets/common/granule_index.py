"""A time-sorted granule index for stores whose granule axis is not in time order.

The padded EUMETSAT swath stores (MHS, AMSU-A, ASCAT, ...) stack one orbit or granule per
step of ``time`` in the order the backfills ran, so an hour of data can sit in several runs
far apart on the axis. Rewriting the data arrays is not an option for an append-only store, so
this module adds a small sidecar group, ``granule_index``, inside the same Icechunk
repository: one row per granule, sorted by time, naming where that granule is.

Arrays of the group (all of length ``count``, sorted by ``time`` then ``position``):

``time``        granule start in the units of its ``units`` attribute: the store's ``start_time``
                array when it has one, else its append-dimension array (``time_is`` in the
                group attributes says which)
``end_time``    granule end, converted to the same units as ``time`` (same ``units`` attribute)
                when the store has one
``store_time``  the store's own append-dimension values (often the granule mid-time) with their
                own ``units``, present when ``time`` came from ``start_time``
``position``    int32 index of the granule on the store's append axis
``chunk``       int32 index of the data chunk holding it along that axis (``position // chunk``)
``platform``    the store's per-granule ``platform_name`` when it has one

Group attributes record the source (``source_dim``, ``source_snapshot``, ``code_sha``),
``count``, ``out_of_order_blocks`` (decreases of the append dimension along the axis),
``time_is`` and, after a correction, ``revisions``.

A reader finds the granules of ``[start, end)`` with :func:`locate` (a ``searchsorted`` on
``time``) and reads only their ``position`` rows of the data arrays.
"""

from __future__ import annotations

import numpy as np

GROUP = "granule_index"


#: Dimension of every ``granule_index`` array. Not the parent's append dim: the index is
#: sorted, so sharing that name would make ``xr.open_datatree`` treat the two as aligned.
INDEX_DIM = "sorted_granule"

_UNIT_NS = {"nanoseconds": 1, "microseconds": 1_000, "milliseconds": 1_000_000, "seconds": 10**9}


def convert_units(values: np.ndarray, source: str, target: str) -> np.ndarray:
    """``values`` in time units ``source`` (``"<unit> since <epoch>"``) expressed in ``target``.

    Converting to a coarser unit floors toward negative infinity (``//``), so 2_999_999 ns is
    2 ms and -1 ns is -1 ms. The ``calendar`` attribute is ignored, and the epoch text after
    ``since`` must be identical in both units.

    Raises:
        ValueError: The epochs differ or a unit is unknown.
    """
    (from_unit, from_epoch), (to_unit, to_epoch) = (
        (u.split(" since ", 1)[0], u.split(" since ", 1)[1]) for u in (source, target)
    )
    if from_epoch != to_epoch or from_unit not in _UNIT_NS or to_unit not in _UNIT_NS:
        raise ValueError(f"cannot convert {source!r} to {target!r}")
    values = np.asarray(values, dtype="int64")
    if _UNIT_NS[from_unit] >= _UNIT_NS[to_unit]:
        return values * (_UNIT_NS[from_unit] // _UNIT_NS[to_unit])
    return values // (_UNIT_NS[to_unit] // _UNIT_NS[from_unit])


def _attrs(array) -> dict:
    return {k: v for k, v in dict(array.attrs).items() if k in ("units", "calendar")}


def axis_arrays(
    store_group,
    dim: str = "time",
    start: str = "start_time",
    end: str = "end_time",
    platform: str = "platform_name",
) -> dict:
    """The raw granule axis of an open zarr group.

    Returns:
        A dict with ``store_time``, ``start``, ``end`` and ``platform`` (each ``(values, attrs)``
        or None when the store lacks the array) and ``chunk_length``.
    """

    def get(name: str):
        if name not in store_group:
            return None
        array = store_group[name]
        return array[:], _attrs(array)

    return {
        "store_time": get(dim),
        "start": get(start) if start != dim else None,
        "end": get(end),
        "platform": get(platform),
        "chunk_length": int(store_group[dim].chunks[0]),
    }


def build_index(
    time: np.ndarray,
    end: np.ndarray | None = None,
    platform: np.ndarray | None = None,
    chunk_length: int = 1,
    store_time: np.ndarray | None = None,
) -> dict[str, np.ndarray]:
    """Sort the granule axis by start time.

    Args:
        time: Granule start values (the sort key).
        end: Granule end values in the same units as ``time``, or None.
        platform: Per-granule platform names, or None.
        chunk_length: Granules per chunk of the store's append dimension.
        store_time: The store's own append-dimension values, or None.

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
    for name, values in (("end_time", end), ("platform", platform), ("store_time", store_time)):
        if values is not None:
            out[name] = values[order]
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
    revision_note: str | None = None,
    root_update=None,
) -> str | None:
    """Build the index of a repository's granule axis and commit it as a new group.

    Only ``group`` is written; the data arrays are untouched. A group that exists is left alone
    unless ``overwrite``, which replaces it in a new commit (the old one stays in history, and
    the group's ``revisions`` attribute keeps the earlier notes and adds ``revision_note``).

    Args:
        repo: The Icechunk repository.
        code_sha: Git SHA of the code building the index, recorded in the commit message.
        group: Name of the group.
        dim: The store's append dimension.
        branch: Branch to commit to.
        overwrite: Rewrite an existing group (needs ``revision_note``).
        local_dir: Dry run: write the index arrays as ``.npy`` files here and commit nothing.
        revision_note: What an overwrite corrects, recorded in ``revisions``.
        root_update: Called with the writable root group after the index is written and
            before the commit, to put further changes (or checks of the index) in the same
            commit; an exception it raises abandons the commit.

    Returns:
        The new snapshot id, or None for a dry run.

    Raises:
        FileExistsError: ``group`` exists and ``overwrite`` is False.
        ValueError: ``overwrite`` without a ``revision_note``, or the start or end array has no
            ``units`` attribute (raw values are never copied without units).
    """
    import pathlib

    import zarr

    session = repo.writable_session(branch)
    root = zarr.open_group(session.store, mode="r+")
    if group in root and not overwrite and local_dir is None:
        raise FileExistsError(f"{group} already exists; pass overwrite=True to replace it")
    if overwrite and not revision_note and local_dir is None:
        raise ValueError("overwrite=True needs a revision_note saying what is corrected")
    axis = axis_arrays(root, dim)
    store_time, store_attrs = axis["store_time"]
    start = axis["start"]
    key, key_attrs = start if start is not None else (store_time, store_attrs)
    end = axis["end"]
    end_values = None
    if "units" not in key_attrs:
        raise ValueError(f"{'start_time' if start is not None else dim} has no units attribute")
    if end is not None:
        if "units" not in end[1]:
            raise ValueError("end_time has no units attribute")
        end_values = convert_units(end[0], end[1]["units"], key_attrs["units"])
    platform = axis["platform"]
    index = build_index(
        key,
        end_values,
        None if platform is None else platform[0],
        axis["chunk_length"],
        store_time if start is not None else None,
    )
    blocks = out_of_order_blocks(store_time)
    if local_dir is not None:
        target = pathlib.Path(local_dir)
        target.mkdir(parents=True, exist_ok=True)
        for name, values in index.items():
            np.save(target / f"{name}.npy", values)
        return None
    source_snapshot = repo.lookup_branch(branch)
    revisions = list(root[group].attrs.get("revisions", [])) if group in root else []
    if group in root:
        del root[group]
    if revision_note:
        revisions.append(f"{source_snapshot}: {revision_note}")
    out = root.create_group(group)
    chunks = (min(len(key), 1 << 16),)
    attrs_of = {
        "time": key_attrs,
        "end_time": key_attrs,
        "store_time": store_attrs,
    }
    for name, values in index.items():
        array = out.create_array(
            name,
            shape=values.shape,
            dtype=values.dtype,
            chunks=chunks,
            dimension_names=(INDEX_DIM,),
        )
        array[:] = values
        if name in attrs_of:
            array.attrs.update(attrs_of[name])
    out.attrs.update(
        {
            "title": "time-sorted granule index of the parent store",
            "source_dim": dim,
            "source_snapshot": source_snapshot,
            "code_sha": code_sha,
            "count": int(len(key)),
            "out_of_order_blocks": blocks,
            "chunk_length": axis["chunk_length"],
            "time_is": "start_time" if start is not None else dim,
            **({"revisions": revisions} if revisions else {}),
        }
    )
    if root_update is not None:
        root_update(root)
    return session.commit(
        f"{group}: time-sorted index of {len(key)} granules, source snapshot {source_snapshot}, "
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
    parser.add_argument("--revision-note", help="what an --overwrite corrects")
    parser.add_argument("--dry-run", metavar="DIR", help="write .npy arrays here, commit nothing")
    args = parser.parse_args(argv)
    repo = get_config().icechunk_repo(args.store)
    snapshot = write_index(
        repo,
        code_sha=args.code_sha,
        dim=args.dim,
        overwrite=args.overwrite,
        local_dir=args.dry_run,
        revision_note=args.revision_note,
    )
    print(snapshot or "dry run")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
