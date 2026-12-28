"""Readback check of the virtual GEFS v12 reforecast stores against ecCodes.

For every array of a store this reads sampled messages twice: through the store (Icechunk
fetching the byte range, the ``gribberish`` codec decoding it) and straight from the source file
(the same byte range decoded by ecCodes). The two must agree exactly. The sample takes, per
array, messages spread over the stored runs, members, steps and levels, and always the highest
member present, so a Wednesday's eleven-member runs are exercised.

Run it as a script against a store::

    python -m planetary_datasets.providers.virtualized.gefsv12_reforecast_check 0p25
"""

from __future__ import annotations

import asyncio
import sys
from dataclasses import dataclass
from typing import Any, Dict, List

import numpy as np
import zarr

#: Relative difference allowed: float64 rounding of the packed-value scaling (a few ulp).
TOLERANCE = 1e-12


@dataclass
class Row:
    """The comparison of one array."""

    array: str
    chunks: int
    checked: int
    max_abs_diff: float
    max_rel_diff: float
    top_member: int
    nan_mismatch: int
    short_names: str
    steps_ok: bool


def _array_paths(root) -> List[str]:
    out: List[str] = []

    def walk(group, prefix):
        for name, array in group.arrays():
            dims = tuple(array.metadata.dimension_names or ())
            if dims[:3] == ("init_time", "member", "step"):
                out.append(f"{prefix}/{name}")
        for name, sub in group.groups():
            walk(sub, f"{prefix}/{name}")

    walk(root, "")
    return sorted(out)


def _fetch(url: str, offset: int, length: int) -> bytes:
    """The byte range of an anonymous S3 object."""
    import fsspec

    fs = fsspec.filesystem("s3", anon=True, use_listings_cache=False)
    return fs.cat_file(url, start=offset, end=offset + length)


def _decode_eccodes(data: bytes) -> tuple[np.ndarray, Dict[str, Any]]:
    """The values of one message as ecCodes decodes them, rows north first."""
    import eccodes

    handle = eccodes.codes_new_from_message(data)
    try:
        values = eccodes.codes_get_values(handle)
        ni, nj = eccodes.codes_get(handle, "Ni"), eccodes.codes_get(handle, "Nj")
        grid = np.asarray(values, dtype="float64").reshape(nj, ni)
        missing = eccodes.codes_get(handle, "missingValue")
        grid[grid == missing] = np.nan
        if eccodes.codes_get(handle, "jScansPositively"):
            grid = grid[::-1]
        info = {
            "shortName": eccodes.codes_get(handle, "shortName"),
            "endStep": int(eccodes.codes_get(handle, "endStep")),
        }
    finally:
        eccodes.codes_release(handle)
    return grid, info


def _step_hours(step) -> np.ndarray:
    """The forecast hours of a ``step`` coordinate, as xarray encoded it."""
    per_hour = {"hours": 1, "minutes": 60, "seconds": 3600, "days": 1 / 24}
    units = step.attrs.get("units", "hours")
    if units in per_hour:
        return (np.asarray(step[:]) / per_hour[units]).astype(int)
    return (np.asarray(step[:]).astype("timedelta64[ns]") // np.timedelta64(1, "h")).astype(int)


def _sample(coords: np.ndarray, count: int, member_axis: int = 1) -> np.ndarray:
    """Row indexes spread over ``coords``, always including the highest member present."""
    n = len(coords)
    if n <= count:
        return np.arange(n)
    picks = {int(i) for i in np.linspace(0, n - 1, count)}
    picks.add(int(np.argmax(coords[:, member_axis])))
    return np.array(sorted(picks))


async def _chunks(store, path: str):
    out = []
    async for batch in store.array_chunk_iterator(path, batch_size=2_000_000):
        out.append(batch)
    coords = np.concatenate([b[0] for b in out]) if out else np.empty((0, 0))
    paths = [p for b in out for p in b[2]]
    offsets = np.concatenate([b[3] for b in out]) if out else np.empty(0)
    lengths = np.concatenate([b[4] for b in out]) if out else np.empty(0)
    return coords, paths, offsets, lengths


def check_store(repo, samples: int = 6) -> List[Row]:
    """Compare sampled messages of every array of ``repo`` against ecCodes."""
    session = repo.readonly_session("main")
    root = zarr.open_group(session.store, mode="r")
    rows = []
    for path in _array_paths(root):
        array = root[path.lstrip("/")]
        coords, paths, offsets, lengths = asyncio.run(_chunks(session.store, path))
        if not len(coords):
            rows.append(Row(path, 0, 0, float("nan"), float("nan"), -1, 0, "", True))
            continue
        step_hours = _step_hours(root[f"{path.rsplit('/', 1)[0].lstrip('/')}/step"])
        worst, rel, nan_bad, names, steps_ok = 0.0, 0.0, 0, set(), True
        picked = _sample(coords, samples)
        for i in picked:
            index = tuple(int(c) for c in coords[i])
            via_store = np.asarray(array[(*index[:-2], slice(None), slice(None))])
            data = _fetch(paths[i], int(offsets[i]), int(lengths[i]))
            direct, info = _decode_eccodes(data)
            names.add(info["shortName"])
            steps_ok &= info["endStep"] == int(step_hours[index[2]])
            nan_bad += int((np.isnan(via_store) != np.isnan(direct)).sum())
            both = ~np.isnan(via_store) & ~np.isnan(direct)
            diff = np.abs(via_store[both] - direct[both])
            worst = max(worst, float(diff.max()) if diff.size else 0.0)
            scale = float(np.abs(direct[both]).max()) if diff.size else 0.0
            rel = max(rel, worst / scale if scale else 0.0)
        rows.append(
            Row(
                path,
                len(coords),
                len(picked),
                worst,
                rel,
                int(coords[picked, 1].max()),
                nan_bad,
                ",".join(sorted(names)),
                steps_ok,
            )
        )
    return rows


def markdown(rows: List[Row]) -> str:
    """The rows as a markdown table."""
    lines = [
        "| array | refs | checked | top member | max abs diff | max rel diff | nan mismatch "
        "| ecCodes name | step ok |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for r in rows:
        lines.append(
            f"| {r.array} | {r.chunks} | {r.checked} | {r.top_member} | {r.max_abs_diff:g} "
            f"| {r.max_rel_diff:g} | {r.nan_mismatch} | {r.short_names} | {r.steps_ok} |"
        )
    return "\n".join(lines)


def main(argv: List[str]) -> int:
    """Check the store of a product (``0p25`` or ``0p50``) at the configured location."""
    from planetary_datasets.providers.virtualized.gefsv12_reforecast import (
        BUCKET,
        PRODUCTS,
    )
    from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

    product = PRODUCTS[argv[0]]
    repo = open_virtual_repo(product.store_prefix, virtual_buckets=f"s3://{BUCKET}", create=False)
    rows = check_store(repo, samples=int(argv[1]) if len(argv) > 1 else 6)
    print(markdown(rows))
    bad = [r for r in rows if r.max_rel_diff > TOLERANCE or r.nan_mismatch or not r.steps_ok]
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
