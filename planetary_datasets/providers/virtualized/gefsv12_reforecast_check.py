r"""Readback check of the virtual GEFS v12 reforecast stores against ecCodes.

For every array of a store this reads sampled messages twice: through the store (Icechunk
fetching the byte range, the ``gribberish`` codec decoding it) and straight from the source file
(the same byte range decoded by ecCodes). The two must agree exactly. The sample takes, per
array, messages spread over the stored runs, members, steps and levels, and always the highest
member present, so a Wednesday's eleven-member runs are exercised.

Run it as a script against a store::

    python -m planetary_datasets.providers.virtualized.gefsv12_reforecast_check \\
        0p25 [samples [year]]
"""

from __future__ import annotations

import asyncio
import sys
from dataclasses import dataclass
from typing import Any, Dict, List

import numpy as np
import pandas as pd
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
    """The byte range of an anonymous S3 object (retried on throttling and 5xx)."""
    from planetary_datasets.providers.virtualized.gefsv12_reforecast import (
        listing_fs,
        retry_call,
    )

    return retry_call(listing_fs().cat_file, url, start=offset, end=offset + length)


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


async def _sample_rows(store, path: str, lo: int, hi: int, count: int):
    """Count the references of an array with ``init_time`` index in ``[lo, hi)`` and sample some.

    Streams the array's references in batches, so memory stays bounded however large the
    store: per batch it keeps ``count`` rows spread over the range and the row of the highest
    member. Returns ``(total, rows)``, rows being ``(coords, url, offset, length)``.
    """
    total, kept = 0, []
    async for coords, _, urls, offsets, lengths, _ in store.array_chunk_iterator(
        path, batch_size=500_000
    ):
        inside = np.nonzero((coords[:, 0] >= lo) & (coords[:, 0] < hi))[0]
        total += len(inside)
        if not len(inside):
            continue
        spread = inside[np.linspace(0, len(inside) - 1, min(count, len(inside))).astype(int)]
        top = inside[np.argmax(coords[inside, 1])]
        for i in {int(i) for i in spread} | {int(top)}:
            row = (tuple(int(c) for c in coords[i]), urls[i], int(offsets[i]), int(lengths[i]))
            kept.append(row)
    kept.sort(key=lambda row: row[0])
    if not kept:
        return total, []
    picks = {int(i) for i in np.linspace(0, len(kept) - 1, min(count, len(kept)))}
    picks.add(max(range(len(kept)), key=lambda i: kept[i][0][1]))
    return total, [kept[i] for i in sorted(picks)]


def _year_range(root, path: str, year: int | None) -> tuple[int, int]:
    """The ``init_time`` indexes of ``year`` (all of them if None) in the group of ``path``."""
    times = root[f"{path.rsplit('/', 1)[0].lstrip('/')}/init_time"]
    if year is None:
        return 0, int(times.shape[0])
    from xarray.coding.times import decode_cf_datetime

    stamps = decode_cf_datetime(
        np.asarray(times[:]),
        times.attrs.get("units", "seconds since 1970-01-01"),
        times.attrs.get("calendar", "proleptic_gregorian"),
    )
    inside = np.nonzero(pd.DatetimeIndex(stamps).year == year)[0]
    return (int(inside[0]), int(inside[-1]) + 1) if len(inside) else (0, 0)


def check_store(
    repo,
    samples: int = 6,
    year: int | None = None,
    fetch=None,
    decode=None,
    read=None,
) -> List[Row]:
    """Compare sampled messages of every array of ``repo`` against ecCodes.

    Args:
        repo: The store's repository.
        samples: Messages sampled per array.
        year: Restrict to the runs of this year (counts and samples).
        fetch: ``(url, offset, length) -> bytes``; defaults to an anonymous S3 range read.
        decode: ``bytes -> (values, info)``; defaults to ecCodes.
        read: ``(array, index) -> values`` of a chunk through the store; defaults to zarr.
    """
    fetch, decode = fetch or _fetch, decode or _decode_eccodes
    read = read or (lambda array, index: np.asarray(array[(*index[:-2], slice(None), slice(None))]))
    session = repo.readonly_session("main")
    root = zarr.open_group(session.store, mode="r")
    rows = []
    for path in _array_paths(root):
        array = root[path.lstrip("/")]
        lo, hi = _year_range(root, path, year)
        total, picked = asyncio.run(_sample_rows(session.store, path, lo, hi, samples))
        if not picked:
            rows.append(Row(path, 0, 0, float("nan"), float("nan"), -1, 0, "", True))
            continue
        step_hours = _step_hours(root[f"{path.rsplit('/', 1)[0].lstrip('/')}/step"])
        worst, rel, nan_bad, names, steps_ok = 0.0, 0.0, 0, set(), True
        for index, url, offset, length in picked:
            via_store = read(array, index)
            direct, info = decode(fetch(url, offset, length))
            names.add(info["shortName"])
            steps_ok &= info["endStep"] == int(step_hours[index[2]])
            nan_bad += int((np.isnan(via_store) != np.isnan(direct)).sum())
            both = ~np.isnan(via_store) & ~np.isnan(direct)
            diff = np.abs(via_store[both] - direct[both])
            worst = max(worst, float(diff.max()) if diff.size else 0.0)
            scale = float(np.abs(direct[both]).max()) if diff.size else 0.0
            rel = max(rel, worst / scale if scale else 0.0)
        top_member = max(index[1] for index, *_ in picked)
        names_text = ",".join(sorted(names))
        rows.append(
            Row(path, total, len(picked), worst, rel, top_member, nan_bad, names_text, steps_ok)
        )
    return rows


def verify_year(repo, year: int, samples: int = 4, **hooks) -> List[Row]:
    """The post-year check of a production run; raises if anything is off.

    Sampled readback against ecCodes (every array), then the count reconciliation: the
    references stored for the year equal the references the ledger says were written, and
    the ledger's source messages equal those plus the identical duplicates dropped.
    """
    from planetary_datasets.providers.virtualized.gefsv12_reforecast import (
        RECONCILIATION_ATTR,
        ReconciliationError,
    )

    rows = check_store(repo, samples=samples, year=year, **hooks)
    bad = [r for r in rows if r.max_rel_diff > TOLERANCE or r.nan_mismatch or not r.steps_ok]
    if bad:
        raise ReconciliationError(f"{year}: readback differs from ecCodes: {bad[:5]}")
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    ledger = dict(root.attrs.get(RECONCILIATION_ATTR, {}).get(str(year), {}))
    stored = sum(r.chunks for r in rows)
    if stored != ledger.get("refs_written", 0):
        raise ReconciliationError(
            f"{year}: {stored} references stored, {ledger.get('refs_written')} written"
        )
    if ledger.get("source_messages", 0) != stored + ledger.get("identical_duplicates", 0):
        raise ReconciliationError(f"{year}: source messages unaccounted for: {ledger}")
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
    year = int(argv[2]) if len(argv) > 2 else None
    rows = check_store(repo, samples=int(argv[1]) if len(argv) > 1 else 6, year=year)
    print(markdown(rows))
    bad = [r for r in rows if r.max_rel_diff > TOLERANCE or r.nan_mismatch or not r.steps_ok]
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
