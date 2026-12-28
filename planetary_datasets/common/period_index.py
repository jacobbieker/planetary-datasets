"""Append a period (a day, a month) of an index store, and finish it later if it was partial.

An index of scenes or granules is built a period at a time. The newest period is still being
filled by the source when it is indexed, so ``append_period`` records per period how many rows
it wrote and whether the period is ``complete`` (it ended more than ``settle`` ago). A period
that is not complete is looked at again on the next run and only items that are new and not
older than the store's newest row are appended: the time axis stays ascending, and items that
arrive too late to be appended in order are counted under ``late`` in the ledger rather than
written out of order.

The ledger is the store attribute :data:`LEDGER_ATTR`, a mapping ``period -> {"rows",
"complete", "late"}``.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import xarray as xr
from zarr.errors import GroupNotFoundError

LEDGER_ATTR = "periods"


def to_naive_utc(values) -> pd.Series:
    """A datetime series in UTC without a time zone, whether or not it carries one."""
    series = pd.Series(pd.to_datetime(values))
    return series.dt.tz_convert(None) if series.dt.tz is not None else series


def read_ledger(repo) -> dict:
    """The period ledger of a store (empty for a store that does not exist yet)."""
    import zarr

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except GroupNotFoundError:
        return {}
    return {k: dict(v) for k, v in root.attrs.get(LEDGER_ATTR, {}).items()}


def stored_ids(repo, id_variable: str, start: pd.Timestamp, end: pd.Timestamp) -> tuple[set, int]:
    """``(ids, last_time)`` of the stored rows in ``[start, end)`` and the store's last time."""
    import zarr

    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
        times = group["time"][:]
    except (GroupNotFoundError, KeyError):
        return set(), 0
    lo, hi = np.searchsorted(times, [_raw(group, start), _raw(group, end)])
    ids = set(group[id_variable][lo:hi].tolist()) if hi > lo else set()
    return ids, int(times[-1]) if len(times) else 0


def _raw(group, time: pd.Timestamp) -> int:
    """``time`` in the units of the store's time array."""
    units = group["time"].attrs.get("units", "seconds since 1970-01-01")
    unit = units.split(" since ")[0]
    step = {"seconds": "s", "milliseconds": "ms", "days": "D", "hours": "h"}[unit]
    return int(
        (np.datetime64(time, "ns") - np.datetime64("1970-01-01", "ns")) // np.timedelta64(1, step)
    )


def record_empty(
    repo, period: str, period_end: pd.Timestamp, now=None, settle=pd.Timedelta(days=3)
):
    """Record a period the source returned nothing for, so it is not queried on every run.

    Until ``settle`` after ``period_end`` it stays incomplete and is looked at again.
    """
    import zarr

    now = now or pd.Timestamp.now("UTC").tz_localize(None)
    ledger = read_ledger(repo)
    entry = {"rows": 0, "complete": bool(now >= period_end + settle), "late": 0}
    if ledger.get(period) == entry:
        return
    ledger[period] = entry
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="a").attrs[LEDGER_ATTR] = ledger
    session.commit(f"period ledger: {period} empty complete={entry['complete']}")


REVISIONS_KEPT = 100


def update_ledger(repo, period: str, fields: dict, message: str) -> None:
    """Merge ``fields`` into the ledger entry of ``period`` in one commit of its own."""
    import zarr

    ledger = read_ledger(repo)
    ledger[period] = {**ledger.get(period, {}), **fields}
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+").attrs[LEDGER_ATTR] = ledger
    session.commit(message)


def stored_id_set(repo, id_variable: str) -> set:
    """Every value of ``id_variable`` in a store (empty for a store that does not exist yet)."""
    import zarr

    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
        return set(group[id_variable][:].tolist())
    except (GroupNotFoundError, KeyError):
        return set()


def append_late(
    repo,
    late_repo,
    ds: xr.Dataset,
    period: str,
    period_start: pd.Timestamp,
    period_end: pd.Timestamp,
    id_variable: str,
    message: str,
    now: pd.Timestamp | None = None,
) -> int:
    """Add the rows of an already indexed period that the source lists now and the index lacks.

    A period is indexed once and its time axis stays ascending, so a row that appears
    afterwards (a reprocessed scene) cannot go into the main store in order. It goes into
    ``late_repo`` instead, append-only and in arrival order, and the period's ledger entry in
    ``repo`` gets a ``revisions`` note (``{"at", "added"}``, the last ``REVISIONS_KEPT`` kept)
    with the running ``revisions_total``, in a commit of its own. Nothing is dropped and nothing
    is rewritten; a reader takes the main store and the late store together.

    Args:
        repo: The main index store (holds the ledger).
        late_repo: The store of late rows (created on first use).
        ds: The period's rows as the source lists them now.
        period: Ledger key of the period.
        period_start: First instant of the period.
        period_end: First instant after the period.
        id_variable: Per-row unique id.
        message: Commit message of the append.
        now: The current time (for tests).

    Returns:
        Late rows added.
    """
    from planetary_datasets.providers.observations._points import append_point_observations

    now = now or pd.Timestamp.now("UTC").tz_localize(None)
    have = stored_ids(repo, id_variable, period_start, period_end)[0]
    have |= stored_id_set(late_repo, id_variable)
    new = ~np.isin(ds[id_variable].values, list(have))
    rows = int(new.sum())
    if not rows:
        return 0
    append_point_observations(late_repo, ds.isel(time=np.flatnonzero(new)), message=message)
    entry = read_ledger(repo).get(period, {})
    notes = [*entry.get("revisions", []), {"at": str(now), "added": rows}]
    update_ledger(
        repo,
        period,
        {
            "revisions": notes[-REVISIONS_KEPT:],
            "revisions_total": int(entry.get("revisions_total", 0)) + rows,
        },
        f"period ledger: {period} {rows} late rows",
    )
    return rows


def append_period(
    repo,
    ds: xr.Dataset,
    period: str,
    period_end: pd.Timestamp,
    id_variable: str,
    message: str,
    period_start: pd.Timestamp | None = None,
    settle: pd.Timedelta = pd.Timedelta(days=3),
    now: pd.Timestamp | None = None,
    extra: dict | None = None,
    late: str = "count",
) -> int:
    """Append ``ds`` (one period of rows, time ascending) and update the ledger.

    Args:
        repo: The index store.
        ds: The period's rows.
        period: Ledger key of the period, such as ``2026-12``.
        period_end: First instant after the period.
        id_variable: Per-row unique id (a scene id, a granule name).
        period_start: First instant of the period; pass it. The store is read from here to
            ``period_end`` for the ids already present, so ``rows`` counts exactly the period
            and a period written before the ledger is adopted instead of appended twice.
            Without it the window starts a year before the first new row and ``rows`` may
            count rows of earlier periods.
        message: Commit message of the append.
        settle: How long after ``period_end`` the source is taken to be complete.
        now: The current time (for tests).
        late: What to do with rows older than the store's newest row: ``"count"`` (the default)
            leaves them out and counts them in the ledger, ``"raise"`` raises ``ValueError``
            before anything is written.
        extra: Further ledger fields of the period (such as a count of skipped source items),
            replacing the same keys of an earlier entry.

    Returns:
        Rows appended; 0 when the period was complete already or had nothing new.
    """
    import zarr

    from planetary_datasets.providers.observations._points import append_point_observations

    now = now or pd.Timestamp.now("UTC").tz_localize(None)
    ledger = read_ledger(repo)
    entry = ledger.get(period)
    if entry and entry.get("complete"):
        return 0
    # The store, not the ledger, says what is already there: a crash between the data commit
    # and the ledger commit leaves the ledger behind, and the next run catches up from here.
    window_start = period_start or pd.Timestamp(ds["time"].values.min()) - pd.Timedelta(days=366)
    have, last = stored_ids(repo, id_variable, window_start, period_end)
    new = ~np.isin(ds[id_variable].values, list(have))
    newer = ds["time"].values.astype("datetime64[s]").astype("int64") >= last
    if late == "raise" and (new & ~newer).any():
        raise ValueError(
            f"{int((new & ~newer).sum())} rows of {period} are older than the store's newest "
            f"row (first {ds[id_variable].values[new & ~newer][0]!r}); index periods in time order"
        )
    late_ids = {*(entry or {}).get("late_ids", []), *ds[id_variable].values[new & ~newer].tolist()}
    ds = ds.isel(time=np.flatnonzero(new & newer))
    rows = int(ds.sizes["time"])
    if rows:
        append_point_observations(repo, ds, message=message)
    previous = dict(entry) if entry else None
    ledger[period] = {
        "rows": len(have) + rows,
        "complete": bool(now >= period_end + settle),
        "late": len(late_ids),
        **({"late_ids": sorted(late_ids)} if late_ids else {}),
        **(extra or {}),
    }
    if rows == 0 and previous == ledger[period]:
        return 0
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+").attrs[LEDGER_ATTR] = ledger
    session.commit(
        f"period ledger: {period} rows={ledger[period]['rows']} "
        f"complete={ledger[period]['complete']}"
    )
    return rows
