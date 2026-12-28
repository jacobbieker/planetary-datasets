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

from typing import Any, Callable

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
OWN_FIELDS = ("rows", "complete", "late", "late_ids")


def update_ledger(repo, period: str, fields: dict, message: str) -> None:
    """Merge ``fields`` into the ledger entry of ``period`` in one commit of its own.

    Raises:
        ValueError: The store has no ledger or no entry for ``period`` (never indexed).
    """
    import zarr

    ledger = read_ledger(repo)
    if period not in ledger:
        raise ValueError(f"period {period} was never indexed in this store")
    ledger[period] = {**ledger[period], **fields}
    session = repo.writable_session("main")
    try:
        group = zarr.open_group(session.store, mode="r+")
    except GroupNotFoundError as exc:
        raise ValueError("the store has no ledger to update") from exc
    group.attrs[LEDGER_ATTR] = ledger
    session.commit(message)


def has_rows_from(repo, instant: pd.Timestamp) -> bool:
    """Whether the store holds a row at or after ``instant`` (in the store's own time units)."""
    import zarr

    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
        last = group["time"][-1:]
    except (GroupNotFoundError, KeyError):
        return False
    return bool(len(last)) and int(last[0]) >= _raw(group, instant)


def adopt_period(
    repo,
    period: str,
    id_variable: str,
    period_start: pd.Timestamp,
    period_end: pd.Timestamp,
    settle: pd.Timedelta,
    now: pd.Timestamp | None = None,
    extra: dict | None = None,
    force: bool = False,
) -> bool:
    """Adopt a period an earlier writer left in the store without a current ledger entry.

    The rows stored in ``[period_start, period_end)`` are counted into a ledger entry marked
    ``adopted`` (``complete`` once ``settle`` has passed), keeping the fields of an existing
    entry and adding ``extra``, in a commit of its own. Nothing is rewritten; scenes the old
    writer left out are then added with :func:`append_late`.

    With ``force`` a period with no stored rows is adopted too (as 0 rows): a gap the earlier
    writer left behind, older than the store's newest row, whose scenes must go to the late
    store.

    Returns:
        True if the period holds stored rows or an entry, or ``force`` (and is now in the
        ledger).
    """
    import zarr

    now = now or pd.Timestamp.now("UTC").tz_localize(None)
    ids = stored_ids(repo, id_variable, period_start, period_end)[0]
    ledger = read_ledger(repo)
    entry = ledger.get(period)
    if not ids and entry is None and not force:
        return False
    ledger[period] = {
        "late": 0,
        **(entry or {}),
        "rows": len(ids),
        "complete": bool(now >= period_end + settle),
        "adopted": True,
        **(extra or {}),
    }
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+").attrs[LEDGER_ATTR] = ledger
    session.commit(f"period ledger: {period} adopted rows={len(ids)}")
    return True


def late_rows(late_repo, period: str, id_variable: str) -> tuple[list, np.ndarray]:
    """``(ids, arrival times)`` of the late rows reconciled for ``period``."""
    import zarr

    try:
        group = zarr.open_group(late_repo.readonly_session("main").store, mode="r")
        mine = group["period"][:] == period
        ids = group[id_variable][:][mine].tolist()
        raw = group["time"][:][mine]
        unit = group["time"].attrs.get("units", "seconds since 1970-01-01").split(" since ")[0]
    except (GroupNotFoundError, KeyError):
        return [], np.array([], dtype="datetime64[s]")
    step = {"seconds": "s", "milliseconds": "ms", "days": "D", "hours": "h"}[unit]
    return ids, raw.astype(f"datetime64[{step}]")


def _last_arrival(late_repo) -> np.datetime64 | None:
    """The newest arrival time in the late store (None for an empty or missing store)."""
    import zarr

    try:
        group = zarr.open_group(late_repo.readonly_session("main").store, mode="r")
        raw = group["time"][-1:]
        unit = group["time"].attrs.get("units", "seconds since 1970-01-01").split(" since ")[0]
    except (GroupNotFoundError, KeyError):
        return None
    step = {"seconds": "s", "milliseconds": "ms", "days": "D", "hours": "h"}[unit]
    return raw.astype(f"datetime64[{step}]")[0] if len(raw) else None


def _late_tip(late_repo) -> tuple[int, np.datetime64 | None]:
    """``(row count, newest arrival)`` of the late store: what a concurrent writer would move."""
    import zarr

    try:
        group = zarr.open_group(late_repo.readonly_session("main").store, mode="r")
        return int(group["time"].shape[0]), _last_arrival(late_repo)
    except (GroupNotFoundError, KeyError):
        return 0, None


def catch_up_revisions(repo, late_repo, period: str, id_variable: str) -> None:
    """Bring a period's ledger revisions note in step with the late store (a no-op if it is)."""
    if period not in read_ledger(repo):
        raise ValueError(f"period {period} was never indexed in this store")
    _sync_revisions(repo, late_repo, period, id_variable)


def _sync_revisions(repo, late_repo, period: str, id_variable: str) -> None:
    """Make the period's ledger revisions note agree with the late store, in a commit.

    The note is derived from the late store (its rows carry their arrival time on the time
    axis), so a crash between the data commit and this one is caught up on the next call.
    """
    ids, arrival = late_rows(late_repo, period, id_variable)
    entry = read_ledger(repo).get(period, {})
    if len(ids) == int(entry.get("revisions_total", 0)):
        return
    stamps, counts = np.unique(arrival, return_counts=True)
    notes = [{"at": str(t), "added": int(c)} for t, c in zip(stamps, counts, strict=True)]
    dropped = notes[:-REVISIONS_KEPT]
    fields = {"revisions": notes[-REVISIONS_KEPT:], "revisions_total": len(ids)}
    if dropped:
        fields["revisions_dropped"] = len(dropped)
        fields["revisions_oldest_dropped"] = dropped[0]["at"]
    update_ledger(repo, period, fields, f"period ledger: {period} {len(ids)} late rows")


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
    """Add the rows of an indexed period that the source lists now and the index lacks.

    A period is indexed once and its time axis stays ascending, so a row that appears
    afterwards (a reprocessed scene) cannot go into the main store in order. It goes into
    ``late_repo`` instead, append-only. That store's ``time`` axis is the *arrival* time
    (``now``, the same for one call and never earlier than the store's last row), so it is
    monotonic; the scene's own time is the variable ``scene_time`` and the period key the
    variable ``period``. Because the arrival time and period are in the rows, the period's
    ledger ``revisions`` note (``{"at", "added"}`` per arrival, the last
    ``REVISIONS_KEPT`` kept, ``revisions_dropped`` and ``revisions_oldest_dropped`` for the
    rest) and ``revisions_total`` are derived from the data and written in a commit of their
    own; a crash before it is caught up by the next call. Nothing is dropped or rewritten; a
    reader takes the main store and the late store together. Reconciles must run serially:
    the call refuses (``RuntimeError``) when the store's row count or newest arrival moved
    between reading it and appending, or when the row count after the append is not the
    expected one, but icechunk's own commit conflict is the only hard lock.

    Args:
        repo: The main index store (holds the ledger).
        late_repo: The store of late rows (created on first use).
        ds: The period's rows as the source lists them now (``time`` is the scene time).
        period: Ledger key of the period.
        period_start: First instant of the period.
        period_end: First instant after the period.
        id_variable: Per-row unique id.
        message: Commit message of the append.
        now: The current time (for tests).

    Returns:
        Late rows added.

    Raises:
        ValueError: ``period`` is not in the ledger, or ``now`` is before the store's last row.
    """
    from planetary_datasets.providers.observations._points import append_point_observations

    if period not in read_ledger(repo):
        raise ValueError(f"period {period} was never indexed in this store")
    now = (now or pd.Timestamp.now("UTC").tz_localize(None)).floor("s")
    have = set(late_rows(late_repo, period, id_variable)[0])
    new = ~np.isin(
        ds[id_variable].values,
        list(have | stored_ids(repo, id_variable, period_start, period_end)[0]),
    )
    rows = int(new.sum())
    if rows:
        chosen = ds.isel(time=np.flatnonzero(new))
        tip = _late_tip(late_repo)
        last = tip[1]
        if last is not None and np.datetime64(now, "s") < last:
            raise ValueError("the late store has rows later than now; the clock went back")
        stamp = np.datetime64(now, "ns")
        late = chosen.assign(
            scene_time=("time", chosen["time"].values),
            period=("time", np.full(rows, period, dtype="<U16")),
        ).assign_coords(time=("time", np.full(rows, stamp)))
        if _late_tip(late_repo) != tip:
            raise RuntimeError("the late store changed during the call; run reconciles serially")
        append_point_observations(late_repo, late, message=message)
        if _late_tip(late_repo)[0] != tip[0] + rows:
            raise RuntimeError(
                "the late store changed during the call (another writer?); "
                "run reconciles serially and check it for duplicate rows"
            )
    _sync_revisions(repo, late_repo, period, id_variable)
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
    session_hook: Callable[[Any], None] | None = None,
) -> int:
    """Append ``ds`` (one period of rows, time ascending) and update the ledger.

    The rows and the period's ledger entry are one commit (a crash leaves neither), and so is
    whatever ``session_hook(session)`` writes into the same session (other store attributes).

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
        session_hook: Called with the writable session just before the commit that holds the
            rows and the ledger, to set further store attributes in that same commit.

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
    previous = dict(entry) if entry else None
    kept = {k: v for k, v in (entry or {}).items() if k not in OWN_FIELDS}
    ledger[period] = {
        **kept,
        "rows": len(have) + rows,
        "complete": bool(now >= period_end + settle),
        "late": len(late_ids),
        **({"late_ids": sorted(late_ids)} if late_ids else {}),
        **(extra or {}),
    }
    if rows == 0 and previous == ledger[period] and session_hook is None:
        return 0

    def stage(session) -> None:
        zarr.open_group(session.store, mode="r+").attrs[LEDGER_ATTR] = ledger
        if session_hook is not None:
            session_hook(session)

    if rows:
        if not append_point_observations(repo, ds, message=message, before_commit=stage):
            raise RuntimeError(
                f"{period}: appending {rows} rows wrote nothing (the variables differ from the "
                "store's); the period is not recorded"
            )
        return rows
    session = repo.writable_session("main")
    stage(session)
    session.commit(
        f"period ledger: {period} rows={ledger[period]['rows']} "
        f"complete={ledger[period]['complete']}"
    )
    return rows
