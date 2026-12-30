"""Shared machinery for point-observation stores.

Flight state vectors and marine float reports are *points*, not grids. Every row is one
observation carrying its own timestamp, and many rows legitimately share a timestamp:
two drifters report in the same minute, hundreds of aircraft are sampled in the same
second. Providers build each partition along ``time``. A store keeps its rows along an
indexed ``time`` dimension, or -- created with :attr:`PointObservationProvider.row_dim`, or
migrated with ``scripts/unindex_store_rows.py`` -- on an unindexed ``observation`` dimension
with ``time`` an ordinary coordinate on it (:mod:`planetary_datasets.common.row_dim`), so
opening it builds no pandas index of every row. Appends follow whichever the store uses.
Repeated times break two assumptions the gridded write path makes:

* :func:`planetary_datasets.common.store.write_to_icechunk` drops incoming steps whose
  timestamp is already present. For point data that would silently discard a report
  merely because a *different* platform reported at the same instant.
* :meth:`~planetary_datasets.base.BaseProvider.missing_timesteps` asks whether one exact
  timestamp is stored. A point partition covers a *window* (an hour, a month) whose
  start need not appear verbatim in the data.

So :class:`PointObservationProvider` derives "already ingested?" from the partition
window, and :func:`append_point_observations` appends whole windows without
per-timestamp deduplication.
"""

from __future__ import annotations

import json
import pathlib
from typing import Any, Callable, List, Sequence

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from icechunk.xarray import to_icechunk
from loguru import logger
from xarray.coding.times import decode_cf_datetime

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.row_dim import to_row_dim, write_dim
from planetary_datasets.common.store import (
    STORE_READ_ERRORS,
    StoreReadError,
    build_encoding,
    has_committed_data,
    quiet_timedelta_decoding,
)

#: Fixed width used for string variables such as ``icao24`` or ``platform_type``.
#: Appending a ``<U32`` array onto a store created from ``<U16`` data truncates silently,
#: so every write declares the same width up front.
STRING_WIDTH = 64
#: Least width :func:`fit_station_strings` widens a fixed-width station string array to.
NAME_WIDTH = 64


def naive_utc(value) -> pd.Timestamp:
    """Coerce a timestamp to timezone-naive UTC.

    Dagster hands partition windows over as tz-aware UTC timestamps while the stored
    coordinate is naive. ``np.datetime64`` of a tz-aware Timestamp drops the zone with a
    UserWarning, so the conversion is done explicitly here instead.
    """
    stamp = pd.Timestamp(value)
    if stamp.tzinfo is not None:
        stamp = stamp.tz_convert("UTC").tz_localize(None)
    return stamp


def partition_bounds(it, freq: str) -> tuple[pd.Timestamp, pd.Timestamp]:
    """Return the half-open ``[start, end)`` window a partition timestamp covers."""
    start = naive_utc(it)
    return start, start + pd.tseries.frequencies.to_offset(freq)


def window_has_data(times: np.ndarray, start, end) -> bool:
    """True when any value in ``times`` falls in the half-open window ``[start, end)``."""
    if times is None or np.size(times) == 0:
        return False
    stamps = np.asarray(times, dtype="datetime64[ns]")
    lo = np.datetime64(naive_utc(start), "ns")
    hi = np.datetime64(naive_utc(end), "ns")
    return bool(((stamps >= lo) & (stamps < hi)).any())


def widen_string_vars(ds: xr.Dataset, width: int = STRING_WIDTH) -> xr.Dataset:
    """Cast object/str variables and coordinates to a fixed-width unicode dtype.

    ERDDAP and the OpenSky CSVs hand back ``object`` arrays of Python strings whose
    inferred width varies from one month to the next. Pinning the width keeps appends
    compatible with the store that the first write created.
    """
    out = ds.copy()
    for name, var in list(out.variables.items()):
        if var.dtype.kind in ("O", "U", "S"):
            out[name] = var.astype(f"<U{width}")
    return out


def clip_to_window(ds: xr.Dataset, start, end, dim: str = "time") -> xr.Dataset:
    """Drop observations outside ``[start, end)`` so partitions stay disjoint.

    Without this a re-run of a partition whose source file spills past its nominal hour
    would append those stray rows a second time, because the window check below would
    not see them as belonging to the partition.
    """
    stamps = np.asarray(ds[dim].values, dtype="datetime64[ns]")
    lo = np.datetime64(naive_utc(start), "ns")
    hi = np.datetime64(naive_utc(end), "ns")
    keep = np.flatnonzero((stamps >= lo) & (stamps < hi))
    if keep.size != stamps.size:
        logger.warning(
            f"dropping {stamps.size - keep.size} of {stamps.size} observations outside "
            f"{naive_utc(start)} .. {naive_utc(end)}"
        )
    return ds.isel({dim: keep})


def read_days(
    repo: icechunk.Repository,
    start: pd.Timestamp,
    end: pd.Timestamp,
    names: Sequence[str] | None = None,
) -> tuple[xr.Dataset, xr.Dataset]:
    """The rows of a day-indexed ragged store between two times.

    The store has an ``observation`` dim with ``time`` and a ``day`` index (``day_date``,
    ``day_start``, ``day_count``); only the days covering the window are read.

    Args:
        repo: The store.
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        names: Observation variables to read (``time`` is always read); defaults to all.

    Returns:
        The opened store, and its rows in the window, loaded, in stored order.
    """
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    group = zarr.open_group(session.store, mode="r")
    store = xr.open_zarr(session.store, consolidated=False)
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
    first = np.asarray(group["day_start"][:])[wanted]
    count = np.asarray(group["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    if names is None:
        names = [n for n in store.data_vars if store[n].dims == ("observation",)]
    obs = store[list(dict.fromkeys(["time", *names]))]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    return store, obs.isel(observation=np.flatnonzero(keep))


def read_station_days(
    repo: icechunk.Repository,
    start: pd.Timestamp,
    end: pd.Timestamp,
    station_columns: Sequence[str],
    bbox: tuple[float, float, float, float] | None = None,
    names: Sequence[str] | None = None,
    dim: str = "station",
) -> xr.Dataset:
    """Rows of a day-indexed ragged station store between two times, as one table.

    The store is laid out as :func:`read_days` reads it, plus a ``dim`` dimension holding
    ``station_columns`` that each row points into with ``<dim>_index``, and ``latitude`` and
    ``longitude`` on it for ``bbox``.

    Args:
        repo: The store.
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        station_columns: Station variables to attach to each row.
        bbox: Keep only stations inside ``(west, south, east, north)``, degrees.
        names: Observation variables to read; defaults to all.
        dim: The station dimension's name.

    Returns:
        A dataset on ``observation`` with the observation variables and the row's station
        columns, ordered by time.
    """
    index_name = f"{dim}_index"
    if names is not None:
        names = [*names, index_name]
    store, obs = read_days(repo, start, end, names)
    stations = store[list(station_columns)].load()
    # Variable-length strings read as StringDType, which xarray's where() cannot fill.
    for name in station_columns:
        if stations[name].dtype.kind == "T":
            stations[name] = stations[name].astype(object)
    index = obs[index_name].values.astype("int64")
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = store["latitude"].values[index], store["longitude"].values[index]
        keep = (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
        obs, index = obs.isel(observation=np.flatnonzero(keep)), index[keep]
    attrs = stations.isel({dim: index}).rename({dim: "observation"})
    out = xr.merge([obs.drop_vars(index_name), attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))


def _matches(seen: pd.Series, value) -> np.ndarray:
    """Where ``seen`` equals ``value``, a missing number matching a missing one."""
    if isinstance(value, (float, np.floating)) and np.isnan(value):
        return seen.isna().to_numpy()
    return (seen == value).to_numpy()


def fit_station_strings(
    repo: icechunk.Repository, seen: pd.DataFrame, key: Sequence[str], label: str
) -> None:
    """Let a station table's fixed-width strings hold ``seen``'s, and undo earlier cuts.

    Stores first written with station strings as numpy ``str`` hold each at the width of
    the first partition's longest value; a longer one appended later was cut to it. It then
    matched no stored row, was appended again, and the duplicate rows failed every later
    partition. Each fixed-width array among ``seen``'s columns is widened to hold every
    value in ``seen`` (at least :data:`NAME_WIDTH`), and a stored value at the old width is
    restored to the one longer value in ``seen`` it starts, among the rows of ``seen``
    whose ``key`` columns equal the stored row's (or are such a cut of them).

    Args:
        repo: The store.
        seen: The partition's station rows, under the stored variables' names.
        key: Columns identifying a station row.
        label: Prefix of commit messages and log lines.
    """
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return
    widths = {
        name: group[name].dtype.itemsize // 4
        for name in seen.columns
        if isinstance(group.get(name), zarr.Array) and group[name].dtype.kind == "U"
    }
    if not widths:
        return
    text = {name: seen[name].astype(str) for name in seen.columns}
    for name, width in widths.items():
        longest = int(text[name].str.len().max()) if len(seen) else 0
        if longest > width:
            multidim.widen(repo, name, np.dtype(f"<U{max(longest, NAME_WIDTH)}"), label)
    cuts = {name: {v[:w] for v in text[name] if len(v) > w} for name, w in widths.items()}
    session = repo.writable_session("main")
    stored = xr.open_zarr(session.store, consolidated=False)
    columns = {name: stored[name].values for name in {*key, *widths}}
    repairs = []
    for row in range(stored.sizes[stored[next(iter(widths))].dims[0]]):
        cut = [name for name in widths if columns[name][row] in cuts[name]]
        if not cut:
            continue
        match = np.ones(len(seen), dtype=bool)
        for name in key:
            value = columns[name][row]
            if name in cut:
                match &= text[name].str.startswith(value).to_numpy()
            elif columns[name].dtype.kind in "OTU":
                match &= (text[name] == str(value)).to_numpy()
            else:
                match &= _matches(seen[name], value)
        for name in cut:
            value = str(columns[name][row])
            found = {v for v in text[name][match] if len(v) > len(value) and v.startswith(value)}
            if len(found) == 1:
                repairs.append((name, row, found.pop()))
    if not repairs:
        return
    group = zarr.open_group(session.store, mode="a")
    for name, row, value in repairs:
        group[name][row] = value
    session.commit(
        f"{label}: restore {len(repairs)} station string(s) cut short",
        rebase_with=icechunk.ConflictDetector(),
    )
    logger.info(f"{label}: restored station strings cut short: {sorted({v for *_, v in repairs})}")


def _attribute_only_root(session) -> dict | None:
    """Root attributes of a store holding only attributes, else None.

    A ledger committed before any rows leaves a root group with attributes and no arrays,
    which the create-only write mode refuses. A store with any array or group keeps that mode, so
    existing arrays are never overwritten.
    """
    try:
        root = zarr.open_group(session.store, mode="r")
    except zarr.errors.GroupNotFoundError:
        return None
    if next(iter(root.members()), None) is not None:
        return None
    return dict(root.attrs)


def append_point_observations(
    repo: icechunk.Repository,
    ds: xr.Dataset,
    append_dim: str = "time",
    message: str | None = None,
    align_chunks: bool = False,
    clevel: int = 9,
    chunk_rows: int | None = None,
    before_commit: Callable[[Any], None] | None = None,
    row_dim: str | None = None,
) -> bool:
    """Create or append to a point store. Returns True when something was committed.

    ``ds`` runs along ``append_dim``. An existing store is appended along the dimension its
    ``append_dim`` coordinate is stored on: ``append_dim`` itself, or the unindexed
    ``observation`` once migrated (:mod:`planetary_datasets.common.row_dim`). A new store
    puts its rows on ``row_dim``; None keeps them on an indexed ``append_dim``.

    ``before_commit(session)`` runs on the session just before it is committed, so a caller
    can put attributes (a ledger) in the same commit as the rows: either both land or neither.

    ``clevel`` is the zstd level the arrays are created with (kept by later appends).
    ``chunk_rows`` fixes the chunk length along the append dimension when the arrays are
    created; without it a small first write sets a tiny chunk size for the whole store.

    Unlike the gridded writer this does *not* drop incoming rows whose timestamp is
    already stored; duplicate timestamps are expected and meaningful here. Callers are
    responsible for not re-running a window that is already in the store, which
    :class:`PointObservationProvider` does via the window check.

    ``align_chunks`` lets an append start part-way through a stored chunk, as it does when
    partitions are not a whole number of chunks long (see :class:`GHCNDailyProvider`).
    """
    if append_dim not in ds.coords:
        raise ValueError(f"dataset has no {append_dim!r} coordinate to append along")
    if ds[append_dim].size == 0:
        logger.warning("no observations to write, skipping")
        return False

    session = repo.writable_session("main")
    group = None
    try:
        # The append coordinate is dropped: opening it builds an in-memory index of every
        # stored row (several GB for a mature archive) and only its presence is needed.
        group = zarr.open_group(session.store, mode="r")
        first_write = append_dim not in group
        existing = xr.open_zarr(
            session.store, consolidated=False, decode_timedelta=True, drop_variables=[append_dim]
        )
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError) as exc:
        # A read failure against a store that already holds data must not fall through
        # to the create-fresh path: that would replace the whole archive with one window.
        if has_committed_data(repo):
            raise StoreReadError(
                f"store holds committed data but could not be read ({type(exc).__name__}: {exc}). "
                "Refusing to overwrite it with a fresh write."
            ) from exc
        logger.debug(f"creating new point store ({type(exc).__name__})")
        existing = None
        first_write = True

    first = np.atleast_1d(ds[append_dim].values)[0]
    count = ds[append_dim].size
    row_dim = write_dim(None if first_write else group, append_dim, row_dim or append_dim)
    ds = to_row_dim(ds, row_dim, append_dim)

    if first_write:
        encoding = build_encoding(ds, append_dim=append_dim, clevel=clevel)
        if chunk_rows:
            for name, variable in ds.variables.items():
                if variable.dims == (row_dim,):
                    encoding.setdefault(name, {})["chunks"] = (chunk_rows,)
        kept_attrs = _attribute_only_root(session)
        mode = "w-" if kept_attrs is None else "a"
        with quiet_timedelta_decoding():
            to_icechunk(ds, session, encoding=encoding, mode=mode)
        if kept_attrs:
            root = zarr.open_group(session.store, mode="r+")
            root.attrs.update({**kept_attrs, **dict(root.attrs)})
        write_time_markers(session, ds, append_dim)
        if before_commit is not None:
            before_commit(session)
        session.commit(message or f"Initial write of {count} observations from {first}")
        logger.info(f"created point store with {count} observation(s)")
        return True

    if set(ds.data_vars) != set(existing.data_vars):
        only_new = set(ds.data_vars) - set(existing.data_vars)
        only_old = set(existing.data_vars) - set(ds.data_vars)
        logger.error(
            f"variable mismatch, skipping write. only in new: {sorted(only_new)}; "
            f"only in store: {sorted(only_old)}"
        )
        return False

    kept_root = dict(zarr.open_group(session.store, mode="r").attrs)
    with quiet_timedelta_decoding():
        to_icechunk(ds, session, append_dim=row_dim, align_chunks=align_chunks)
    # The append rewrites the root attributes from ``ds.attrs``. Every root attribute the
    # dataset does not carry (revisions, ledgers, fingerprints, licence notes of other writers)
    # is put back: an append merges, it never replaces.
    root = zarr.open_group(session.store, mode="r+")
    missing = {k: v for k, v in kept_root.items() if k not in root.attrs}
    if missing:
        root.attrs.update(missing)
    write_time_markers(session, ds, append_dim)
    if before_commit is not None:
        before_commit(session)
    session.commit(
        message or f"Append {count} observations from {first}",
        rebase_with=icechunk.ConflictDetector(),
    )
    logger.info(f"appended {count} observation(s) starting {first}")
    return True


#: Attribute of the append coordinate holding the stored time range (see :func:`write_time_markers`).
MARKER_KEY = "time_range"


def write_time_markers(session, ds: xr.Dataset, append_dim: str) -> None:
    """Record the stored first and last time on the coordinate, in the commit being made.

    ``stored_windows`` uses it to answer windows outside the stored range without reading
    the coordinate, so restarting a long ascending backfill does not rescan the archive.
    ``rows`` is the coordinate's length the marker describes; a store later appended to by
    code that does not write markers has a different length and the marker is ignored.
    A store written before markers existed gets none (its range is unknown without a scan).

    Args:
        session: The writable session about to be committed.
        ds: The rows just written.
        append_dim: The append coordinate.
    """
    values = np.atleast_1d(ds[append_dim].values).astype("datetime64[ns]")
    valid = values[~np.isnat(values)]
    group = zarr.open_group(session.store, mode="r+")
    array = group[append_dim]
    if valid.size == 0:
        return
    before = array.shape[0] - values.shape[0]
    previous = _read_marker(array)
    if before > 0 and (not previous or int(previous.get("rows", -1)) != before):
        return
    low, high = valid.min(), valid.max()
    if before > 0:
        low = min(low, np.datetime64(previous["first"], "ns"))
        high = max(high, np.datetime64(previous["last"], "ns"))
    array.attrs[MARKER_KEY] = json.dumps(
        {"first": str(low), "last": str(high), "rows": int(array.shape[0])}
    )


def _read_marker(array) -> dict | None:
    """The coordinate's marker (stored as JSON text, which every store format can hold)."""
    raw = array.attrs.get(MARKER_KEY)
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except ValueError:
            return None
    return raw if isinstance(raw, dict) else None


def _marker_range(array, total: int) -> tuple[np.datetime64, np.datetime64] | None:
    """The stored ``(first, last)`` time if the coordinate carries an up-to-date marker."""
    marker = _read_marker(array)
    if not marker or int(marker.get("rows", -1)) != total:
        return None
    return np.datetime64(marker["first"], "ns"), np.datetime64(marker["last"], "ns")


#: Values read per block when scanning a stored coordinate. 4M int64s is 32 MB.
COORD_SCAN_BLOCK = 4_000_000


def _decode_block(block: np.ndarray, attrs: dict) -> np.ndarray:
    """Decode a raw block of a stored time coordinate to datetime64."""
    if block.dtype.kind == "M":
        return block.astype("datetime64[ns]")
    units = attrs.get("units")
    if not units:
        raise ValueError("stored time coordinate is numeric but carries no CF units")
    return decode_cf_datetime(block, units, attrs.get("calendar", "standard")).astype(
        "datetime64[ns]"
    )


def stored_windows(
    repo: icechunk.Repository,
    windows: Sequence[tuple[pd.Timestamp, pd.Timestamp]],
    append_dim: str = "time",
    block: int = COORD_SCAN_BLOCK,
) -> List[bool]:
    """For each ``[start, end)`` window, whether the store already holds observations.

    The coordinate is read block by block straight from zarr rather than through
    :func:`~planetary_datasets.common.store.existing_times`. That helper hands back the
    whole coordinate as one numpy array, and for a mature point archive — hundreds of
    thousands of observations an hour, for years — that is tens of GB pulled into memory
    just to answer "has this hour been ingested?". Here memory is bounded by ``block``
    regardless of how large the store grows.

    Every window not yet satisfied is carried into the next block, so one pass answers
    the whole list, and the scan stops early once all of them are.
    """
    answers = [False] * len(windows)
    if not windows:
        return answers

    # STORE_READ_ERRORS is a tuple, so it is unpacked rather than nested: a nested tuple
    # makes `except` raise TypeError instead of catching anything.
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
        array = group[append_dim]
    except (*STORE_READ_ERRORS, KeyError, zarr.errors.GroupNotFoundError) as exc:
        if has_committed_data(repo):
            raise StoreReadError(
                f"store holds committed data but its {append_dim!r} coordinate could not "
                f"be read ({type(exc).__name__}: {exc}). Refusing to report it as empty."
            ) from exc
        logger.debug(f"point store is empty ({type(exc).__name__})")
        return answers

    total = int(array.shape[0])
    if total == 0:
        return answers

    attrs = dict(array.attrs)
    bounds = [
        (np.datetime64(naive_utc(s), "ns"), np.datetime64(naive_utc(e), "ns")) for s, e in windows
    ]
    stored = _marker_range(array, total)
    if stored is not None:
        # Windows wholly outside the stored range are empty: no need to read the coordinate.
        inside = [i for i, (lo, hi) in enumerate(bounds) if hi > stored[0] and lo <= stored[1]]
        if not inside:
            return answers
        bounds = [bounds[i] for i in inside]
        scanned = _scan(array, attrs, bounds, total, block)
        for i, found in zip(inside, scanned):
            answers[i] = found
        return answers
    answers = _scan(array, attrs, bounds, total, block)
    return answers


def _scan(array, attrs: dict, bounds: list, total: int, block: int) -> List[bool]:
    """Whether each ``[lo, hi)`` bound holds a stored time, scanning the coordinate in blocks.

    Each block is sorted once and every open window is answered by two binary searches:
    ``[lo, hi)`` holds a stamp exactly when fewer stamps are below ``lo`` than below ``hi``.
    Comparing the whole block against each window instead cost windows x rows per block;
    for the MADIS backfill (7,675 open days against 178 M rows) that was ~1.3 h per restart.
    """
    if not bounds:
        return []
    answers = np.zeros(len(bounds), dtype=bool)
    lows = np.array([lo for lo, _ in bounds], dtype="datetime64[ns]")
    highs = np.array([hi for _, hi in bounds], dtype="datetime64[ns]")
    for offset in range(0, total, block):
        stamps = _decode_block(np.asarray(array[offset : offset + block]), attrs)
        # NaT matches no window (every comparison with it is False), so it is dropped
        # rather than sorted to the end where it would count as above every bound.
        stamps = np.sort(stamps[~np.isnat(stamps)])
        pending = np.flatnonzero(~answers)
        found = np.searchsorted(stamps, highs[pending], side="left") > np.searchsorted(
            stamps, lows[pending], side="left"
        )
        answers[pending[found]] = True
        if answers.all():
            break
    return answers.tolist()


class PointObservationProvider(BaseProvider):
    """A :class:`~planetary_datasets.base.BaseProvider` for ragged point archives.

    Subclasses set :attr:`partition_freq` to the pandas offset alias describing how much
    time one partition covers (``"h"`` for the hourly OpenSky archives, ``"MS"`` for the
    monthly OSMC pulls) alongside the usual :attr:`name` and :attr:`store_prefix`.
    """

    #: Pandas offset alias for the span of a single partition.
    partition_freq: str = "h"
    #: Realign an appended partition to the stored chunk boundaries; needed when partitions
    #: are not a whole number of chunks long.
    align_chunks: bool = False
    #: zstd level the store's arrays are created with; lower is much cheaper for dense floats.
    clevel: int = 9
    #: Chunk length along the append dimension, fixed when the store is created.
    chunk_rows: int | None = None
    #: Dimension a new store's rows run along: None keeps them on an indexed
    #: :attr:`append_dim`; ``"observation"`` (:data:`~planetary_datasets.common.row_dim.ROW_DIM`)
    #: puts them on an unindexed one, so opening the store reads no index. A store that
    #: exists is appended along whichever dimension it already uses.
    row_dim: str | None = None

    def partition_bounds(self, it) -> tuple[pd.Timestamp, pd.Timestamp]:
        """The half-open ``[start, end)`` window covered by partition ``it``."""
        return partition_bounds(it, self.partition_freq)

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Return the partitions whose window holds no observations yet.

        One bounded-memory pass over the stored coordinate answers the whole list, so
        this costs the same whether Dagster asks about one partition or a year of them.
        """
        desired = list(desired)
        windows = [self.partition_bounds(it) for it in desired]
        covered = stored_windows(self.get_icechunk_repo(), windows, append_dim=self.append_dim)
        return [it for it, done in zip(desired, covered) if not done]

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the window without per-timestamp deduplication."""
        count = processed[self.append_dim].size if self.append_dim in processed.coords else 0
        first = np.atleast_1d(processed[self.append_dim].values)[0] if count else "nothing"
        return append_point_observations(
            repo,
            processed,
            append_dim=self.append_dim,
            message=f"{self.name}: {count} observations from {first}",
            align_chunks=self.align_chunks,
            clevel=self.clevel,
            chunk_rows=self.chunk_rows,
            row_dim=self.row_dim,
        )

    def local_dir(self, *parts: str) -> pathlib.Path:
        """A directory under the configured data directory, created on demand."""
        path = self.config.data_dir.joinpath(*parts)
        path.mkdir(parents=True, exist_ok=True)
        return path
