"""Stores of values on ``observation``, each pointing at a row of a ``series`` table.

The layout shared by the AQS and AirNow stores: one group per kind of row, each flat
with three growing dimensions,

* ``observation`` -- ``time``, ``series_index`` (row on ``series``) and the values,
* ``series`` -- one row per distinct series, keyed by ``series_key``, written when first
  seen and never changed,
* ``day`` -- ``day_date``, ``day_start`` and ``day_count`` of each UTC day of each write,
  so a reader loads only the days asked for.
"""

from __future__ import annotations

from typing import Iterable, Mapping, Sequence

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr

from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc


def join_keys(rows: pd.DataFrame, names: Sequence[str]) -> pd.Series:
    """The ``names`` columns of each row joined into one string by ``|``.

    Coordinates are joined by ``repr`` so the key keeps every digit.
    """
    parts = [
        rows[name].map(repr) if name in ("latitude", "longitude") else rows[name].astype(str)
        for name in names
    ]
    key = parts[0]
    for part in parts[1:]:
        key = key + "|" + part
    return key


def stored_series(repo: icechunk.Repository, group: str) -> tuple[np.ndarray, int, bool]:
    """The group's ``series_key``, its length on ``observation`` and whether it exists."""
    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return np.array([], dtype=object), 0, False
    if "series_key" not in node:
        return np.array([], dtype=object), 0, False
    return np.asarray(node["series_key"][:], dtype=object), int(node["time"].shape[0]), True


def series_dataset(
    rows: pd.DataFrame,
    table: pd.DataFrame,
    codes: np.ndarray,
    stored_keys: np.ndarray,
    start: int,
    obs_columns: Iterable[str],
    series_columns: Iterable[str],
    what: str,
) -> xr.Dataset:
    """One write's rows in the layout, with the series new to the group.

    Args:
        rows: The values, with ``time`` and ``obs_columns``.
        table: The distinct series of ``rows``, with ``series_key`` and ``series_columns``.
        codes: Each row's position in ``table``.
        stored_keys: ``series_key`` as stored in the group, in order.
        start: The group's length on ``observation``, where these rows will begin.
        obs_columns: Columns kept per value, after ``time`` and ``series_index``.
        series_columns: Columns kept per series.
        what: Names the group in an error.

    Returns:
        Variables on ``observation`` (ordered by UTC day, then series, then time), on
        ``series`` (new series only) and on ``day``.

    Raises:
        ValueError: ``table`` repeats a series key.
    """
    known = pd.Index(stored_keys)
    new = table[~table["series_key"].isin(known)]
    index = known.append(pd.Index(new["series_key"]))
    if not index.is_unique:
        raise ValueError(f"{what}: duplicate series keys in the series table")
    series_index = index.get_indexer(table["series_key"]).astype("int32")[codes]
    times = rows["time"].to_numpy("datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    order = np.lexsort((times, series_index, days))
    day_dates, day_first, day_counts = np.unique(days[order], return_index=True, return_counts=True)
    obs = "observation"
    data = {"time": (obs, times[order]), "series_index": (obs, series_index[order])}
    for name in obs_columns:
        column = rows[name]
        if column.dtype.kind in "fiuM":
            data[name] = (obs, column.to_numpy()[order])
        else:
            data[name] = (obs, column.astype(str).to_numpy(object)[order])
    for name in series_columns:
        data[name] = ("series", new[name].to_numpy())
    data["day_date"] = ("day", day_dates)
    data["day_start"] = ("day", (start + day_first).astype("int64"))
    data["day_count"] = ("day", day_counts.astype("int64"))
    return xr.Dataset(data)


def describe(ds: xr.Dataset, descriptions: Mapping[str, Mapping[str, str]]) -> xr.Dataset:
    """``ds`` with each variable's attributes from ``descriptions``, in place."""
    for name, attrs in descriptions.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    return ds


def open_series(
    repo: icechunk.Repository,
    group: str,
    start,
    end,
    obs_columns: Sequence[str],
    series_columns: Sequence[str],
    select: Mapping[str, Sequence] | None = None,
    bbox: tuple[float, float, float, float] | None = None,
    lookback: pd.Timedelta = pd.Timedelta(0),
) -> xr.Dataset:
    """Values between two times, with their series' columns, as one table.

    Only the days that hold such times are read, through the ``day`` index.

    Args:
        repo: The store.
        group: Its group to read.
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        obs_columns: Value columns to read, after ``time`` and ``series_index``.
        series_columns: Series columns to attach to each value.
        select: Keep only series whose column (the key) is one of the given values.
        bbox: Keep only series inside ``(west, south, east, north)``, degrees.
        lookback: How much earlier than its ``day_date`` a row's time can be.

    Returns:
        A dataset on ``observation``, ordered by time.
    """
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    node = zarr.open_group(session.store, path=group, mode="r")
    store = xr.open_zarr(session.store, group=group, consolidated=False)
    days = store["day_date"].values
    first_day = np.datetime64(start.floor("D") - lookback.ceil("D"), "ns")
    wanted = (days >= first_day) & (days < np.datetime64(end, "ns"))
    first = np.asarray(node["day_start"][:])[wanted]
    count = np.asarray(node["day_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    obs = store[["time", "series_index", *obs_columns]]
    obs = obs.isel(observation=rows).load() if rows.size else obs.isel(observation=slice(0, 0))
    times = obs["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    series = store[list(series_columns)].load()
    index = obs["series_index"].values.astype("int64")
    for name, values in (select or {}).items():
        keep &= np.isin(series[name].values[index], list(values))
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = series["latitude"].values[index], series["longitude"].values[index]
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    obs = obs.isel(observation=np.flatnonzero(keep))
    attrs = series.isel(series=obs["series_index"].values.astype("int64")).rename(
        series="observation"
    )
    out = xr.merge([obs.drop_vars("series_index"), attrs], combine_attrs="override")
    return out.isel(observation=np.argsort(out["time"].values, kind="stable"))
