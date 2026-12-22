"""Dated snapshots of an asset register, stored as one ragged table per store.

A register (planning database, unit register, ...) changes between releases, so each release is
appended whole as a ``snapshot_date`` slice: every row carries its release date in the
``snapshot_date`` coordinate (repeated per row), and installed capacity at any date is rebuilt
from one snapshot's own commissioning dates or by comparing snapshots. Appends only; a
snapshot already present is skipped.
"""

from __future__ import annotations

import pathlib
from typing import Mapping

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.store import quiet_timedelta_decoding
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    naive_utc,
)

DIM = "snapshot_date"


def frame_to_dataset(
    frame: pd.DataFrame,
    snapshot: pd.Timestamp,
    attrs: Mapping[str, str],
    units: Mapping[str, str] | None = None,
    float32: tuple[str, ...] = (),
) -> xr.Dataset:
    """Table -> dataset on the ragged ``snapshot_date`` dimension.

    Args:
        frame: One snapshot, one row per asset.
        snapshot: Release date, set on every row.
        attrs: Store attributes (``license``, ``source``, ``source_url``, ``citation``, ...).
        units: Column -> ``units`` attribute.
        float32: Float columns stored as float32 (others float64).

    Returns:
        Text columns become variable-length strings (missing -> ""), dates ``datetime64[ns]``,
        floats float64 or float32, integers int64, booleans bool.
    """
    stamp = naive_utc(snapshot).to_datetime64().astype("datetime64[ns]")
    data = {}
    for col in frame.columns:
        values = frame[col]
        kind = values.dtype.kind
        if kind == "M":
            arr = values.to_numpy("datetime64[ns]")
        elif kind == "f":
            arr = values.to_numpy("float32" if col in float32 else "float64")
        elif kind in "iu":
            arr = values.to_numpy("int64")
        elif kind == "b":
            arr = values.to_numpy(bool)
        else:
            arr = values.astype(object).where(values.notna(), "").astype(str).to_numpy(object)
        data[col] = (DIM, arr)
    ds = xr.Dataset(data, coords={DIM: np.full(len(frame), stamp, dtype="datetime64[ns]")})
    for col, unit in (units or {}).items():
        if col in ds:
            ds[col].attrs["units"] = unit
    ds.attrs = dict(attrs)
    return ds


class RegisterProvider(PointObservationProvider):
    """Base for registers appended as dated snapshots; one partition per release month.

    Subclasses set ``name``, ``store_prefix`` and implement ``fetch`` (``[]`` when the
    release for the partition's month is not available) and ``process``.
    """

    append_dim = DIM
    partition_freq = "MS"

    def read(self, snapshot: str | pd.Timestamp | None = None) -> pd.DataFrame:
        """One snapshot as a table (the latest by default)."""
        session = self.get_icechunk_repo().readonly_session("main")
        with quiet_timedelta_decoding():
            ds = xr.open_zarr(session.store, consolidated=False)
        dates = ds[DIM].values
        want = dates.max() if snapshot is None else np.datetime64(naive_utc(snapshot), "ns")
        rows = np.flatnonzero(dates == want)
        if rows.size == 0:
            raise KeyError(f"no snapshot {want} in {self.store_prefix}")
        sub = ds.isel({DIM: slice(int(rows[0]), int(rows[-1]) + 1)}).load()
        out = sub.to_dataframe().reset_index(drop=True)
        return out.assign(**{DIM: want})

    @staticmethod
    def scratch(temp_dir: pathlib.Path | None, name: str) -> pathlib.Path:
        """A ``temp_dir`` (or a fresh temporary) path for a download."""
        import tempfile

        base = pathlib.Path(temp_dir) if temp_dir else pathlib.Path(tempfile.mkdtemp())
        return base / name
