"""Time-range markers on point stores: restarts skip windows outside the stored range."""

from __future__ import annotations

import numpy as np
import pandas as pd
import xarray as xr
import zarr

from planetary_datasets.providers.observations import _points


def day(date: str, rows: int = 3) -> xr.Dataset:
    times = pd.date_range(date, periods=rows, freq="h")
    return xr.Dataset({"v": ("time", np.arange(rows, dtype="float32"))}, coords={"time": times})


def make_repo(local_config):
    from planetary_datasets.base import BaseProvider

    class P(_points.PointObservationProvider):
        name = "marker_test"
        store_prefix = "test/marker_test.icechunk"
        append_dim = "time"
        partition_freq = "D"

        def fetch(self, it, temp_dir=None, **kwargs):
            return []

        def process(self, input_files, it, temp_dir=None, **kwargs):
            return day(str(it.date()))

    assert issubclass(P, BaseProvider)
    return P()


def test_markers_follow_appends_and_answer_windows(local_config):
    provider = make_repo(local_config)
    repo = provider.get_icechunk_repo()
    for date in ("2024-03-01", "2024-03-02"):
        assert _points.append_point_observations(repo, day(date))
    array = zarr.open_group(repo.readonly_session("main").store, mode="r")["time"]
    marker = array.attrs[_points.MARKER_KEY]
    assert marker["rows"] == 6 and marker["first"].startswith("2024-03-01T00")
    assert marker["last"].startswith("2024-03-02T02")
    windows = [(pd.Timestamp(d), pd.Timestamp(d) + pd.Timedelta(1, "D")) for d in
               ("2024-02-29", "2024-03-01", "2024-03-02", "2024-03-03")]
    assert _points.stored_windows(repo, windows) == [False, True, True, False]


def test_marker_is_ignored_when_rows_do_not_match(local_config):
    provider = make_repo(local_config)
    repo = provider.get_icechunk_repo()
    _points.append_point_observations(repo, day("2024-03-01"))
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+")["time"].attrs[_points.MARKER_KEY] = {
        "first": "2024-03-01T00:00:00",
        "last": "2024-03-01T02:00:00",
        "rows": 99,
    }
    session.commit("stale marker")
    window = [(pd.Timestamp("2024-03-01"), pd.Timestamp("2024-03-02"))]
    assert _points.stored_windows(repo, window) == [True]
