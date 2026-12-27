"""The time_range stamping script on a small local point store."""

from __future__ import annotations

import importlib.util
import json
import pathlib
import sys

import numpy as np
import pandas as pd
import xarray as xr
import pytest
import zarr
from loguru import logger

from planetary_datasets.providers.observations import _points

SCRIPT = pathlib.Path(__file__).parents[1] / "scripts" / "stamp_time_range.py"


class Provider(_points.PointObservationProvider):
    name = "stamp_test"
    store_prefix = "test/stamp_test.icechunk"
    append_dim = "time"
    partition_freq = "D"

    def fetch(self, it, temp_dir=None, **kwargs):
        return []

    def process(self, input_files, it, temp_dir=None, **kwargs):
        raise NotImplementedError


def test_stamp_writes_a_matching_marker(local_config, monkeypatch):
    repo = Provider().get_icechunk_repo()
    # A store from before markers existed: write the rows, then drop the marker the writer left.
    for date in ("2024-03-01", "2024-03-02"):
        times = pd.date_range(date, periods=3, freq="h")
        _points.append_point_observations(
            repo, xr.Dataset({"v": ("time", np.arange(3.0))}, coords={"time": times})
        )
    session = repo.writable_session("main")
    del zarr.open_group(session.store, mode="r+")["time"].attrs[_points.MARKER_KEY]
    session.commit("drop marker")
    spec = importlib.util.spec_from_file_location("stamp", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(sys, "argv", ["stamp", f"{__name__}:Provider"])
    monkeypatch.setitem(sys.modules, __name__, sys.modules[__name__])
    module.main()
    array = zarr.open_group(repo.readonly_session("main").store, mode="r")["time"]
    marker = json.loads(array.attrs[_points.MARKER_KEY])
    assert marker["rows"] == 6 and marker["last"].startswith("2024-03-02T02")


def load_script():
    spec = importlib.util.spec_from_file_location("stamp", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_empty_store_is_skipped(local_config, monkeypatch):
    Provider().get_icechunk_repo()
    monkeypatch.setattr(sys, "argv", ["stamp", f"{__name__}:Provider"])
    monkeypatch.setitem(sys.modules, __name__, sys.modules[__name__])
    messages = []
    sink = logger.add(messages.append, format="{message}")
    try:
        load_script().main()  # must not raise
    finally:
        logger.remove(sink)
    assert any("nothing to stamp" in str(m) for m in messages)
    with pytest.raises(zarr.errors.GroupNotFoundError):
        zarr.open_group(Provider().get_icechunk_repo().readonly_session("main").store, mode="r")


def test_nat_times_never_make_a_nat_marker(local_config, monkeypatch):
    repo = Provider().get_icechunk_repo()
    times = pd.date_range("2024-03-01", periods=3, freq="h").values.copy()
    times[1] = np.datetime64("NaT", "ns")
    _points.append_point_observations(
        repo, xr.Dataset({"v": ("time", np.arange(3.0))}, coords={"time": times})
    )
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+")["time"].attrs.pop(_points.MARKER_KEY, None)
    session.commit("drop marker")
    monkeypatch.setattr(sys, "argv", ["stamp", f"{__name__}:Provider", "--allow-unsorted"])
    monkeypatch.setitem(sys.modules, __name__, sys.modules[__name__])
    load_script().main()
    array = zarr.open_group(repo.readonly_session("main").store, mode="r")["time"]
    marker = json.loads(array.attrs[_points.MARKER_KEY])
    assert "NaT" not in marker["first"] + marker["last"]
    assert marker["rows"] == 3 and marker["first"].startswith("2024-03-01T00")


def test_old_dict_form_marker_is_still_read(local_config):
    repo = Provider().get_icechunk_repo()
    _points.append_point_observations(
        repo,
        xr.Dataset(
            {"v": ("time", np.arange(3.0))},
            coords={"time": pd.date_range("2024-03-01", periods=3, freq="h")},
        ),
    )
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+")["time"].attrs[_points.MARKER_KEY] = {
        "first": "2024-03-01T00:00:00",
        "last": "2024-03-01T02:00:00",
        "rows": 3,
    }
    session.commit("dict marker")
    # The stored data are three hours of 2024-03-01. A marker claiming a wider range makes a
    # window the data do not cover look occupied, which shows the marker is what answers.
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+")["time"].attrs[_points.MARKER_KEY] = {
        "first": "2024-03-01T00:00:00",
        "last": "2024-03-10T00:00:00",
        "rows": 3,
    }
    session.commit("dict marker, wider range")

    def no_scan(*args, **kwargs):
        raise AssertionError("the coordinate was scanned")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(_points, "_scan", no_scan)
        outside = [(pd.Timestamp("2024-03-11"), pd.Timestamp("2024-03-12"))]
        assert _points.stored_windows(repo, outside) == [False]
        with pytest.raises(AssertionError, match="scanned"):
            _points.stored_windows(repo, [(pd.Timestamp("2024-03-05"), pd.Timestamp("2024-03-06"))])


def test_all_nat_store_gets_no_marker(local_config, monkeypatch):
    repo = Provider().get_icechunk_repo()
    _points.append_point_observations(
        repo,
        xr.Dataset(
            {"v": ("time", np.arange(3.0))},
            coords={"time": pd.date_range("2024-03-01", periods=3, freq="h")},
        ),
    )
    session = repo.writable_session("main")
    zarr.open_group(session.store, mode="r+")["time"].attrs.pop(_points.MARKER_KEY, None)
    session.commit("drop marker")
    module = load_script()
    # the coordinate reads back as all NaT (e.g. a store whose times could not be decoded)
    monkeypatch.setattr(module, "read_time", lambda array: np.full(3, np.datetime64("NaT", "ns")))
    monkeypatch.setattr(sys, "argv", ["stamp", f"{__name__}:Provider", "--allow-unsorted"])
    monkeypatch.setitem(sys.modules, __name__, sys.modules[__name__])
    module.main()
    array = zarr.open_group(repo.readonly_session("main").store, mode="r")["time"]
    assert _points.MARKER_KEY not in array.attrs
