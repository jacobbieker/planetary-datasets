"""Offline tests for the dated-snapshot register helper."""

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.assets._register import (
    DIM,
    RegisterProvider,
    frame_to_dataset,
)


class _Toy(RegisterProvider):
    name = "toy-register"
    store_prefix = "bkr/obs/energy/toy.icechunk"
    frames: dict = {}

    def fetch(self, it, temp_dir=None, **kwargs):
        return ["x"] if self.partition_bounds(it)[0] in self.frames else []

    def process(self, input_files, it, temp_dir=None, **kwargs):
        month = self.partition_bounds(it)[0]
        return frame_to_dataset(self.frames[month], month, {"license": "test"}, {"mw": "MW"})


def _frame(names, mw):
    return pd.DataFrame(
        {
            "name": names,
            "mw": mw,
            "since": pd.to_datetime(["2020-01-01"] * len(names)),
            "n": np.arange(len(names)),
        }
    )


def test_frame_to_dataset_types_and_missing():
    frame = _frame(["a", None], [1.5, np.nan])
    ds = frame_to_dataset(frame, pd.Timestamp("2026-10-01"), {"license": "x"}, {"mw": "MW"})
    assert ds.sizes[DIM] == 2 and (ds[DIM].values == np.datetime64("2026-10-01")).all()
    assert ds["name"].values.tolist() == ["a", ""]
    assert ds["mw"].dtype == "float64" and ds["mw"].attrs["units"] == "MW"
    assert ds["since"].dtype.kind == "M" and ds["n"].dtype == "int64"
    assert ds.attrs["license"] == "x"


def test_snapshots_append_and_read_back(local_config):
    t = _Toy()
    t.frames = {
        pd.Timestamp("2026-01-01"): _frame(["a", "b"], [1.0, 2.0]),
        pd.Timestamp("2026-04-01"): _frame(["a", "b", "c"], [1.0, 2.0, 3.0]),
    }
    assert t.run_partition(pd.Timestamp("2026-04-01"))  # out of order is fine
    assert t.run_partition(pd.Timestamp("2026-01-01"))
    assert not t.run_partition(pd.Timestamp("2026-01-01"))  # already stored
    assert not t.run_partition(pd.Timestamp("2026-07-01"))  # no release
    assert len(t.read()) == 3 and t.read()["snapshot_date"].iloc[0] == pd.Timestamp("2026-04-01")
    first = t.read("2026-01-01")
    assert first["name"].tolist() == ["a", "b"] and first["mw"].sum() == 3.0
    with pytest.raises(KeyError):
        t.read("2025-01-01")
