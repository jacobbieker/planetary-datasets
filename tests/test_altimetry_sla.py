"""NASA-SSH along-track daily file reading: a synthetic file, no network."""

from __future__ import annotations

import h5py
import numpy as np

from planetary_datasets.providers.polar import altimetry_sla as alt


def test_read_day_sorts_and_keeps_every_variable(tmp_path):
    """Observations come back in time order with all variables and no correction applied."""
    path = tmp_path / "day.nc"
    n = 5
    with h5py.File(path, "w") as f:
        t = f.create_dataset("time", data=np.array([30.0, 10.0, 20.0, 50.0, 40.0]))
        t.attrs["units"] = "seconds since 1990-01-01"
        for name in alt.FLOAT_VARS:
            f.create_dataset(
                name, data=np.arange(n, dtype="float64") + (np.nan if name == "oer" else 0)
            )
        f.create_dataset("latitude", data=np.arange(n, dtype="float32"))
        f.create_dataset("longitude", data=np.arange(n, dtype="float32"))
        for name in alt.INT_VARS:
            f.create_dataset(name, data=np.arange(n, dtype="int32"))
        f.create_dataset("source_flag", data=np.ones((n, 15), dtype="int8"))
    ds = alt.read_day(path)
    assert (np.diff(ds["time"].values.astype("int64")) > 0).all()
    assert ds["ssha"].values.tolist() == [1.0, 2.0, 0.0, 4.0, 3.0]
    assert ds["source_flag"].shape == (5, 15)
    assert set(alt.FLOAT_VARS) <= set(ds.data_vars)


def test_store_attrs_carry_licence_and_attribution():
    assert {"license", "attribution", "source_url"} <= set(alt.ATTRS)
