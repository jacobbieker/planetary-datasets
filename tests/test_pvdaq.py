"""Offline tests for the PVDAQ loader: a tiny Hive-partitioned Parquet tree laid out like OEDI's."""

from __future__ import annotations

import pandas as pd
import xarray as xr

from helpers import read_store
from planetary_datasets.providers.observations import pvdaq


def make_tree(root):
    t = pd.date_range("2020-06-01 10:00", periods=4, freq="5min")
    for sid, metrics in ((10, (1, 2)), (11, (3,))):
        d = root / "pvdata" / f"system_id={sid}" / "year=2020" / "month=6" / "day=1"
        d.mkdir(parents=True)
        rows = [(ti, m, float(10 * m + k)) for k, ti in enumerate(t) for m in metrics]
        rows.append((t[0], metrics[0], 99.0))  # duplicate timestamp: the last row wins
        pd.DataFrame(rows, columns=["measured_on", "metric_id", "value"]).to_parquet(
            d / "a.parquet"
        )
    (root / "metrics").mkdir()
    pd.DataFrame(
        {
            "system_id": [10, 10, 11],
            "metric_id": [1, 2, 3],
            "sensor_name": ["ac_power", "dc_power", "ac_power"],
            "common_name": ["AC power", "DC power", "AC power"],
            "raw_units": ["W"] * 3,
            "units": ["W"] * 3,
            "aggregation_type": ["avg"] * 3,
            "standard_name": ["ac_power__1", "dc_power__2", "ac_power__3"],
        }
    ).to_parquet(root / "metrics" / "m.parquet")
    for name in pvdaq.TABLES:
        (root / name).mkdir()
        pd.DataFrame(
            {"system_id": [10, 11], "site_id": [1, 2], "public_name": ["A", "B"]}
        ).to_parquet(root / name / "p.parquet")


def test_run_pivots_per_system_and_is_resumable(tmp_path, local_config):
    import zarr

    from planetary_datasets.config import get_config

    root = tmp_path / "pvdaq"
    make_tree(root)
    repo = get_config().icechunk_repo(pvdaq.STORE_PREFIX)
    assert pvdaq.system_ids(str(root)) == [10, 11]
    assert pvdaq.run(repo, root=str(root)) == 2
    assert pvdaq.run(repo, root=str(root)) == 0
    store = repo.readonly_session("main").store
    g = xr.open_zarr(store, group="system_10", consolidated=False)
    assert g.sizes["time"] == 4 and set(g.data_vars) == {"ac_power__1", "dc_power__2"}
    assert float(g.ac_power__1[0]) == 99.0 and float(g.dc_power__2[1]) == 21.0
    assert g.ac_power__1.attrs["units"] == "W" and g.attrs["license"] == "CC BY 4.0"
    assert "public_name" in g.attrs["system"]
    assert zarr.open_group(store, mode="r").attrs["license"] == "CC BY 4.0"
    assert read_store(repo).attrs["license"] == "CC BY 4.0"


def test_pivot_names_unknown_metric():
    long = pd.DataFrame(
        {"measured_on": pd.to_datetime(["2020-01-01"]), "metric_id": [7], "value": [1.0]}
    )
    ds = pvdaq.pivot(long, pd.DataFrame({"metric_id": [], "standard_name": []}))
    assert list(ds.data_vars) == ["metric__7"]
