"""CAISO load and fuel mix parsing and partitions, offline on synthetic reports."""

from __future__ import annotations

import numpy as np
import pandas as pd

from planetary_datasets.providers.grid import caiso
from planetary_datasets.providers.grid.caiso import (
    FUELS,
    ZONES,
    CaisoFuelMixProvider,
    CaisoLoadProvider,
    parse_fuel,
    parse_load,
)


def load_csv():
    rows = ["INTERVALSTARTTIME_GMT,TAC_AREA_NAME,MW"]
    for h in range(3):
        for zone, mw in (("CA ISO-TAC", 100), ("PGE-TAC", 40), ("BPAT", 9)):
            rows.append(f"2024-01-01T0{h}:00:00-00:00,{zone},{mw + h}")
    return "\n".join(rows) + "\n"


def fuel_csv(n=288):
    rows = ["Time," + ",".join(["Solar", "Wind", "Natural gas", "Imports"])]
    for i in range(n):
        rows.append(f"{i * 5 // 60:02d}:{i * 5 % 60:02d},{i},2,3,4")
    return "\n".join(rows) + "\n"


def test_parse_load_keeps_known_zones_on_hourly_axis():
    ds = parse_load(load_csv(), pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02"))
    assert ds.sizes == {"time": 24, "zone": len(ZONES)}
    assert ds["load"].sel(zone="CA ISO-TAC").values[:3].tolist() == [100, 101, 102]
    assert np.isnan(ds["load"].sel(zone="VEA-TAC").values).all()
    assert "California ISO" in ds.attrs["license"]


def test_parse_fuel_converts_pacific_labels_to_utc_and_pads_missing_fuels():
    ds = parse_fuel(fuel_csv(), pd.Timestamp("2024-01-15"))
    assert ds.sizes == {"time": 288, "fuel": len(FUELS)}
    assert ds["time"].values[0] == np.datetime64("2024-01-15T08:00")  # PST = UTC-8
    assert ds["generation"].sel(fuel="natural_gas").values[0] == 3
    assert np.isnan(ds["generation"].sel(fuel="coal").values).all()


def test_parse_fuel_drops_nonexistent_spring_forward_labels():
    ds = parse_fuel(fuel_csv(), pd.Timestamp("2024-03-10"))
    assert ds.sizes["time"] == 288 - 12  # 02:00-02:55 does not exist


def test_fuel_partition_merges_two_local_files_and_clips_to_the_utc_day(local_config, monkeypatch):
    texts = {"20240114": fuel_csv(), "20240115": fuel_csv()}

    class R:
        def __init__(self, text):
            self.text = text

    monkeypatch.setattr(
        caiso,
        "get",
        lambda url, *a, **k: R(texts[url.rsplit("/", 2)[-2]])
        if url.rsplit("/", 2)[-2] in texts
        else None,
    )
    provider = CaisoFuelMixProvider()
    assert provider.run_partition(pd.Timestamp("2024-01-15"))
    import xarray as xr

    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert ds.sizes["time"] == 288
    assert ds["time"].values[0] == np.datetime64("2024-01-15T00:00")
    assert not provider.run_partition(pd.Timestamp("2024-01-15"))


def test_load_fetch_waits_for_a_finished_month():
    assert CaisoLoadProvider().fetch(pd.Timestamp("2099-01-01")) == []
