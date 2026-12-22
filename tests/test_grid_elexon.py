"""Elexon BMRS: windowing, wind curtailment and the assembled month, offline."""

from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.grid.elexon import (
    ATTRIBUTION,
    FUELS,
    ElexonProvider,
    IncompleteMonthError,
    to_dataset,
    wind_curtailment,
    wind_units,
    windows,
)


def test_windows_cover_range_in_at_most_seven_days():
    spans = list(windows(pd.Timestamp("2024-01-01"), pd.Timestamp("2024-02-01")))
    assert spans[0] == (pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-07"))
    assert spans[-1] == (pd.Timestamp("2024-01-29"), pd.Timestamp("2024-01-31"))
    assert all((hi - lo).days <= 6 for lo, hi in spans)
    assert sum((hi - lo).days + 1 for lo, hi in spans) == 31


def test_wind_units_and_curtailment_sign():
    ref = [
        {"elexonBmUnit": "W1", "fuelType": "WIND"},
        {"elexonBmUnit": "G1", "fuelType": "CCGT"},
    ]
    units = wind_units(ref)
    assert units == {"W1"}
    rows = [
        {"bmUnit": "W1", "startTime": "2024-01-01T00:00:00Z", "totalVolumeAccepted": -3.0},
        {"bmUnit": "W1", "startTime": "2024-01-01T00:00:00Z", "totalVolumeAccepted": -1.5},
        {"bmUnit": "G1", "startTime": "2024-01-01T00:00:00Z", "totalVolumeAccepted": -9.0},
    ]
    series = wind_curtailment(rows, units)
    assert series[pd.Timestamp("2024-01-01 00:00")] == 4.5


def month(start="2024-02-01", end="2024-03-01"):
    times = pd.date_range(start, end, freq="30min", inclusive="left")
    fuel = [
        {"startTime": f"{t:%Y-%m-%dT%H:%M:%S}Z", "fuelType": f, "generation": 100}
        for t in times
        for f in ("WIND", "CCGT")
    ]
    demand = [
        {
            "startTime": f"{t:%Y-%m-%dT%H:%M:%S}Z",
            "initialDemandOutturn": 20000,
            "initialTransmissionSystemDemandOutturn": 25000,
        }
        for t in times
    ]
    return demand, fuel


def test_to_dataset_places_values_and_marks_missing_fuels_nan():
    demand, fuel = month()
    ds = to_dataset(
        pd.Timestamp("2024-02-01"), pd.Timestamp("2024-03-01"), demand, fuel, pd.Series(dtype=float)
    )
    assert ds.sizes == {"time": 29 * 48, "fuel": len(FUELS)}
    assert ds["indo"].notnull().all() and ds["itsdo"].values[0] == 25000
    assert ds["fuelhh"].sel(fuel="WIND").notnull().all()
    assert ds["fuelhh"].sel(fuel="NUCLEAR").isnull().all()
    assert ds["wind_curtailment_mwh"].isnull().all()
    assert (
        "Elexon Limited" in ds.attrs["attribution"]
        and ATTRIBUTION.split("{")[0] in ds.attrs["attribution"]
    )


def test_unknown_fuel_dropped():
    demand, fuel = month()
    fuel.append({"startTime": "2024-02-01T00:00:00Z", "fuelType": "FUSION", "generation": 1})
    ds = to_dataset(
        pd.Timestamp("2024-02-01"), pd.Timestamp("2024-03-01"), demand, fuel, pd.Series(dtype=float)
    )
    assert "FUSION" not in set(ds["fuel"].values)


def test_process_rejects_short_month(tmp_path):
    demand, fuel = month()
    fuel = fuel[: len(fuel) // 2]
    path = tmp_path / "m.json"
    path.write_text(json.dumps({"demand": demand, "fuelhh": fuel, "boav": []}))
    with pytest.raises(IncompleteMonthError):
        ElexonProvider().process([str(path)], pd.Timestamp("2024-02-01"))


def test_process_complete_month(tmp_path):
    demand, fuel = month()
    boav = [{"bmUnit": "W1", "startTime": "2024-02-01T00:00:00Z", "totalVolumeAccepted": -2.0}]
    path = tmp_path / "m.json"
    path.write_text(
        json.dumps({"demand": demand, "fuelhh": fuel, "boav": boav, "boav_days": ["2024-02-01"]})
    )
    ds = ElexonProvider().process([str(path)], pd.Timestamp("2024-02-01"))
    curtail = ds["wind_curtailment_mwh"].values
    assert curtail[0] == 2.0 and curtail[1] == 0.0 and np.isnan(curtail[48])


def test_before_history_fetch_returns_nothing():
    assert ElexonProvider().fetch(pd.Timestamp("2010-05-01")) == []


def test_small_source_gaps_tolerated(tmp_path):
    demand, fuel = month()
    fuel = [r for r in fuel if r["startTime"] != "2024-02-10T12:00:00Z"]
    path = tmp_path / "m.json"
    path.write_text(json.dumps({"demand": demand, "fuelhh": fuel, "boav": []}))
    ds = ElexonProvider().process([str(path)], pd.Timestamp("2024-02-01"))
    assert ds["fuelhh"].sel(fuel="WIND").isnull().sum() == 1
