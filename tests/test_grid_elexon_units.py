"""Elexon per-BM-unit BOAV and BOALF stores, offline."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.grid import elexon_units as u

REF = u.reference_table(
    [
        {"elexonBmUnit": "T_A-1", "gspGroupId": "_N", "fuelType": "WIND", "leadPartyName": "Alpha"},
        {"elexonBmUnit": "E_B", "gspGroupId": "_C", "fuelType": None, "leadPartyName": "Beta"},
    ]
)


def boav(unit, period, acc, volume, start="2024-06-30T23:00:00Z", date="2024-07-01"):
    return {
        "settlementDate": date,
        "settlementPeriod": period,
        "startTime": start,
        "bmUnit": unit,
        "bmUnitType": "T",
        "leadPartyName": "Alpha",
        "nationalGridBmUnit": "NG-" + unit,
        "acceptanceId": acc,
        "acceptanceDuration": "S",
        "totalVolumeAccepted": volume,
    }


def test_boav_merges_sides_and_drops_zero_rows():
    offer = [boav("T_A-1", 1, 7, 2.0), boav("E_B", 1, 8, 0.0), boav("E_B", 1, 9, 0.0)]
    bid = [boav("T_A-1", 1, 7, 0.0), boav("E_B", 1, 8, -1.5), boav("E_B", 1, 9, 0.0)]
    ds = u.build_boav_dataset(
        pd.Timestamp("2024-06-30 23:00"), pd.Timestamp("2024-07-31 23:00"), bid, offer, REF
    )
    assert ds.sizes["time"] == 2
    rows = dict(
        zip(ds["bm_unit"].values, zip(ds["offer_volume_mwh"].values, ds["bid_volume_mwh"].values))
    )
    assert rows["T_A-1"] == (2.0, 0.0) and rows["E_B"] == (0.0, -1.5)
    assert set(ds["gsp_group"].values) == {"_N", "_C"}
    assert ds["time"].values[0] == np.datetime64("2024-06-30T23:00")
    assert "Elexon" in ds.attrs["license"] and "boundary_note" in ds.attrs


def test_boav_clips_to_window_and_survives_empty_side():
    rows = [
        boav("T_A-1", 1, 1, 1.0),
        boav("T_A-1", 3, 2, 1.0, start="2024-08-01T00:00:00Z", date="2024-08-01"),
    ]
    ds = u.build_boav_dataset(
        pd.Timestamp("2024-06-30 23:00"), pd.Timestamp("2024-08-01"), [], rows, REF
    )
    assert ds.sizes["time"] == 1 and float(ds["bid_volume_mwh"][0]) == 0.0


def boalf(acc, unit, frm, level_from, level_to):
    return {
        "settlementDate": "2024-07-01",
        "settlementPeriodFrom": 1,
        "settlementPeriodTo": 2,
        "timeFrom": frm,
        "timeTo": "2024-07-01T01:00:00Z",
        "levelFrom": level_from,
        "levelTo": level_to,
        "acceptanceNumber": acc,
        "acceptanceTime": "2024-07-01T00:10:00Z",
        "deemedBoFlag": False,
        "soFlag": True,
        "amendmentFlag": "ORI",
        "storFlag": False,
        "rrFlag": False,
        "nationalGridBmUnit": "NG",
        "bmUnit": unit,
    }


def test_boalf_dedups_legs_and_attaches_reference():
    rows = [
        boalf(5, "T_A-1", "2024-07-01T00:30:00Z", 10, 20),
        boalf(5, "T_A-1", "2024-07-01T00:30:00Z", 10, 20),
        boalf(5, "T_A-1", "2024-07-01T00:45:00Z", 20, 30),
        boalf(6, "X_UNKNOWN", "2024-07-01T00:20:00Z", 0, 5),
    ]
    ds = u.build_boalf_dataset(pd.Timestamp("2024-07-01"), pd.Timestamp("2024-08-01"), rows, REF)
    assert ds.sizes["time"] == 3
    assert list(ds["bm_unit"].values) == ["X_UNKNOWN", "T_A-1", "T_A-1"]
    assert list(ds["gsp_group"].values) == ["", "_N", "_N"]
    assert ds["so_flag"].values.tolist() == [1, 1, 1]
    assert ds["level_to_mw"].values.tolist() == [5.0, 20.0, 30.0]


def test_provider_writes_and_skips_unfinished_month(local_config, tmp_path):
    prov = u.ElexonBoalfProvider()
    assert prov.partition_bounds(pd.Timestamp("2024-07-01")) == (
        pd.Timestamp("2024-07-01"),
        pd.Timestamp("2024-08-01"),
    )
    assert prov.fetch(pd.Timestamp.now().normalize().replace(day=1), tmp_path) == []
    ds = u.build_boalf_dataset(
        pd.Timestamp("2024-07-01"),
        pd.Timestamp("2024-08-01"),
        [boalf(5, "T_A-1", "2024-07-01T00:30:00Z", 1, 2)],
        REF,
    )
    repo = prov.get_icechunk_repo()
    assert prov.write_to_icechunk(repo, ds)
    assert prov.missing_timesteps([pd.Timestamp("2024-07-01"), pd.Timestamp("2024-08-01")]) == [
        pd.Timestamp("2024-08-01")
    ]


def test_boav_days_include_the_next_settlement_date():
    prov = u.ElexonBoavProvider()
    days = prov._days(pd.Timestamp("2025-07-01"), pd.Timestamp("2025-08-01"))
    assert days[0] == pd.Timestamp("2025-06-30") and days[-1] == pd.Timestamp("2025-08-01")


def test_boav_coverage_check_flags_a_missing_last_hour():
    start, end = pd.Timestamp("2025-07-01"), pd.Timestamp("2025-07-02")
    full = pd.date_range(start, end, freq="30min", inclusive="left")
    short = xr.Dataset(coords={"time": full[:-2]})
    u.check_boav_coverage("t", start, end, xr.Dataset(coords={"time": full}))
    with pytest.raises(u.IncompleteMonthError):
        u.check_boav_coverage("t", start, end, short)
