"""NESO constraint boundary stores: clock-change handling, frames and datasets, offline."""

from __future__ import annotations

import pandas as pd

from planetary_datasets.providers.grid import neso_constraints as n


def test_repeated_autumn_hour_is_told_apart_by_row_order():
    times = [
        "2025-10-26 00:30",
        "2025-10-26 01:00",
        "2025-10-26 01:00",
        "2025-10-26 01:30",
        "2025-10-26 01:30",
        "2025-10-26 02:00",
    ]
    utc = n.local_clock_to_utc(pd.Series(["ESTEX"] * 6), pd.Series(pd.to_datetime(times)))
    expected = [
        "2025-10-25 23:30",
        "2025-10-26 00:00",
        "2025-10-26 01:00",
        "2025-10-26 00:30",
        "2025-10-26 01:30",
        "2025-10-26 02:00",
    ]
    assert list(utc) == list(pd.to_datetime(expected))


def test_clock_change_gaps_and_lone_repeated_times_are_dropped():
    clock = pd.Series(pd.to_datetime(["2025-03-30 00:30", "2025-03-30 01:30", "2025-10-26 01:00"]))
    utc = n.local_clock_to_utc(pd.Series(["A"] * 3), clock)
    assert utc.iloc[0] == pd.Timestamp("2025-03-30 00:30")
    assert pd.isna(utc.iloc[1]) and pd.isna(utc.iloc[2])


def test_read_limits_dedups_and_builds_dataset(tmp_path):
    path = tmp_path / "limits.csv"
    path.write_text(
        "Constraint Group,Date_ Time GMT_BST,Limit_MW,Flow_MW\n"
        "ESTEX,2025-07-01T00:00:00,3950,894\n"
        "ESTEX,2025-07-01T00:00:00,3950,894\n"
        "SCOTEX,2025-07-01T00:30:00,6200,\n"
    )
    rows = n.read_limits(path)
    assert len(rows) == 2
    ds = n.build_limits_dataset(
        pd.Timestamp("2025-06-30 23:00"), pd.Timestamp("2025-07-31 23:00"), rows
    )
    assert list(ds["constraint_group"].values) == ["ESTEX", "SCOTEX"]
    assert ds["time"].values[0] == pd.Timestamp("2025-06-30 23:00").to_datetime64()
    assert float(ds["limit_mw"][1]) == 6200.0 and pd.isna(float(ds["flow_mw"][1]))
    assert "Supported by National Energy SO Open Data" in ds.attrs["attribution"]


def test_costs_use_local_midnight_and_handle_mixed_types(tmp_path):
    path = tmp_path / "costs.csv"
    path.write_text(
        "Settlement Date,Constraint Group,Daily Cost GBP\n2025-07-01,ESTEX,19801\n2025-07-01,SSE-SP,12.5\n"
    )
    rows = n.read_costs(path)
    ds = n.build_costs_dataset(
        pd.Timestamp("2025-06-30 23:00"), pd.Timestamp("2025-07-31 23:00"), rows
    )
    assert ds.sizes["time"] == 2 and float(ds["cost_gbp"].sum()) == 19813.5
    assert ds["time"].values[0] == pd.Timestamp("2025-06-30 23:00").to_datetime64()


def test_congestion_long_rows_keep_publication_vintages(tmp_path):
    path = tmp_path / "otf.csv"
    cols = ["Publication Date", "Data Date"] + [
        f"{p}_{k}" for p in n.CONGESTION_BOUNDARIES for k in ("Actual", "Forecast")
    ]
    row = ["2026-06-24", "2025-12-26"] + [100.0, 110.0] * len(n.CONGESTION_BOUNDARIES)
    path.write_text(",".join(cols) + "\n" + ",".join(map(str, row)) + "\n")
    rows = n.read_congestion(path)
    assert len(rows) == len(n.CONGESTION_BOUNDARIES)
    ds = n.build_congestion_dataset(pd.Timestamp("2026-06-01"), pd.Timestamp("2026-07-01"), rows)
    assert ds.sizes["time"] == 11 and set(ds["boundary"].values) == set(
        n.CONGESTION_BOUNDARIES.values()
    )
    assert float(ds["forecast_mw"][0]) == 110.0


def test_unfinished_month_is_skipped(local_config, tmp_path):
    prov = n.NesoConstraintLimitsProvider()
    assert prov.fetch(pd.Timestamp.now().normalize().replace(day=1), tmp_path) == []


def test_limits_accept_the_recorded_partial_month():
    provider = n.NesoConstraintLimitsProvider.__new__(n.NesoConstraintLimitsProvider)
    assert provider.accepted_partial_months == {"2023-11": ["2023-11-30"]}
