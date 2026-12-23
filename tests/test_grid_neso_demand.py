"""NESO Historic Demand Data: date formats, settlement-time mapping, month cut, offline."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.grid.neso_demand import (
    ATTRIBUTION,
    VARIABLES,
    IncompleteMonthError,
    NesoDemandProvider,
    parse_dates,
    read_demand,
    to_dataset,
)

HEADER = "SETTLEMENT_DATE,SETTLEMENT_PERIOD,ND,TSD,IFA_FLOW,FORECAST_ACTUAL_INDICATOR\n"


def write_csv(path, rows):
    """rows: (date string, period, nd, flag) -> a yearly file."""
    path.write_text(HEADER + "".join(f"{d},{p},{nd},{nd + 5},-7,{f}\n" for d, p, nd, f in rows))
    return path


@pytest.mark.parametrize("text", ["2024-03-05", "05/03/2024", "05-Mar-2024", "05-Mar-24"])
def test_all_date_formats(text):
    assert parse_dates(pd.Series([text])).iloc[0] == pd.Timestamp("2024-03-05")


def test_summer_time_shifts_settlement_day_to_previous_utc_day(tmp_path):
    path = write_csv(tmp_path / "a.csv", [("2024-07-01", 1, 10, "A"), ("2024-07-01", 48, 11, "A")])
    rows = read_demand(path)
    assert list(rows["time"]) == [
        pd.Timestamp("2024-06-30 23:00"),
        pd.Timestamp("2024-07-01 22:30"),
    ]


def test_clock_change_days_have_46_and_50_periods(tmp_path):
    spring = [("2024-03-31", p, 1, "A") for p in range(1, 47)]
    autumn = [("2024-10-27", p, 1, "A") for p in range(1, 51)]
    rows = read_demand(write_csv(tmp_path / "a.csv", spring + autumn))
    assert rows["time"].is_unique
    assert rows["time"].iloc[45] == pd.Timestamp("2024-03-31 22:30")
    assert rows["time"].iloc[46 + 49] == pd.Timestamp("2024-10-27 23:30")


def test_forecast_rows_dropped_and_missing_columns_nan(tmp_path):
    path = write_csv(tmp_path / "a.csv", [("2024-01-01", 1, 10, "A"), ("2024-01-01", 2, 99, "F")])
    ds = to_dataset(read_demand(path), pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02"))
    assert ds.sizes["time"] == 48
    assert ds["nd"].values[0] == 10 and np.isnan(ds["nd"].values[1])
    assert ds["published"].values[:2].tolist() == [1, 0]
    assert np.isnan(ds["greenlink_flow"].values).all()
    assert set(v.upper() for v in ds.data_vars) - {"PUBLISHED"} == set(VARIABLES)
    assert ds.attrs["attribution"] == ATTRIBUTION


def test_incomplete_month_raises(tmp_path):
    path = write_csv(tmp_path / "a.csv", [("2024-01-01", 1, 10, "A")])
    with pytest.raises(IncompleteMonthError):
        NesoDemandProvider().process([str(path)], pd.Timestamp("2024-01-01"))


def test_complete_month_processes(tmp_path):
    days = pd.date_range("2024-02-01", "2024-02-29")
    rows = [(f"{d:%Y-%m-%d}", p, 5, "A") for d in days for p in range(1, 49)]
    ds = NesoDemandProvider().process(
        [str(write_csv(tmp_path / "a.csv", rows))], pd.Timestamp("2024-02-01")
    )
    assert ds.sizes["time"] == 29 * 48 and ds["nd"].notnull().all()
