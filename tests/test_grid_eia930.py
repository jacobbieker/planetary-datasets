"""EIA-930 balance files: parsing, month edges and the store, offline on synthetic CSVs."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.grid import eia930
from planetary_datasets.providers.grid.eia930 import (
    RESPONDENTS,
    EIA930Provider,
    IncompleteMonthError,
    half_year_files,
    is_csv,
    read_balance,
    to_dataset,
)

HEADER = (
    '"Balancing Authority","Data Date","Hour Number","Local Time at End of Hour",'
    '"UTC Time at End of Hour","Demand Forecast (MW)","Demand (MW)","Net Generation (MW)",'
    '"Total Interchange (MW)","Sum(Valid DIBAs) (MW)","Demand (MW) (Adjusted)",'
    '"Net Generation (MW) from Wind","Region"\n'
)


def write_csv(path, rows):
    """rows: (ba, utc_end, demand, wind, region) -> a file in EIA's layout."""
    lines = [HEADER]
    for ba, end, demand, wind, region in rows:
        end = pd.Timestamp(end)
        lines.append(
            f"{ba},{end:%m/%d/%Y},1,{end:%m/%d/%Y %I:%M:%S %p},{end:%m/%d/%Y %I:%M:%S %p},"
            f'{demand + 5},"{demand:,}",{demand + 10},-3,-3,{demand},{wind},{region}\n'
        )
    path.write_text("".join(lines))
    return path


def test_read_balance_labels_hour_start_and_parses_thousands(tmp_path):
    path = write_csv(tmp_path / "a.csv", [("PJM", "2024-01-01 01:00", 93510, 7, "MIDA")])
    row = read_balance(path).iloc[0]
    assert row["time"] == pd.Timestamp("2024-01-01 00:00")
    assert row["demand"] == 93510 and row["demand_forecast"] == 93515
    assert row["demand_adjusted"] == 93510 and row["net_generation_wind"] == 7
    assert row["region"] == "MIDA"


def test_missing_columns_are_nan_and_unknown_respondents_dropped(tmp_path):
    path = write_csv(
        tmp_path / "a.csv",
        [("PJM", "2024-01-01 01:00", 10, 1, "MIDA"), ("ZZZZ", "2024-01-01 01:00", 99, 1, "X")],
    )
    ds = to_dataset(read_balance(path), pd.Timestamp("2024-01-01"), pd.Timestamp("2024-01-02"))
    assert ds.sizes == {"time": 24, "respondent": len(RESPONDENTS)}
    assert ds["demand"].sel(respondent="PJM").values[0] == 10
    assert np.isnan(ds["net_generation_coal"].values).all()
    assert ds["region"].sel(respondent="PJM").values[0] == "MIDA"
    assert (ds["region"].sel(respondent="AEC").values == "").all()
    assert ds["demand"].notnull().sum() == 1


def test_half_year_files_cover_month_edges():
    assert half_year_files(pd.Timestamp("2024-03-01"), pd.Timestamp("2024-04-01")) == [
        (2024, "Jan_Jun")
    ]
    assert half_year_files(pd.Timestamp("2024-07-01"), pd.Timestamp("2024-08-01")) == [
        (2024, "Jan_Jun"),
        (2024, "Jul_Dec"),
    ]
    assert half_year_files(pd.Timestamp("2024-01-01"), pd.Timestamp("2024-02-01")) == [
        (2023, "Jul_Dec"),
        (2024, "Jan_Jun"),
    ]


def test_is_csv_rejects_the_html_page_for_a_missing_file(tmp_path):
    html = tmp_path / "x.csv"
    html.write_text("<!doctype html><html>not found</html>")
    assert not is_csv(html)
    assert is_csv(write_csv(tmp_path / "y.csv", [("PJM", "2024-01-01 01:00", 1, 1, "MIDA")]))


def _fake_files(tmp_path, monkeypatch):
    """Two half-year files; the Jan file starts at local midnight, so UTC hour 0 is in Dec."""
    write_csv(
        tmp_path / "dec.csv",
        [("PJM", "2024-01-01 01:00", 1, 0, "MIDA"), ("PJM", "2024-01-01 02:00", 2, 0, "MIDA")],
    )
    jan = [
        ("PJM", pd.Timestamp("2024-01-01 03:00") + pd.Timedelta(h, "h"), 3 + h, 1, "MIDA")
        for h in range(31 * 24 + 24)
    ]
    write_csv(tmp_path / "jan.csv", jan)
    files = {(2023, "Jul_Dec"): tmp_path / "dec.csv", (2024, "Jan_Jun"): tmp_path / "jan.csv"}
    monkeypatch.setattr(
        EIA930Provider, "_cached", lambda self, year, half, own=True: files.get((year, half))
    )


def test_run_partition_clips_to_the_month_and_appends(local_config, tmp_path, monkeypatch):
    _fake_files(tmp_path, monkeypatch)
    provider = EIA930Provider()
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert ds.sizes["time"] == 31 * 24
    pjm = ds["demand"].sel(respondent="PJM").values
    assert pjm[0] == 1 and pjm[1] == 2 and pjm[2] == 3  # hour 0 comes from the December file
    assert ds.attrs["license_url"] == eia930.LICENSE_URL
    assert not provider.run_partition(pd.Timestamp("2024-01-01"))  # already stored


def test_incomplete_month_is_an_error_not_a_partial_write(tmp_path, monkeypatch):
    _fake_files(tmp_path, monkeypatch)
    with pytest.raises(IncompleteMonthError):
        provider = EIA930Provider()
        files = provider.fetch(pd.Timestamp("2024-02-01"))
        provider.process(files, pd.Timestamp("2024-02-01"))


def test_fetch_returns_nothing_when_own_file_is_unpublished(tmp_path, monkeypatch):
    monkeypatch.setattr(EIA930Provider, "_cached", lambda self, year, half, own=True: None)
    assert EIA930Provider().fetch(pd.Timestamp("2030-01-01")) == []
