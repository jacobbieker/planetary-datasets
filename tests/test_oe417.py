"""Offline tests for the OE-417 summary parser and provider."""

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.observations import oe417


def _raw_2023():
    head = [
        None, "OE-417 Electric Emergency Incident and Disturbance Report", None, None, None,
        None, None, None, None, None, None,
    ]  # fmt: skip
    cols = [
        "Event Month", "Date Event Began", "Time Event Began", "Date of Restoration",
        "Time of Restoration", "Area Affected", "NERC Region", "Alert Criteria", "Event Type",
        "Demand Loss (MW)", "Number of Customers Affected",
    ]  # fmt: skip
    rows = [
        ["January", None, None, None, None, None, None, None, None, None, None],
        ["January", "01/01/2023", "00:06:00", "01/01/2023", "03:57:00", "California: Riverside",
         "WECC", "Damage", "Vandalism", 0, 0],
        ["January", "01/02/2023", "Unknown", "01/03/2023", "09:30:00", "Texas: Dallas", "TRE",
         "Loss", "Severe Weather", "Unknown", 3509],
    ]  # fmt: skip
    return pd.DataFrame([head, cols, *rows])


def _raw_2002():
    cols = ["Date", "NERC Region", "Time", "Area", "Type of Disturbance",
            "Loss (megawatts)", "Number of Customers Affected", "Restoration Time"]  # fmt: skip
    rows = [
        ["January", None, None, None, None, None, None, None],
        [pd.Timestamp("2002-01-30"), "SPP", "06:00:00", "Oklahoma", "Ice Storm", 500, 1881134,
         pd.Timestamp("2002-02-07 12:00")],
    ]  # fmt: skip
    return pd.DataFrame([["Table B.2", *[None] * 7], [None] * 8, cols, *rows])


def test_parse_2023_layout_skips_banner_rows_and_keeps_unknowns():
    ev = oe417.parse_summary(_raw_2023())
    assert len(ev) == 2
    assert ev.loc[0, "time"] == pd.Timestamp("2023-01-01 00:06")
    assert ev.loc[0, "restoration_time"] == pd.Timestamp("2023-01-01 03:57")
    assert ev.loc[1, "time"] == pd.Timestamp("2023-01-02 00:00")
    # the reporter wrote "Unknown" as the clock: midnight is a placeholder and is flagged
    assert ev["time_clock_known"].tolist() == [True, False]
    assert ev["restoration_clock_known"].tolist() == [True, True]
    assert np.isnan(ev.loc[1, "demand_loss_mw"]) and ev.loc[1, "customers_affected"] == 3509
    assert ev.loc[1, "event_type"] == "Severe Weather"


def test_parse_2002_layout():
    ev = oe417.parse_summary(_raw_2002())
    assert len(ev) == 1
    assert ev.loc[0, "time"] == pd.Timestamp("2002-01-30 06:00")
    assert ev.loc[0, "restoration_time"] == pd.Timestamp("2002-02-07 12:00")
    assert ev.loc[0, "nerc_region"] == "SPP" and ev.loc[0, "alert_criteria"] == ""


def test_summary_url_switches_to_xlsx():
    assert oe417.summary_url(2023).endswith("2023_Annual_Summary.xls")
    assert oe417.summary_url(2024).endswith("2024_Annual_Summary.xlsx")


def test_provider_roundtrip(local_config, tmp_path, monkeypatch):
    monkeypatch.setattr(oe417, "read_workbook", lambda path: oe417.parse_summary(_raw_2023()))
    provider = oe417.OE417Provider()
    monkeypatch.setattr(provider, "fetch", lambda it, temp_dir=None, **kw: [str(tmp_path / "x")])
    assert provider.run_partition(pd.Timestamp("2023-01-01"), check_present=False)
    assert provider.missing_timesteps([pd.Timestamp("2023-01-01")]) == []
    ds = provider.open_dataset() if hasattr(provider, "open_dataset") else None
    assert ds is None or ds.sizes["time"] == 2
