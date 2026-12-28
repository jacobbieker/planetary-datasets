"""Offline tests for the CPUC PSPS dashboard parser and provider."""

import datetime as dt

import numpy as np
import pandas as pd

from planetary_datasets.providers.observations import cpuc_psps as c


def _sheet():
    rows = [
        ["DASHBOARD"] + [None] * 4,
        [None] * 5,
        ["Metrics", "EXAMPLE", "1/13/2025 PSPS", "6/19/2025 PSPS", "Annual or Cumulative Total"],
        [" 1. Event Name", "2022-10-31", "January 13 - 15, 2025", "June 19 - 22, 2025", "x"],
        [" 2. Date of First De-Energization", dt.datetime(2021, 10, 31), dt.datetime(2025, 1, 12),
         dt.datetime(2025, 6, 18), "Refer"],
        [" 3. Time of First De-Energization", dt.datetime(2021, 10, 31, 16), dt.time(23, 13),
         dt.time(19, 20), "Refer"],
        [" 4. Date of Last Restoration", dt.datetime(2021, 11, 2), dt.datetime(2025, 1, 15),
         dt.datetime(2025, 6, 22), "Refer"],
        [" 5. Time of Last Restoration", dt.datetime(2021, 11, 2, 8), dt.time(16, 29),
         dt.time(17, 22), "Refer"],
        [" 6. Number of Hours De-Energized", 40, 65, 94, 225],
        [" 8. Number of Accounts Notified", None, 582, "NA", 20480],
        ["10. Number of Accounts De-Energized", None, 583, 16223, 17967],
    ]  # fmt: skip
    return pd.DataFrame(rows)


def test_parse_dashboard_converts_local_time_to_utc_and_skips_template_columns():
    ev = c.parse_dashboard(_sheet(), "PG&E")
    assert len(ev) == 2
    assert ev.loc[0, "time"] == pd.Timestamp("2025-01-13 07:13")  # 23:13 PST
    assert ev.loc[1, "time"] == pd.Timestamp("2025-06-19 02:20")  # 19:20 PDT
    assert ev.loc[0, "restoration_time"] == pd.Timestamp("2025-01-16 00:29")
    assert ev.loc[0, "accounts_deenergized"] == 583 and np.isnan(ev.loc[1, "accounts_notified"])
    assert ev.loc[1, "hours_deenergized"] == 94 and ev.loc[0, "utility"] == "PG&E"


def test_to_dataset_carries_licence_and_units():
    ds = c.to_dataset(c.parse_dashboard(_sheet(), "PG&E"))
    assert ds.sizes["time"] == 2 and "public domain" in ds.attrs["license"]
    assert ds["hours_deenergized"].attrs["units"] == "h"


def test_provider_roundtrip(local_config, tmp_path, monkeypatch):
    monkeypatch.setattr(c, "read_workbook", lambda p, u: c.parse_dashboard(_sheet(), u))
    provider = c.CPUCPSPSProvider()
    monkeypatch.setattr(
        provider, "fetch", lambda it, temp_dir=None, **kw: [str(tmp_path / "2025_PGE.xlsx")]
    )
    assert provider.run_partition(pd.Timestamp("2025-01-01"), check_present=False)
    assert provider.missing_timesteps([pd.Timestamp("2025-01-01")]) == []
