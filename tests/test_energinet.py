"""Energinet provider, offline: synthetic API rows."""

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers import energinet as m

JAN = (pd.Timestamp("2026-01-01"), pd.Timestamp("2026-02-01"))


def _rows(freq="1h", areas=("DK1", "DK2"), n=None, field="HourUTC", extra=None):
    grid = pd.date_range(*JAN, freq=freq, inclusive="left")[:n]
    rows = []
    for t in grid:
        for a in areas:
            row = {field: f"{t:%Y-%m-%dT%H:%M:%S}", "PriceArea": a, "TotalLoad": 5.0}
            rows.append({**row, **(extra or {})})
    return rows


def _open(p):
    return xr.open_zarr(
        p.get_icechunk_repo().readonly_session("main").store, group=p.group, consolidated=False
    )


def test_area_dataset_pivot_and_gap_fill():
    rows = [r for r in _rows() if not r["HourUTC"].startswith("2026-01-01T05")]
    ds = m.to_dataset(rows, m.DATASETS["balance"], *JAN)
    assert ds.sizes == {"time": 744, "area": 2}
    assert int(ds["TotalLoad"].isnull().sum()) == 2


def test_step_follows_the_finest_rows():
    ds = m.to_dataset(_rows(freq="15min"), m.DATASETS["balance"], *JAN)
    assert ds.sizes["time"] == 2976


def test_forecast_long_to_wide():
    rows = [
        {"HourUTC": "2026-01-01T00:00:00", "PriceArea": "DK1", "ForecastType": "Onshore Wind",
         "ForecastCurrent": 7.0, "TimestampUTC": "t"},
        {"HourUTC": "2026-01-01T00:00:00", "PriceArea": "DK1", "ForecastType": "Solar",
         "ForecastCurrent": 2.0, "TimestampUTC": "t"},
    ]  # fmt: skip
    ds = m.to_dataset(rows, m.DATASETS["forecasts"], *JAN)
    assert float(ds["ForecastCurrent_onshore_wind"].sel(area="DK1").isel(time=0)) == 7.0
    assert float(ds["ForecastCurrent_solar"].sel(area="DK1").isel(time=0)) == 2.0


def test_system_now_no_area_and_missing_minutes():
    start, end = pd.Timestamp("2026-01-01"), pd.Timestamp("2026-01-01 00:05")
    rows = [
        {"Minutes1UTC": f"2026-01-01T00:0{i}:00", "Minutes1DK": "x", "SolarPower": i}
        for i in (0, 1, 3, 4)
    ]
    ds = m.to_dataset(rows, m.DATASETS["system_now"], start, end)
    assert ds.sizes == {"time": 5} and bool(ds["SolarPower"].isnull().sel(time="2026-01-01T00:02"))


def test_duplicates_are_logged_and_last_kept():
    rows = _rows(n=2, areas=("DK1",))
    rows.append({**rows[0], "TotalLoad": 9.0})
    messages = []
    sink = m.logger.add(messages.append, level="WARNING")
    ds = m.to_dataset(rows, m.DATASETS["balance"], *JAN)
    m.logger.remove(sink)
    assert float(ds["TotalLoad"].sel(area="DK1").isel(time=0)) == 9.0
    assert any("differing" in str(x) for x in messages)


def test_partitions_wait_for_lag():
    p = m.EnerginetProvider.__new__(m.EnerginetProvider)
    p.spec = m.DATASETS["balance"]
    assert len(p.partitions("2026-10-01", "2026-12-02")) == 1


def test_partial_month_is_missing_and_gets_completed(local_config, monkeypatch, tmp_path):
    month = JAN[0]
    p = m.EnerginetProvider("balance")
    monkeypatch.setattr(m, "get_records", lambda *a, **k: _rows())
    files = p.fetch(month, temp_dir=tmp_path)
    full = p.process(files, month)
    repo = p.get_icechunk_repo()
    part = full.isel(time=slice(0, 300))
    assert p.write_to_icechunk(p.store_for(part, repo), part)
    assert p.missing_timesteps([month]) == [month]
    assert p.run_partition(month)
    ds = _open(p)
    assert ds.sizes["time"] == 744 and ds.time.to_index().is_unique
    assert p.missing_timesteps([month]) == []
    assert not p.run_partition(month)


def test_complete_month_with_upstream_gap_counts_as_present(local_config, monkeypatch):
    rows = [r for r in _rows() if not r["HourUTC"].startswith("2026-01-05T")]
    monkeypatch.setattr(m, "get_records", lambda *a, **k: rows)
    p = m.EnerginetProvider("balance")
    assert p.run_partition(JAN[0])
    assert _open(p).sizes["time"] == 744 and p.missing_timesteps([JAN[0]]) == []


def test_throttle_hint():
    class R:
        text = '{ "message": "Rate limit is exceeded. Try again in 148 seconds." }'

    assert m._throttle_wait(R()) == 153
    R.text = "busy"
    assert m._throttle_wait(R()) is None
    assert np.isfinite(1.0)
