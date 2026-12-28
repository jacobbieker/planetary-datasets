"""SMARD provider, offline: synthetic chart-data JSON, no network."""

import numpy as np
import pandas as pd

from planetary_datasets.providers import smard as m


def _fake(monkeypatch, weeks, values):
    def get_json(url, session=None):
        if url.endswith("index_quarterhour.json"):
            return {"timestamps": weeks}
        week = int(url.rsplit("_", 1)[1].split(".")[0])
        return {"series": [[week + i * 900_000, values(week + i * 900_000)] for i in range(672)]}

    monkeypatch.setattr(m, "_get_json", get_json)


def test_fetch_series_window_and_nulls(monkeypatch):
    start = pd.Timestamp("2026-01-01")
    week0 = int(start.value // 10**6) - 3 * 86_400_000
    weeks = [week0, week0 + 7 * 86_400_000]
    _fake(monkeypatch, weeks, lambda t: None if t % 2_700_000 == 0 else 1.5)
    out = m.fetch_series(410, "DE", start, start + pd.Timedelta("2D"))
    assert out.index.min() == start and out.index.max() == start + pd.Timedelta("1D 23h 45min")
    assert len(out) == 192 and out.index.is_monotonic_increasing
    assert out.isna().sum() > 0 and out.dropna().eq(1.5).all()


def test_missing_series_is_empty(monkeypatch):
    monkeypatch.setattr(m, "_get_json", lambda url, session=None: None)
    out = m.fetch_series(1, "DE", pd.Timestamp("2026-01-01"), pd.Timestamp("2026-01-02"))
    assert out.empty


def test_partitions_wait_for_lag():
    p = m.SmardProvider.__new__(m.SmardProvider)
    p.region = "DE-LU"
    parts = p.partitions("2026-10-01", "2026-12-02")
    assert list(parts) == [pd.Timestamp("2026-10-01")]
    parts = p.partitions("2026-10-01", "2026-12-05")
    assert list(parts) == [pd.Timestamp("2026-10-01"), pd.Timestamp("2026-11-01")]


def test_process_attrs(monkeypatch, tmp_path):
    grid = pd.date_range("2026-01-01", "2026-02-01", freq="15min", inclusive="left")
    frame = pd.DataFrame({v[0]: np.arange(len(grid), dtype="float32") for v in m.SERIES.values()})
    frame.index = grid
    path = tmp_path / "x.parquet"
    frame.rename_axis("time").to_parquet(path)
    p = m.SmardProvider.__new__(m.SmardProvider)
    p.region = "DE"
    ds = p.process([str(path)], pd.Timestamp("2026-01-01"))
    assert ds.attrs["attribution"] == "Bundesnetzagentur | SMARD.de"
    assert "CC BY 4.0" in ds.attrs["license"] and "No Derivative" in ds.attrs["site_license"]
    assert ds["price_day_ahead"].attrs["units"] == "EUR/MWh"
    assert ds.sizes["time"] == len(grid)
