"""SMARD provider, offline: synthetic chart-data JSON, no network."""

import numpy as np
import pandas as pd
import xarray as xr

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


def _stub_series(monkeypatch, skip=None):
    """fetch_series stub: 15-minute values over the month, optionally without ``skip`` times."""

    def fake(filter_id, region, start, end, session=None):
        index = pd.date_range(start, end, freq="15min", inclusive="left")
        if skip is not None:
            index = index.difference(skip)
        return pd.Series(np.float32(filter_id), index=index)

    monkeypatch.setattr(m, "fetch_series", fake)


def _open(p):
    return xr.open_zarr(
        p.get_icechunk_repo().readonly_session("main").store, group=p.group, consolidated=False
    )


def test_partial_month_is_not_present_and_gets_completed(local_config, monkeypatch, tmp_path):
    month = pd.Timestamp("2026-01-01")
    p = m.SmardProvider("DE-LU")
    _stub_series(monkeypatch)
    files = p.fetch(month, temp_dir=tmp_path)
    full = p.process(files, month)
    repo = p.get_icechunk_repo()
    # An interrupted earlier write left the first 1000 steps only.
    assert p.write_to_icechunk(
        p.store_for(full.isel(time=slice(0, 1000)), repo), full.isel(time=slice(0, 1000))
    )
    assert p.missing_timesteps([month]) == [month]
    assert p.run_partition(month)
    ds = _open(p)
    assert ds.sizes["time"] == 2976 and ds.time.to_index().is_unique
    assert p.missing_timesteps([month]) == []
    assert not p.run_partition(month)


def test_upstream_gap_is_stored_as_nan(local_config, monkeypatch):
    month = pd.Timestamp("2026-01-01")
    missing = pd.date_range("2026-01-10", periods=8, freq="15min")
    _stub_series(monkeypatch, skip=missing)
    p = m.SmardProvider("DE-LU")
    assert p.run_partition(month)
    ds = _open(p)
    assert ds.sizes["time"] == 2976 and int(ds["load_total"].isnull().sum()) == 8
    assert p.missing_timesteps([month]) == []


def test_complete_month_is_skipped(local_config, monkeypatch):
    month = pd.Timestamp("2026-02-01")
    _stub_series(monkeypatch)
    p = m.SmardProvider("DE")
    assert p.run_partition(month) and not p.run_partition(month)
    assert _open(p).sizes["time"] == 28 * 96


def test_dst_week_file_has_extra_hour(monkeypatch):
    start = pd.Timestamp("2025-10-26")
    week = int(pd.Timestamp("2025-10-19T22:00").value // 10**6)
    points = 676  # the week of the autumn clock change is 169 hours long

    def get_json(url, session=None):
        if url.endswith("index_quarterhour.json"):
            return {"timestamps": [week]}
        return {"series": [[week + i * 900_000, float(i)] for i in range(points)]}

    monkeypatch.setattr(m, "_get_json", get_json)
    out = m.fetch_series(410, "DE", pd.Timestamp("2025-10-19T22:00"), pd.Timestamp("2025-10-27"))
    assert len(out) == points - 0 and out.index.is_unique
    assert out.index[-1] == pd.Timestamp("2025-10-26T22:45")
    assert start in out.index


def test_duplicate_timestamps_are_logged(monkeypatch):
    start = pd.Timestamp("2026-01-01")
    week = int(start.value // 10**6)

    def get_json(url, session=None):
        if url.endswith("index_quarterhour.json"):
            return {"timestamps": [week]}
        return {"series": [[week, 1.0], [week, 2.0], [week + 900_000, 3.0]]}

    monkeypatch.setattr(m, "_get_json", get_json)
    messages = []
    sink = m.logger.add(messages.append, level="WARNING")
    out = m.fetch_series(410, "DE", start, start + pd.Timedelta("1h"))
    m.logger.remove(sink)
    assert len(out) == 2 and float(out.iloc[0]) == 2.0
    assert any("differing" in str(x) for x in messages)
