"""Energinet provider, offline: synthetic API rows."""

import json

import numpy as np
import pandas as pd
import xarray as xr
import zarr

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
    assert ds.sizes == {"time": 2976, "area": 2}
    assert int(ds["TotalLoad"].notnull().sum()) == 744 * 2 - 2


def test_hourly_rows_land_on_the_15_minute_grid():
    ds = m.to_dataset(_rows(freq="1h"), m.DATASETS["balance"], *JAN)
    assert ds.sizes["time"] == 2976 and int(ds["TotalLoad"].notnull().sum()) == 744 * 2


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


def _assert_sorted(p):
    time = _open(p)["time"].to_index()
    assert time.is_monotonic_increasing and time.is_unique


def _month(ds):
    return ds.sel(time=slice(*JAN[:1], "2026-01-31 23:45"))


def test_months_in_any_order_keep_time_sorted(local_config, monkeypatch):
    p = m.EnerginetProvider("balance")
    monkeypatch.setattr(m, "get_records", lambda *a, **k: _rows())
    assert p.run_partition(JAN[0])
    december = [{**r, "HourUTC": r["HourUTC"].replace("2026-01", "2025-12")} for r in _rows()[:200]]
    monkeypatch.setattr(m, "get_records", lambda *a, **k: december)
    assert p.run_partition(pd.Timestamp("2025-12-01"))
    _assert_sorted(p)
    ds = _open(p)
    assert int(ds["ingested"].sel(time=slice("2025-12-01", "2025-12-31 23:45")).sum()) == 2976
    assert p.missing_timesteps([JAN[0]]) == []


def _grid_args(p):
    return m.dense_grid(p.spec["first"] + "-01", m.HORIZON, p.spec["step"])


def test_start_gap_is_filled_in_place_and_stored_values_stay(local_config, monkeypatch, tmp_path):
    month = JAN[0]
    p = m.EnerginetProvider("balance")
    monkeypatch.setattr(m, "get_records", lambda *a, **k: _rows(extra={"TotalLoad": 5.0}))
    full = p.process(p.fetch(month, temp_dir=tmp_path), month)
    part = full.isel(time=slice(500, 2976))
    assert m.write_dense_region(p.get_icechunk_repo(), part, p.group, _grid_args(p), 672, "x")
    assert p.missing_timesteps([month]) == [month]
    # Upstream now says something different: stored steps must not change.
    monkeypatch.setattr(
        m, "get_records", lambda *a, **k: [{**r, "TotalLoad": 7.0} for r in _rows()]
    )
    assert p.run_partition(month)
    _assert_sorted(p)
    load = _month(_open(p))["TotalLoad"].sel(area="DK1")
    assert (load.isel(time=slice(0, 500)).dropna("time") == 7.0).all()
    assert (load.isel(time=slice(500, 2976)).dropna("time") == 5.0).all()
    assert p.missing_timesteps([month]) == []


def test_mid_gap_is_filled_in_place(local_config, monkeypatch, tmp_path):
    month = JAN[0]
    p = m.EnerginetProvider("balance")
    monkeypatch.setattr(m, "get_records", lambda *a, **k: _rows())
    full = p.process(p.fetch(month, temp_dir=tmp_path), month)
    part = full.isel(time=slice(0, 1000))
    assert m.write_dense_region(p.get_icechunk_repo(), part, p.group, _grid_args(p), 672, "x")
    assert p.missing_timesteps([month]) == [month]
    assert p.run_partition(month)
    _assert_sorted(p)
    ds = _month(_open(p))
    assert int(ds["ingested"].sum()) == 2976 and p.missing_timesteps([month]) == []
    assert not p.run_partition(month)


def test_complete_month_with_upstream_gap_counts_as_present(local_config, monkeypatch):
    rows = [r for r in _rows() if not r["HourUTC"].startswith("2026-01-05T")]
    monkeypatch.setattr(m, "get_records", lambda *a, **k: rows)
    p = m.EnerginetProvider("balance")
    assert p.run_partition(JAN[0])
    assert int(_month(_open(p))["ingested"].sum()) == 2976
    assert p.missing_timesteps([JAN[0]]) == []


def test_throttle_hint():
    class R:
        text = '{ "message": "Rate limit is exceeded. Try again in 148 seconds." }'

    assert m._throttle_wait(R()) == 153
    R.text = "busy"
    assert m._throttle_wait(R()) is None
    assert np.isfinite(1.0)


def test_malformed_json_is_retried(monkeypatch):
    from planetary_datasets.common import download

    monkeypatch.setattr(download.time, "sleep", lambda s: None)

    class Resp:
        status_code = 200

        def __init__(self, good):
            self.good = good

        def raise_for_status(self):
            pass

        def json(self):
            if not self.good:
                raise ValueError("bad json")
            return {"records": [{"a": 1}]}

    class Session:
        calls = 0

        def get(self, url, **kwargs):
            self.calls += 1
            return Resp(self.calls > 1)

    session = Session()
    assert m.get_records("X", "HourUTC", *JAN, session=session) == [{"a": 1}]
    assert session.calls == 2


def test_refresh_applies_revision_and_keeps_history(local_config, monkeypatch):
    p = m.EnerginetProvider("balance")
    monkeypatch.setattr(m, "get_records", lambda *a, **k: _rows())
    assert p.run_partition(JAN[0])
    before = p.get_icechunk_repo().lookup_branch("main")
    monkeypatch.setattr(m, "get_records", lambda *a, **k: _rows(extra={"TotalLoad": 6.0}))
    assert not p.run_partition(JAN[0])
    assert p.run_partition(JAN[0], refresh=True)
    now = _month(_open(p))["TotalLoad"].sel(area="DK1").dropna("time")
    assert (now == 6.0).all()
    old = xr.open_zarr(
        p.get_icechunk_repo().readonly_session(snapshot_id=before).store,
        group=p.group,
        consolidated=False,
    )
    assert (_month(old)["TotalLoad"].sel(area="DK1").dropna("time") == 5.0).all()
    assert "TotalLoad" in _open(p).attrs["revisions"]
    assert not p.run_partition(JAN[0], refresh=True)


def test_refresh_recent_rechecks_only_the_last_months(monkeypatch):
    p = m.EnerginetProvider.__new__(m.EnerginetProvider)
    p.spec = m.DATASETS["balance"]
    seen = []
    monkeypatch.setattr(
        p, "run_partition", lambda month, refresh=False, **k: seen.append((month, refresh)) or True
    )
    assert p.refresh_recent(now=pd.Timestamp("2026-12-20")) == p.revision_months
    assert [x[0] for x in seen] == [pd.Timestamp(f"2026-{k}-01") for k in (9, 10, 11)]
    assert all(x[1] for x in seen)


def _rows_until(stop, month="2026-01"):
    rows = [r for r in _rows() if r["HourUTC"] <= stop]
    return [{**r, "HourUTC": r["HourUTC"].replace("2026-01", month)} for r in rows]


def _attrs(p):
    return _open(p).attrs


def test_empty_settled_months_are_recorded_with_the_upstream_end(local_config, monkeypatch):
    p = m.EnerginetProvider("balance")
    monkeypatch.setattr(m, "get_records", lambda *a, **k: _rows_until("2026-01-06T12:00:00"))
    assert p.run_partition(JAN[0])
    # The first empty month is processed far (more than 45 days) after the data ended.
    monkeypatch.setattr(m, "get_records", lambda *a, **k: [])
    assert not p.run_partition(pd.Timestamp("2026-06-01"))
    assert not p.run_partition(pd.Timestamp("2026-03-01"))
    attrs = _attrs(p)
    assert json.loads(attrs["upstream_empty_months"]) == ["2026-03", "2026-06"]
    assert attrs["upstream_end"] == "2026-01-06T12:00:00"
    session = p.get_icechunk_repo().readonly_session("main")
    notes = json.loads(zarr.open_group(session.store, mode="r").attrs["revisions"])
    assert any("2026-06 empty upstream" in note["change"] for note in notes)
    data = _open(p)["TotalLoad"].sel(time=slice("2026-01-01", "2026-01-31 23:45"))
    assert int(data.isel(area=0).notnull().sum()) == 5 * 24 + 13


def test_upstream_end_moves_forward_when_the_source_extends(local_config, monkeypatch):
    p = m.EnerginetProvider("balance")
    monkeypatch.setattr(m, "get_records", lambda *a, **k: _rows_until("2026-01-06T12:00:00"))
    assert p.run_partition(JAN[0])
    monkeypatch.setattr(m, "get_records", lambda *a, **k: [])
    assert not p.run_partition(pd.Timestamp("2026-03-01"))
    assert _attrs(p)["upstream_end"] == "2026-01-06T12:00:00"
    monkeypatch.setattr(m, "get_records", lambda *a, **k: _rows_until("2026-01-20T00:00:00"))
    assert p.run_partition(JAN[0], refresh=True)
    assert _attrs(p)["upstream_end"] == "2026-01-20T00:00:00"
    monkeypatch.setattr(m, "get_records", lambda *a, **k: _rows())
    assert p.run_partition(JAN[0], refresh=True)
    assert "upstream_end" not in _attrs(p)


def test_listed_month_is_unlisted_when_data_arrives(local_config, monkeypatch):
    p = m.EnerginetProvider("balance")
    monkeypatch.setattr(m, "get_records", lambda *a, **k: _rows())
    assert p.run_partition(JAN[0])
    monkeypatch.setattr(m, "get_records", lambda *a, **k: [])
    assert not p.run_partition(pd.Timestamp("2026-03-01"))
    assert json.loads(_attrs(p)["upstream_empty_months"]) == ["2026-03"]
    monkeypatch.setattr(
        m, "get_records", lambda *a, **k: _rows_until("2026-01-31T23:00:00", "2026-03")
    )
    assert p.run_partition(pd.Timestamp("2026-03-01"))
    assert json.loads(_attrs(p)["upstream_empty_months"]) == []


def test_recent_empty_month_is_not_recorded(local_config, monkeypatch):
    p = m.EnerginetProvider("balance")
    monkeypatch.setattr(m, "get_records", lambda *a, **k: _rows())
    assert p.run_partition(JAN[0])
    recent = pd.Timestamp.now("UTC").tz_localize(None).normalize().replace(day=1)
    recent -= pd.offsets.MonthBegin(1)
    monkeypatch.setattr(m, "get_records", lambda *a, **k: [])
    assert not p.run_partition(recent)
    assert "upstream_empty_months" not in _attrs(p)


def test_source_lagging_a_few_days_gives_a_transient_upstream_end(local_config, monkeypatch):
    p = m.EnerginetProvider("balance")
    monkeypatch.setattr(m, "get_records", lambda *a, **k: _rows_until("2026-01-29T12:00:00"))
    assert p.run_partition(JAN[0])
    assert _attrs(p)["upstream_end"] == "2026-01-29T12:00:00"
    monkeypatch.setattr(m, "get_records", lambda *a, **k: _rows())
    assert p.run_partition(JAN[0], refresh=True)
    assert "upstream_end" not in _attrs(p)
