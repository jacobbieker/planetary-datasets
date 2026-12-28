"""SMARD provider, offline: synthetic chart-data JSON, no network."""

import numpy as np
import pandas as pd
import pytest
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


def _assert_sorted(p):
    time = _open(p)["time"].to_index()
    assert time.is_monotonic_increasing and time.is_unique


def test_months_in_any_order_keep_time_sorted(local_config, monkeypatch):
    _stub_series(monkeypatch)
    p = m.SmardProvider("DE-LU")
    for month in ("2026-03-01", "2026-01-01", "2026-02-01"):
        assert p.run_partition(pd.Timestamp(month))
    _assert_sorted(p)
    ds = _open(p).sel(time=slice("2026-01-01", "2026-03-31 23:45"))
    assert int(ds["ingested"].sum()) == (31 + 28 + 31) * 96
    assert float(ds["load_total"].isel(time=0)) == 410.0


def _full_month(p, monkeypatch, tmp_path, month, value=None):
    """The processed month dataset, from a stubbed upstream (constant ``value`` if given)."""
    if value is None:
        _stub_series(monkeypatch)
    else:
        monkeypatch.setattr(
            m,
            "fetch_series",
            lambda f, r, a, b, session=None: pd.Series(
                np.float32(value), index=pd.date_range(a, b, freq="15min", inclusive="left")
            ),
        )
    return p.process(p.fetch(month, temp_dir=tmp_path), month)


def _grid(p):
    return m.dense_grid(m.REGIONS[p.region] + "-01", m.HORIZON, "15min")


def _load(p, month="2026-01-01"):
    return _open(p)["load_total"].sel(time=slice(month, "2026-01-31 23:45")).values


def test_tail_gap_is_filled_in_place(local_config, monkeypatch, tmp_path):
    month = pd.Timestamp("2026-01-01")
    p = m.SmardProvider("DE-LU")
    full = _full_month(p, monkeypatch, tmp_path, month)
    head = full.isel(time=slice(0, 2000))
    assert m.write_dense_region(p.get_icechunk_repo(), head, p.group, _grid(p), 672, "x")
    assert p.missing_timesteps([month]) == [month]
    _full_month(p, monkeypatch, tmp_path, month, value=-1.0)
    assert p.run_partition(month)
    _assert_sorted(p)
    values = _load(p)
    assert (values[:2000] == 410.0).all() and (values[2000:] == -1.0).all()
    assert p.missing_timesteps([month]) == []


def test_start_gap_is_filled_in_place(local_config, monkeypatch, tmp_path):
    month = pd.Timestamp("2026-01-01")
    p = m.SmardProvider("DE-LU")
    full = _full_month(p, monkeypatch, tmp_path, month)
    tail = full.isel(time=slice(500, 2976))
    assert m.write_dense_region(p.get_icechunk_repo(), tail, p.group, _grid(p), 672, "x")
    _full_month(p, monkeypatch, tmp_path, month, value=-1.0)
    assert p.run_partition(month)
    _assert_sorted(p)
    values = _load(p)
    assert (values[:500] == -1.0).all() and (values[500:] == 410.0).all()


def test_mid_gap_has_data_on_both_sides_and_only_the_gap_is_written(
    local_config, monkeypatch, tmp_path
):
    month = pd.Timestamp("2026-01-01")
    p = m.SmardProvider("DE-LU")
    full = _full_month(p, monkeypatch, tmp_path, month)
    repo = p.get_icechunk_repo()
    for part in (full.isel(time=slice(0, 400)), full.isel(time=slice(900, 2976))):
        assert m.write_dense_region(repo, part, p.group, _grid(p), 672, "x")
    assert p.missing_timesteps([month]) == [month]
    upstream = _full_month(p, monkeypatch, tmp_path, month, value=-1.0)
    written = m.write_dense_region(repo, upstream, p.group, _grid(p), 672, "gap")
    assert written == 500  # exactly the steps 400..899, not the whole month
    _assert_sorted(p)
    values = _load(p)
    assert (values[:400] == 410.0).all() and (values[900:] == 410.0).all()
    assert (values[400:900] == -1.0).all()
    assert p.missing_timesteps([month]) == []


def test_revision_is_applied_logged_and_old_value_stays_in_history(
    local_config, monkeypatch, tmp_path
):
    import json

    month = pd.Timestamp("2026-01-01")
    p = m.SmardProvider("DE-LU")
    _stub_series(monkeypatch)
    assert p.run_partition(month)
    before = p.get_icechunk_repo().lookup_branch("main")
    # No refresh: a complete month is left alone even if upstream changed.
    _full_month(p, monkeypatch, tmp_path, month, value=999.0)
    assert not p.run_partition(month)
    assert p.run_partition(month, refresh=True)
    assert (_load(p) == 999.0).all()
    repo = p.get_icechunk_repo()
    old = xr.open_zarr(
        repo.readonly_session(snapshot_id=before).store, group=p.group, consolidated=False
    )
    assert (old["load_total"].sel(time=slice(month, "2026-01-31 23:45")).values == 410.0).all()
    log = json.loads(_open(p).attrs["revisions"])
    assert {row["variable"] for row in log} >= {"load_total", "gen_solar"}
    row = next(r for r in log if r["variable"] == "load_total")
    assert row["count"] == 2976 and row["first"].startswith("2026-01-01")
    assert "revised" in next(iter(repo.ancestry(branch="main"))).message
    # A refresh that changes nothing writes nothing.
    assert not p.run_partition(month, refresh=True)


def test_nan_upstream_does_not_overwrite_a_stored_value(local_config, monkeypatch, tmp_path):
    month = pd.Timestamp("2026-01-01")
    p = m.SmardProvider("DE-LU")
    _stub_series(monkeypatch)
    assert p.run_partition(month)
    gap = pd.date_range("2026-01-10", periods=4, freq="15min")
    _stub_series(monkeypatch, skip=gap)
    assert not p.run_partition(month, refresh=True)
    assert not np.isnan(_load(p)).any()


def test_time_outside_the_grid_is_a_clear_error(local_config, monkeypatch, tmp_path):
    p = m.SmardProvider("DE-LU")
    month = pd.Timestamp("2030-01-01")
    _stub_series(monkeypatch)
    ds = p.process(p.fetch(month, temp_dir=tmp_path), month)
    with pytest.raises(ValueError, match="outside the preallocated grid"):
        m.write_dense_region(p.get_icechunk_repo(), ds, p.group, _grid(p), 672, "x")


def test_ingested_flag_is_documented(local_config, monkeypatch):
    _stub_series(monkeypatch)
    p = m.SmardProvider("DE-LU")
    assert p.run_partition(pd.Timestamp("2026-01-01"))
    attrs = _open(p)["ingested"].attrs
    assert list(attrs["flag_values"]) == [0, 1] and "not_ingested" in attrs["flag_meanings"]
    assert "NaN" in attrs["comment"]


def test_complete_month_is_skipped(local_config, monkeypatch):
    month = pd.Timestamp("2026-02-01")
    _stub_series(monkeypatch)
    p = m.SmardProvider("DE")
    assert p.run_partition(month) and not p.run_partition(month)
    ds = _open(p).sel(time=slice(month, "2026-02-28 23:45"))
    assert int(ds["ingested"].sum()) == 28 * 96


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
    assert len(out) == points and out.index.is_unique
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
            return {"ok": 1}

    class Session:
        def __init__(self):
            self.calls = 0

        def get(self, url, **kwargs):
            self.calls += 1
            return Resp(self.calls > 1)

    session = Session()
    assert m._get_json("u", session) == {"ok": 1} and session.calls == 2


def test_refresh_recent_rechecks_only_the_last_months(local_config, monkeypatch):
    p = m.SmardProvider("DE-LU")
    seen = []
    monkeypatch.setattr(
        p, "run_partition", lambda month, refresh=False, **k: seen.append((month, refresh)) or True
    )
    assert p.refresh_recent(now=pd.Timestamp("2026-12-20")) == p.revision_months
    assert seen == [
        (pd.Timestamp("2026-09-01"), True),
        (pd.Timestamp("2026-10-01"), True),
        (pd.Timestamp("2026-11-01"), True),
    ]


def test_revisions_attr_is_capped_and_total_kept(local_config, monkeypatch, tmp_path):
    import json

    from planetary_datasets.common import store

    monkeypatch.setattr(store, "REVISIONS_KEPT", 3)
    month = pd.Timestamp("2026-01-01")
    p = m.SmardProvider("DE-LU")
    _stub_series(monkeypatch)
    assert p.run_partition(month)
    for value in (1.0, 2.0, 3.0):
        _full_month(p, monkeypatch, tmp_path, month, value=value)
        assert p.run_partition(month, refresh=True)
    attrs = _open(p).attrs
    assert len(json.loads(attrs["revisions"])) == 3
    assert attrs["revisions_total"] == 3 * 2976 * len(m.SERIES)
