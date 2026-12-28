"""eSett provider, offline: synthetic API rows."""

import json

import pandas as pd
import xarray as xr

from planetary_datasets.providers import esett as m

JAN = (pd.Timestamp("2026-01-01"), pd.Timestamp("2026-02-01"))


def _rows(areas=("FI", "SE4"), freq="1h", value=5.0):
    rows = []
    for t in pd.date_range(*JAN, freq=freq, inclusive="left"):
        for a in areas:
            rows.append({"timestampUTC": f"{t:%Y-%m-%dT%H:%M:%S}Z", "mba": a, "total": value})
    return rows


def _open(p):
    return xr.open_zarr(
        p.get_icechunk_repo().readonly_session("main").store, group=p.group, consolidated=False
    )


def _stub(monkeypatch, rows):
    monkeypatch.setattr(m, "get_rows", lambda path, code, a, b, session=None: rows)


def test_rows_to_grid_and_mba_axis():
    ds = m.to_dataset(_rows(), *JAN, "MWh")
    assert ds.sizes == {"time": 2976, "mba": 12}
    assert int(ds["total"].notnull().sum()) == 744 * 2
    assert ds["total"].attrs["units"] == "MWh"


def test_duplicates_logged():
    rows = _rows(areas=("FI",))[:2]
    rows.append({**rows[0], "total": 9.0})
    messages = []
    sink = m.logger.add(messages.append, level="WARNING")
    ds = m.to_dataset(rows, *JAN, "MWh")
    m.logger.remove(sink)
    assert float(ds["total"].sel(mba="FI").isel(time=0)) == 9.0
    assert any("differing" in str(x) for x in messages)


def test_partitions_stop_at_last_month():
    p = m.EsettProvider.__new__(m.EsettProvider)
    p.spec = m.DATASETS["prices_two_price"]
    parts = p.partitions()
    assert parts[0] == pd.Timestamp("2017-07-01") and parts[-1] == pd.Timestamp("2021-12-01")


def test_mid_gap_fill_order_and_revision(local_config, monkeypatch, tmp_path):
    p = m.EsettProvider("consumption")
    month = JAN[0]
    _stub(monkeypatch, _rows())
    full = p.process(p.fetch(month, temp_dir=tmp_path), month)
    grid = m.dense_grid(p.spec["first"] + "-01", m.HORIZON, m.STEP)
    repo = p.get_icechunk_repo()
    for part in (full.isel(time=slice(0, 400)), full.isel(time=slice(900, 2976))):
        assert m.write_dense_region(repo, part, p.group, grid, 672, "x")
    assert p.missing_timesteps([month]) == [month]
    _stub(monkeypatch, _rows(value=7.0))
    assert p.run_partition(month)
    december = [
        {**r, "timestampUTC": r["timestampUTC"].replace("2026-01", "2025-12")} for r in _rows()
    ]
    _stub(monkeypatch, december)
    assert p.run_partition(pd.Timestamp("2025-12-01"))
    ds = _open(p)
    time = ds["time"].to_index()
    assert time.is_monotonic_increasing and time.is_unique
    jan = ds["total"].sel(mba="FI", time=slice(month, "2026-01-31 23:45")).dropna("time")
    stamps = full["time"].values
    assert (jan.sel(time=slice(stamps[0], stamps[399])) == 5.0).all()
    assert (jan.sel(time=slice(stamps[400], stamps[899])) == 7.0).all()
    assert (jan.sel(time=slice(stamps[900], None)) == 5.0).all()
    assert p.missing_timesteps([month, pd.Timestamp("2025-12-01")]) == []
    _stub(monkeypatch, _rows(value=8.0))
    assert p.run_partition(month, refresh=True)
    assert (
        _open(p)["total"].sel(mba="FI", time=slice(month, "2026-01-31 23:45")).dropna("time") == 8.0
    ).all()


def test_refresh_recent_rechecks_only_the_last_months(monkeypatch):
    p = m.EsettProvider.__new__(m.EsettProvider)
    p.spec = m.DATASETS["consumption"]
    seen = []
    monkeypatch.setattr(
        p, "run_partition", lambda month, refresh=False, **k: seen.append((month, refresh)) or True
    )
    assert p.refresh_recent(now=pd.Timestamp("2026-12-20")) == p.revision_months
    assert [x[0] for x in seen] == [pd.Timestamp(f"2026-{k}-01") for k in (9, 10, 11)]


def test_values_stored_exactly_as_float64():
    rows = _rows(areas=("FI",))[:3]
    rows[0]["total"] = 314.343892
    rows[1]["total"] = -110.86554
    ds = m.to_dataset(rows, *JAN, "MWh")
    assert ds["total"].dtype == "float64"
    assert float(ds["total"].sel(mba="FI").isel(time=0)) == 314.343892
    assert float(ds["total"].sel(mba="FI").isel(time=4)) == -110.86554


def test_non_numeric_values_are_counted(local_config, monkeypatch):
    rows = _rows(areas=("FI",))
    rows[0]["total"] = "n/a"
    rows[1]["total"] = None
    messages = []
    sink = m.logger.add(messages.append, level="WARNING")
    ds = m.to_dataset(rows, *JAN, "MWh")
    m.logger.remove(sink)
    assert ds.attrs["coerced_to_nan"] == 1 and any("non-numeric" in str(x) for x in messages)
    p = m.EsettProvider("consumption")
    _stub(monkeypatch, rows)
    assert p.run_partition(JAN[0])
    assert _open(p).attrs["coerced_to_nan"] == len(m.MBAS)  # the stub serves rows per area


def test_dst_change_utc_stamps_land_on_the_right_steps():
    march = (pd.Timestamp("2026-03-01"), pd.Timestamp("2026-04-01"))
    utc = pd.date_range(*march, freq="1h", inclusive="left")
    rows = [
        {
            "timestamp": f"{t.tz_localize('UTC').tz_convert('Europe/Stockholm'):%Y-%m-%dT%H:%M:%S}",
            "timestampUTC": f"{t:%Y-%m-%dT%H:%M:%S}Z",
            "mba": "SE3",
            "total": float(i),
        }
        for i, t in enumerate(utc)
    ]
    ds = m.to_dataset(rows, *march, "MWh")
    series = ds["total"].sel(mba="SE3")
    assert int(series.notnull().sum()) == len(utc) == 31 * 24
    # Spring forward on 2026-03-29 at 01:00 UTC: local 02:00 does not exist, nothing is lost.
    before = series.sel(time="2026-03-29T00:00")
    after = series.sel(time="2026-03-29T01:00")
    assert float(after) - float(before) == 1.0
    assert ds["time"].to_index().is_monotonic_increasing and ds["time"].to_index().is_unique


def test_closed_group_is_never_refreshed():
    p = m.EsettProvider.__new__(m.EsettProvider)
    p.spec = m.DATASETS["prices_two_price"]
    assert p.refresh_recent(now=pd.Timestamp("2026-12-20")) == 0


def test_empty_old_month_is_recorded_and_unlisted_when_data_arrives(local_config, monkeypatch):
    p = m.EsettProvider("consumption")
    month = JAN[0]
    _stub(monkeypatch, _rows())
    assert p.run_partition(month)
    _stub(monkeypatch, [])
    assert not p.run_partition(pd.Timestamp("2025-12-01"))
    assert not p.run_partition(pd.Timestamp("2025-12-01"))
    assert json.loads(_open(p).attrs["upstream_empty_months"]) == ["2025-12"]
    december = [
        {**r, "timestampUTC": r["timestampUTC"].replace("2026-01", "2025-12")} for r in _rows()
    ]
    _stub(monkeypatch, december)
    assert p.run_partition(pd.Timestamp("2025-12-01"))
    assert json.loads(_open(p).attrs["upstream_empty_months"]) == []


def test_recent_empty_month_of_an_open_group_is_not_recorded(local_config, monkeypatch):
    p = m.EsettProvider("consumption")
    _stub(monkeypatch, _rows())
    assert p.run_partition(JAN[0])
    recent = pd.Timestamp.now("UTC").tz_localize(None).normalize().replace(day=1)
    recent -= pd.offsets.MonthBegin(1)
    _stub(monkeypatch, [])
    assert not p.run_partition(recent)
    assert "upstream_empty_months" not in _open(p).attrs
    assert not p._is_settled_empty(recent)
    assert p._is_settled_empty(pd.Timestamp("2025-01-01"), now=pd.Timestamp("2026-12-28"))


def test_empty_month_of_a_closed_group_is_recorded():
    p = m.EsettProvider.__new__(m.EsettProvider)
    p.spec = m.DATASETS["prices_two_price"]
    assert p._is_settled_empty(pd.Timestamp("2021-12-01"), now=pd.Timestamp("2021-12-15"))
