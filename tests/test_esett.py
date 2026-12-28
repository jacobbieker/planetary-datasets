"""eSett provider, offline: synthetic API rows."""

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
    assert p.refresh_recent(now=pd.Timestamp("2026-12-20")) == m.REVISION_MONTHS
    assert [x[0] for x in seen] == [pd.Timestamp(f"2026-{k}-01") for k in (9, 10, 11)]
