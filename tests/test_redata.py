"""REData provider, offline: synthetic widget responses."""

import json

import pandas as pd
import xarray as xr

from planetary_datasets.providers import redata as m

JAN = (pd.Timestamp("2026-01-01"), pd.Timestamp("2026-02-01"))


def _values(value, days=31, skip=()):
    return [
        {"value": value, "percentage": 1, "datetime": f"2026-01-{d:02d}T00:00:00.000+01:00"}
        for d in range(1, days + 1)
        if d not in skip
    ]


def _balance(value=1.0, skip=(), extra=False):
    content = [
        {"attributes": {"title": "Hydro", "values": _values(value, skip=skip)}},
        {"attributes": {"title": "Fuel + Gas", "values": _values(value, skip=skip)}},
    ]
    if extra:
        content.append({"attributes": {"title": "Fusion", "values": _values(value)}})
    return {
        "data": {"attributes": {"title": "Balance", "last-update": "2026-02-01T00:00:00+01:00"}},
        "included": [{"attributes": {"title": "Renewable", "content": content}}],
    }


def _demand(value=5.0):
    return {
        "data": {"attributes": {"title": "Evolucion", "last-update": "x"}},
        "included": [{"attributes": {"title": "Demand", "values": _values(value)}}],
    }


def _open(p):
    return xr.open_zarr(
        p.get_icechunk_repo().readonly_session("main").store, group=p.group, consolidated=False
    )


def test_balance_maps_titles_and_fills_missing_variables():
    ds = m.to_dataset(_balance(), m.DATASETS["balance"], *JAN)
    assert ds.sizes == {"time": 31} and float(ds["fuel_gas"].isel(time=0)) == 1.0
    assert ds["battery_delivery"].isnull().all()
    assert set(ds.data_vars) == set(m.BALANCE_VARIABLES)


def test_unknown_title_is_logged_and_skipped():
    messages = []
    sink = m.logger.add(messages.append, level="WARNING")
    ds = m.to_dataset(_balance(extra=True), m.DATASETS["balance"], *JAN)
    m.logger.remove(sink)
    assert "fusion" not in ds and any("fusion" in str(x) for x in messages)


def test_demand_widget():
    ds = m.to_dataset(_demand(), m.DATASETS["demand"], *JAN)
    assert list(ds.data_vars) == ["demand"] and float(ds["demand"].mean()) == 5.0


def test_dense_write_gap_fill_and_licence(local_config, monkeypatch, tmp_path):
    p = m.RedataProvider("balance")
    month = JAN[0]
    monkeypatch.setattr(m, "get_widget", lambda *a, **k: _balance(skip=range(10, 20)))
    assert p.run_partition(month)
    # Days 10-19 are absent upstream: stored as NaN, month complete, not revisited.
    assert p.missing_timesteps([month]) == []
    ds = _open(p).sel(time=slice(*JAN[:1], "2026-01-31"))
    assert int(ds["ingested"].sum()) == 31 and int(ds["hydro"].isnull().sum()) == 10
    monkeypatch.setattr(m, "get_widget", lambda *a, **k: _balance(value=2.0))
    assert p.run_partition(month, refresh=True)
    ds = _open(p).sel(time=slice(*JAN[:1], "2026-01-31"))
    # The refresh revises every changed value, including the days upstream had left empty.
    assert int(ds["hydro"].isnull().sum()) == 0 and (ds["hydro"] == 2.0).all()
    assert "hydro" in _open(p).attrs["revisions"]
    time = _open(p)["time"].to_index()
    assert time.is_monotonic_increasing and time.is_unique
    assert "NON-COMMERCIAL" in ds.attrs["license"] and ds.attrs["non_commercial"] == "true"


def test_store_is_the_separate_noncommercial_path():
    assert m.RedataProvider.store_prefix == "bkr/obs/grid/redata_nc.icechunk"
    assert "non-commercial" in m.__doc__.lower()


def test_fetch_skips_empty_response(monkeypatch, tmp_path):
    p = m.RedataProvider.__new__(m.RedataProvider)
    p.spec, p.dataset = m.DATASETS["demand"], "demand"
    monkeypatch.setattr(m, "get_widget", lambda *a, **k: {"included": []})
    assert p.fetch(JAN[0], temp_dir=tmp_path) == []
    monkeypatch.setattr(m, "get_widget", lambda *a, **k: _demand())
    files = p.fetch(JAN[0], temp_dir=tmp_path)
    assert json.loads(open(files[0]).read())["included"]
