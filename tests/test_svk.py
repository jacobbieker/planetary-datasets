"""Svenska kraftnat provider, offline: synthetic CKAN records."""

import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers import svk as m

JAN = (pd.Timestamp("2026-01-01"), pd.Timestamp("2026-02-01"))


def _flow_rows(value=100.5, links=("SE3>SE4", "SE4>SE3")):
    return [
        {
            "start_time_utc": f"{t:%Y-%m-%dT%H:%M:%S}",
            "from_bidding_zone": link.split(">")[0],
            "to_bidding_zone": link.split(">")[1],
            "power": value,
        }
        for t in pd.date_range(*JAN, freq="15min", inclusive="left")
        for link in links
    ]


def _capacity_rows(value=12.345678):
    return [
        {
            "start_time_utc": f"{t:%Y-%m-%dT%H:%M:%S}",
            "bidding_zone": zone,
            "reserve_direction": "up",
            "price": value,
            "volume": 40.0,
        }
        for t in pd.date_range(*JAN, freq="1h", inclusive="left")
        for zone in ("SE1", "SE2")
    ]


def _open(p):
    return xr.open_zarr(
        p.get_icechunk_repo().readonly_session("main").store, group=p.group, consolidated=False
    )


def test_flows_to_grid_and_link_axis():
    ds = m.to_dataset(_flow_rows(), "physical_flows", *JAN)
    assert ds["power"].dims == ("time", "link") and ds.sizes["link"] == len(m.LINKS)
    assert ds["power"].dtype == "float64" and ds.sizes["time"] == 2976
    assert int(ds["power"].notnull().sum()) == 2976 * 2
    assert ds["power"].sel(link="SE3>SE4").isel(time=0) == 100.5


def test_capacity_keeps_six_decimals():
    ds = m.to_dataset(_capacity_rows(), "afrr_capacity", *JAN)
    assert float(ds["price"].sel(zone="SE1", direction="up").isel(time=3)) == 12.345678
    assert ds["price"].sel(zone="SE3").isnull().all()


def test_unknown_link_raises():
    rows = _flow_rows(links=("SE3>XX",))
    with pytest.raises(ValueError, match="unknown"):
        m.to_dataset(rows, "physical_flows", *JAN)


def test_non_numeric_counted():
    rows = _flow_rows()
    rows[0]["power"] = "n/a"
    ds = m.to_dataset(rows, "physical_flows", *JAN)
    assert ds.attrs["coerced_to_nan"] == 1


def test_first_offset_binary_search(monkeypatch):
    times = pd.date_range("2026-01-01", periods=1000, freq="1h")

    def fake(resource, offset, limit, session=None):
        if limit == 0:
            return []
        return [
            {"start_time_utc": f"{t:%Y-%m-%dT%H:%M:%S}"} for t in times[offset : offset + limit]
        ]

    monkeypatch.setattr(m, "_page", fake)
    monkeypatch.setattr(
        m, "get_json_with_retries", lambda *a, **k: {"result": {"total": len(times)}}
    )
    assert m.first_offset("r", pd.Timestamp("2026-01-03")) == 48
    assert m.first_offset("r", pd.Timestamp("2025-01-01")) == 0
    assert m.first_offset("r", pd.Timestamp("2030-01-01")) == 1000


def test_get_rows_stops_at_end(monkeypatch):
    times = pd.date_range("2026-01-01", periods=100, freq="1h")

    def fake(resource, offset, limit, session=None):
        return [
            {"start_time_utc": f"{t:%Y-%m-%dT%H:%M:%S}"} for t in times[offset : offset + limit]
        ]

    monkeypatch.setattr(m, "_page", fake)
    monkeypatch.setattr(m, "first_offset", lambda *a, **k: 24)
    rows = m.get_rows("r", pd.Timestamp("2026-01-02"), pd.Timestamp("2026-01-03"))
    assert len(rows) == 24


def test_dense_write_gap_and_revision(local_config, monkeypatch):
    p = m.SvkProvider("afrr_capacity")
    month = pd.Timestamp("2026-01-01")
    monkeypatch.setattr(m, "get_rows", lambda *a, **k: _capacity_rows(1.0))
    assert p.run_partition(month)
    assert p.missing_timesteps([month]) == []
    ds = _open(p)
    assert ds["time"].to_index().is_monotonic_increasing and int(ds["ingested"].sum()) == 744
    monkeypatch.setattr(m, "get_rows", lambda *a, **k: _capacity_rows(2.0))
    assert p.run_partition(month, refresh=True)
    got = _open(p)["price"].sel(zone="SE1", direction="up", time=slice(*JAN[:1], "2026-01-31"))
    assert (got.dropna("time") == 2.0).all()
    assert "Creative Commons" in _open(p).attrs["license"]


def test_refresh_recent_last_months(monkeypatch):
    p = m.SvkProvider.__new__(m.SvkProvider)
    p.spec = m.DATASETS["afrr_capacity"]
    seen = []
    monkeypatch.setattr(
        p, "run_partition", lambda month, refresh=False, **k: seen.append(month) or True
    )
    assert p.refresh_recent(now=pd.Timestamp("2026-12-20")) == p.revision_months
    assert seen == [pd.Timestamp(f"2026-{k}-01") for k in (9, 10, 11)]


def test_timestamps_with_offsets_become_naive_utc():
    assert m._utc("2026-01-01T01:00:00+01:00") == pd.Timestamp("2026-01-01 00:00")
    assert m._utc("2026-01-01T00:00:00Z") == pd.Timestamp("2026-01-01 00:00")
    assert m._utc("2026-01-01T00:00:00") == pd.Timestamp("2026-01-01 00:00")
    series = m._utc(pd.Series(["2026-07-01T02:00:00+02:00", "2026-07-01T03:00:00+03:00"]))
    assert list(series) == [pd.Timestamp("2026-07-01 00:00")] * 2
    assert list(m._utc(pd.Series(["2026-07-01T00:00:00"]))) == [pd.Timestamp("2026-07-01 00:00")]
    rows = _flow_rows()[:2]
    rows[0]["start_time_utc"] = "2026-01-01T01:00:00+01:00"
    rows[1]["start_time_utc"] = "2026-01-01T01:15:00+01:00"
    ds = m.to_dataset(rows, "physical_flows", *JAN)
    assert int(ds["power"].notnull().sum()) == 2
    assert float(ds["power"].sel(link="SE3>SE4", time="2026-01-01 00:00")) == 100.5


def test_svk_assets_are_discovered_like_the_others():
    import importlib

    from dags import loader

    module = importlib.import_module("dags.assets.svk")
    keys = {k.to_user_string() for a in loader._load_one_module(module, "svk") for k in a.keys}
    assert keys == {"svk/svk_physical_flows", "svk/svk_afrr_capacity", "svk/svk_mfrr_capacity"}
