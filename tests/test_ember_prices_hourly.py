"""Offline tests for the Ember hourly price provider (synthetic CSV)."""

import pandas as pd
import xarray as xr

from planetary_datasets.providers.energy import ember_prices_hourly as eph

HEADER = "Country,ISO3 Code,Datetime (UTC),Datetime (Local),Price (EUR/MWhe)\n"


def _csv(tmp_path, rows):
    path = tmp_path / "all_countries.csv"
    path.write_text(HEADER + "".join(f"{r}\n" for r in rows))
    return str(path)


def _rows():
    rows = []
    # Germany: spring clock change (CET -> CEST on 2025-03-30 01:00 UTC) and the 15-min seam.
    for h, (utc, loc) in enumerate(
        [
            ("2025-03-30 00:00:00", "2025-03-30 01:00:00"),
            ("2025-03-30 01:00:00", "2025-03-30 03:00:00"),
            ("2025-03-30 02:00:00", "2025-03-30 04:00:00"),
        ]
    ):
        rows.append(f"Germany,DEU,{utc},{loc},{10 + h}.5")
    rows.append("Germany,DEU,2025-03-30 02:00:00,2025-03-30 04:00:00,99.0")  # duplicate, last wins
    # Kosovo starts later; Moldova not at all in this window.
    rows.append("Kosovo,XKX,2025-03-30 02:00:00,2025-03-30 04:00:00,55.25")
    # Sub-hourly (15 min) stamps in another country, in April.
    for m in (0, 15, 30, 45):
        rows.append(f"Spain,ESP,2025-04-01 00:{m:02d}:00,2025-04-01 02:{m:02d}:00,{m}.0")
    rows.append("Spain,ESP,2025-04-01 01:00:00,2025-04-01 03:00:00,70.0")
    rows.append("Spain,ESP,2025-05-01 00:00:00,2025-05-01 02:00:00,1.0")
    return rows


def test_load_dedup_sort_and_resolution(tmp_path):
    table = eph.load_table(_csv(tmp_path, _rows()))
    assert table["time"].is_monotonic_increasing
    de = table[table["country"] == "Germany"]
    assert len(de) == 3 and float(de["price_eur_mwh"].iloc[-1]) == 99.0
    res = eph.resolution_minutes(table)
    assert set(res[(table["country"] == "Germany").to_numpy()]) == {60}
    es = (table["country"] == "Spain").to_numpy() & (table["time"] < "2025-04-01 01:00").to_numpy()
    assert set(res[es]) == {15}
    assert res[(table["country"] == "Kosovo").to_numpy()][0] == 60


def test_dataset_attrs_and_utc_vs_local(tmp_path):
    table = eph.load_table(_csv(tmp_path, _rows()))
    ds = eph.to_dataset(table, "2026-12-23")
    de = ds.where(ds["country"] == "Germany", drop=True)
    offset = (de["local_time"].values - de["time"].values) // pd.Timedelta(hours=1).to_timedelta64()
    assert offset.tolist() == [1, 2, 2]
    assert "CC-BY-4.0" in ds.attrs["license"] and ds.attrs["license_url"].startswith("https://")
    assert ds["price_eur_mwh"].dtype == "float32"


def test_roundtrip_month_window(local_config, tmp_path, monkeypatch):
    path = _csv(tmp_path, _rows())
    provider = eph.EmberPricesHourlyProvider()
    monkeypatch.setattr(provider, "fetch", lambda it, temp_dir=None, **kw: [path])
    march = pd.Timestamp("2025-03-01")
    assert provider.run_partition(march, check_present=False)
    assert provider.run_partition(pd.Timestamp("2025-04-01"), check_present=False)
    assert provider.missing_timesteps([march, pd.Timestamp("2025-06-01")]) == [
        pd.Timestamp("2025-06-01")
    ]
    repo = provider.get_icechunk_repo()
    stored = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert stored.sizes["time"] == 4 + 5  # March: 3 DE + 1 Kosovo; April: 5 Spain
    assert stored["resolution_minutes"].values.tolist().count(15) == 5
