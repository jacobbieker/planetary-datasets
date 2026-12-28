"""Offline tests for the Ember snapshot provider."""

import pandas as pd

from planetary_datasets.providers.energy import ember


def _csvs(tmp_path):
    gen = (
        "Area,ISO 3 code,Date,Area type,Electricity source,Is aggregated source,Generation (TWh),"
        "Share of generation (%),Emissions (MtCO2e),Emissions intensity (gCO2e/kWh),Continent,"
        "Ember region,EU member,OECD member,G20 member,G7 member,ASEAN member\n"
        "Germany,DEU,2024-01-01,Country or economy,Demand,False,40.5,,,,Europe,Europe,True,True,True,True,False\n"
        "Germany,DEU,2024-01-01,Country or economy,Solar,False,2.5,6.1,0.1,40.0,Europe,Europe,True,True,True,True,False\n"
    )
    yr = gen.replace("Date", "Year").replace("2024-01-01", "2024")
    yr = yr.replace("Ember region", "Capacity (GW),Ember region").replace(
        "Europe,Europe", "Europe,12.5,Europe", 1
    )
    price = "Country,ISO3 Code,Date,Price (EUR/MWhe)\nAustria,AUT,2024-01-01,42.5\n"
    paths = {}
    for name, text in {
        "generation_monthly": gen,
        "generation_yearly": None,
        "price_monthly": price,
        "price_daily": price.replace("2024-01-01", "2024-01-02"),
    }.items():
        if text is None:
            text = (
                "Area,ISO 3 code,Year,Area type,Electricity source,Is aggregated source,Generation (TWh),"
                "Capacity (GW)\nGermany,DEU,2024,Country or economy,Solar,False,60.0,81.0\n"
            )
        path = tmp_path / f"{name}.csv"
        path.write_text(text)
        paths[name] = str(path)
    return paths


def test_load_and_dataset(tmp_path):
    paths = _csvs(tmp_path)
    tables = [ember.load_table(n, p) for n, p in paths.items()]
    assert tables[1]["date"].iloc[0] == pd.Timestamp("2024-01-01")
    ds = ember.to_dataset(
        pd.concat(tables, ignore_index=True), pd.Timestamp("2026-12-01"), "2026-12-22"
    )
    assert ds.sizes["time"] == 5
    assert set(ds["dataset"].values) == set(paths)
    assert float(ds["price_eur_mwh"].max()) == 42.5 and float(ds["capacity_gw"].max()) == 81.0
    assert (ds["source"].values == "Demand").sum() == 1
    assert "CC-BY-4.0" in ds.attrs["license"] and ds.attrs["snapshot_date"] == "2026-12-22"


def test_roundtrip_current_month_only(local_config, tmp_path, monkeypatch):
    paths = _csvs(tmp_path)
    provider = ember.EmberProvider()
    month = ember.snapshot_month()
    monkeypatch.setattr(provider, "fetch", lambda it, temp_dir=None, **kw: list(paths.values()))
    assert provider.run_partition(month, check_present=False)
    assert provider.missing_timesteps([month]) == []
    ds = provider.get_icechunk_repo()
    import xarray as xr

    stored = xr.open_zarr(ds.readonly_session("main").store, consolidated=False)
    assert stored.sizes["time"] == 5 and stored.attrs["license"].startswith("Ember content")
