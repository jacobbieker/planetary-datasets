"""Offline tests for the Epoch AI data centre snapshot provider."""

import zipfile

import pandas as pd
import xarray as xr

from planetary_datasets.providers.energy import epoch_ai_data_centers as epoch


def _zip(tmp_path):
    path = tmp_path / "data_centers.zip"
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr(
            "data_centers.csv",
            "Name,Current H100 equivalents,Current power (MW),Current total capital cost (2025 USD billions),Owner,Users,Current chip types,Country,Address\n"
            'Site A,1000.5,"1,246",4.2,Acme #confident,,H100,United States,1 Main St\n',
        )
        zf.writestr(
            "data_center_timelines.csv",
            "Data center,Date,Construction status,Buildings operational,IT power (MW),Power (MW),H100 equivalents,Total capital cost (2025 USD billions)\n"
            "Site A,2025-02-28,Land clearing,0.0,0.0,0.0,0.0,0.0\n"
            "Site A,2025-09-08,Building 1 live,1.0,80.0,100.0,500.0,2.0\n",
        )
        zf.writestr(
            "data_center_chip_quantities.csv",
            "Handle,Date,Chip type,Number of Units,Chip type source,Number of Units source,Owner,User,Notes,Data center,Timeline\n"
            'h,2025-01-01,A100,"25,000",e,e,Acme,Beta,"note",Site A,2025-01-01\n',
        )
    return str(path)


def test_stack_and_dataset(tmp_path):
    table = epoch.stack_tables(_zip(tmp_path))
    ds = epoch.to_dataset(table, pd.Timestamp("2026-12-22"))
    assert ds.sizes["time"] == 4
    assert sorted(set(ds["dataset"].values)) == ["chip_quantities", "data_centers", "timelines"]
    assert float(ds["power_mw"].max()) == 1246.0 and float(ds["units"].max()) == 25000.0
    assert "Creative Commons Attribution" in ds.attrs["license"]


def test_roundtrip(local_config, tmp_path, monkeypatch):
    path = _zip(tmp_path)
    provider = epoch.EpochDataCentersProvider()
    day = epoch.snapshot_day()
    monkeypatch.setattr(provider, "fetch", lambda it, temp_dir=None, **kw: [path])
    assert provider.run_partition(day, check_present=False)
    assert provider.missing_timesteps([day]) == []
    repo = provider.get_icechunk_repo()
    stored = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert stored.sizes["time"] == 4 and stored.attrs["citation"].startswith("Epoch AI")
