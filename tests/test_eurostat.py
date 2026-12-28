"""Offline tests for the Eurostat snapshot providers."""

import pandas as pd
import xarray as xr

from planetary_datasets.providers.energy import eurostat


def test_period_start():
    s = pd.Series(["2011", "2011-03", "2011-S1", "2011-S2", "2011-Q3"])
    assert [f"{d:%Y-%m-%d}" for d in eurostat.period_start(s)] == [
        "2011-01-01", "2011-03-01", "2011-01-01", "2011-07-01", "2011-07-01",
    ]  # fmt: skip


def _files(tmp_path, nuts=False):
    if nuts:
        text = (
            "DATAFLOW,LAST UPDATE,freq,sex,unit,age,geo,TIME_PERIOD,OBS_VALUE,"
            "OBS_FLAG,CONF_STATUS\n"
            "X,d,A,F,NR,TOTAL,AL011,2014,1396172,,\n"
        )
        path = tmp_path / "demo_r_pjangrp3.csv"
    else:
        text = (
            "DATAFLOW,LAST UPDATE,freq,unit,indic_nrg,geo,TIME_PERIOD,OBS_VALUE,"
            "OBS_FLAG,CONF_STATUS\n"
            "X,d,M,NR,HDD,AT,1980-01,512.5,,\nX,d,M,NR,CDD,AT,1980-01,0.0,p,\n"
        )
        path = tmp_path / "nrg_chdd_m.csv"
    path.write_text(text)
    return [str(path)]


def test_dataset(tmp_path):
    t = eurostat.load_table("nrg_chdd_m", _files(tmp_path)[0])
    ds = eurostat.to_dataset(t, pd.Timestamp("2026-12-01"), {"title": "t"})
    assert ds.sizes["time"] == 2 and float(ds["value"].max()) == 512.5
    assert set(ds["indic_nrg"].values) == {"HDD", "CDD"} and "siec" in ds
    assert "authorised" in ds.attrs["license"]


def test_roundtrip(local_config, tmp_path, monkeypatch):
    for cls, nuts in (
        (eurostat.EurostatEnergyProvider, False),
        (eurostat.EurostatNutsProvider, True),
    ):
        provider = cls()
        files = _files(tmp_path, nuts)
        month = eurostat.snapshot_month()
        monkeypatch.setattr(provider, "fetch", lambda it, temp_dir=None, f=files, **kw: f)
        assert provider.run_partition(month, check_present=False)
        assert provider.missing_timesteps([month]) == []
        store = provider.get_icechunk_repo().readonly_session("main").store
        assert xr.open_zarr(store, consolidated=False).sizes["time"] == (1 if nuts else 2)
