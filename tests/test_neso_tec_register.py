"""Offline tests for the NESO register snapshot provider."""

import pandas as pd
import pytest

from planetary_datasets.providers.grid import neso_tec_register as neso

TEC = (
    "﻿Project Name,Customer Name,Connection Site,Stage,MW Connected,MW Increase / Decrease,"
    "Cumulative Total Capacity (MW),MW Effective From,Project Status,Agreement Type,HOST TO,"
    "Plant Type,Project ID,Project Number,Gate\n"
    "Wind A,Cust A,Site A,1,0,92.4,92.4,31/10/2034,Scoping,Embedded,NGET,Wind Onshore,id1,PRO-1,2\n"
    'Storage B,Cust B,Site B,,10,0,"1,010.5",,Built,Direct Connection,SPT,'
    'Energy Storage System,id2,PRO-2,\n'
)
TEC_RENAMED = TEC.replace("MW Increase / Decrease", "MW Change").replace(
    "Cumulative Total Capacity (MW)", "MW Cumulative Total Capacity"
)
IC = (
    "Project Name,Customer Name,Connection Site,Stage,MW Import - Current,MW Export - Current,"
    "MW Import - Increase / Decrease,MW Export - Increase / Decrease,MW Import - Total,"
    "MW Export - Total,MW Effective From,Project Status,HOST TO,Project Number,Gate\n"
    "Link,X LTD,Site,,0,0,1800,1800,1800,1800,30/08/2030,Scoping,NGET,PRO-9,\n"
)


@pytest.fixture
def files(tmp_path):
    tec = tmp_path / "tec__20261217__tec-register-17-december-2026.csv"
    ic = tmp_path / "interconnector__20261217__interconnector-register-17-december-2026.csv"
    tec.write_text(TEC, encoding="utf-8")
    ic.write_text(IC, encoding="utf-8")
    return [str(tec), str(ic)]


def test_snapshot_date_from_name_then_last_modified():
    assert neso.snapshot_date("x/tec-register-17-december-2026.csv", None) == pd.Timestamp(
        "2026-12-17"
    )
    assert neso.snapshot_date("x/tec.csv", "2026-12-18T18:10:11.6") == pd.Timestamp("2026-12-18")
    assert neso.snapshot_date("x/tec.csv", None) is None


def test_read_register_both_column_spellings(tmp_path):
    for text in (TEC, TEC_RENAMED):
        path = tmp_path / "t.csv"
        path.write_text(text, encoding="utf-8")
        df = neso.read_register(str(path), "tec")
        assert df["mw_cumulative_total"].tolist() == [92.4, 1010.5]
        assert df["mw_change"].tolist() == [92.4, 0.0]
        assert df["mw_effective_from"].iloc[0] == pd.Timestamp("2034-10-31")
        assert pd.isna(df["mw_effective_from"].iloc[1])


def test_to_dataset_merges_registers(files):
    tables = {
        "tec": (pd.Timestamp("2026-12-17"), neso.read_register(files[0], "tec")),
        "interconnector": (
            pd.Timestamp("2026-12-17"),
            neso.read_register(files[1], "interconnector"),
        ),
    }
    ds = neso.to_dataset(tables)
    assert ds.sizes["time"] == 3 and set(ds["register"].values) == {"tec", "interconnector"}
    assert ds["mw_import_total"].values[2] == 1800.0 and pd.isna(ds["mw_import_total"].values[0])
    assert ds["gate"].values[0] == "2" and ds["agreement_type"].values[2] == ""
    assert "Supported by National Energy SO Open Data" in ds.attrs["license"]


def test_roundtrip_window_skip(local_config, files, monkeypatch):
    provider = neso.NesoTecRegisterProvider()
    day = pd.Timestamp("2026-12-17")
    monkeypatch.setattr(
        neso,
        "current_resources",
        lambda *a, **k: {
            "tec": ("https://x/tec.csv", day),
            "interconnector": ("https://x/i.csv", day),
        },
    )
    names = {"tec": files[0], "interconnector": files[1]}
    monkeypatch.setattr(
        neso,
        "download_one",
        lambda url, dest, **k: names["tec" if "tec" in url else "interconnector"],
    )
    assert provider.run_partition(pd.Timestamp("2026-12-18"), check_present=False)
    assert provider.fetch(pd.Timestamp("2026-12-25")) == []
    assert provider.missing_timesteps([pd.Timestamp("2026-12-17")]) == []
    assert provider.missing_timesteps([pd.Timestamp("2026-12-24")]) == [pd.Timestamp("2026-12-24")]
