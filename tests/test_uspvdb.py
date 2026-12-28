"""Offline tests for the USPVDB snapshot provider."""

import io
import zipfile

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.energy import uspvdb

V4 = """case_id,multi_poly,eia_id,p_state,p_county,ylat,xlong,p_area,p_img_date,p_dig_conf,p_name,p_year,p_pwr_reg,p_tech_pri,p_tech_sec,p_sys_type,p_axis,p_azimuth,p_tilt,p_battery,p_cap_ac,p_cap_dc,p_type,p_agrivolt,p_comm,p_zscore
400011,single,2953,OK,Canadian,35.4774,-97.6764,50723,20220621,4,Mustang,2015,SWPP,PV,c-si,ground,single-axis,180,25,,2.5,3,greenfield,non-agrivoltaic,community solar,-0.2
400012,single,2954,CA,Kern,35.0,-118.0,1000,20220621,3,Old,2012,CISO,PV,,rooftop,,-9999,,,1,1.2,greenfield,non-agrivoltaic,,0.1
"""
V1 = "OID_," + V4.split("\n")[0].replace(",p_sys_type", "").replace(",p_comm", "") + "\n"
V1 += "0,400011,single,2953,OK,Canadian,35.4774,-97.6764,50723,20220621,4,Mustang,2015,SWPP,PV,c-si,single-axis,180,25,,2.5,3,greenfield,non-agrivoltaic,-0.2\n"


def test_release_of():
    assert uspvdb.release_of("uspvdb_v4_0_20260414.csv") == (pd.Timestamp("2026-04-14"), "4.0")
    with pytest.raises(ValueError):
        uspvdb.release_of("Data_Dictionary_uspvdb_v4_20260414.csv")


def test_to_dataset_sentinels_and_missing_columns():
    ds = uspvdb.to_dataset(pd.read_csv(io.StringIO(V4)), pd.Timestamp("2026-04-14"), "4.0")
    assert ds.sizes["time"] == 2 and ds["p_cap_dc"].values[0] == 3
    assert np.isnan(ds["p_azimuth"].values[1]) and ds["p_azimuth"].values[0] == 180
    old = uspvdb.to_dataset(pd.read_csv(io.StringIO(V1)), pd.Timestamp("2023-11-08"), "1.0")
    assert old["p_sys_type"].values[0] == "" and old["p_axis"].values[0] == "single-axis"
    assert "public domain" in ds.attrs["license"]


def test_read_table_zip(tmp_path):
    path = tmp_path / "uspvdb_v1_0_20231108.zip"
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("Data_Dictionary_x.csv", "a,b\n1,2\n")
        zf.writestr("uspvdb_v1_0_20231108.csv", V1)
    assert len(uspvdb.read_table(str(path))) == 1


def test_list_releases_prefers_csv():
    class Resp:
        def __init__(self, files):
            self.files = files

        def raise_for_status(self):
            pass

        def json(self):
            return {"files": self.files}

    class Sess:
        def get(self, url, **kw):
            if "6671c479" in url:
                return Resp(
                    [
                        {"name": "uspvdb_v4_0_20260414.zip", "url": "z"},
                        {"name": "uspvdb_v4_0_20260414.csv", "url": "c"},
                        {"name": "CHANGELOG_uspvdb_v4_0_20260414.txt", "url": "t"},
                    ]
                )
            return Resp([{"name": "uspvdb_v1_0_20231108.zip", "url": "z1"}])

    found = uspvdb.list_releases(Sess())
    assert found[pd.Timestamp("2026-04-14")] == ("uspvdb_v4_0_20260414.csv", "c")
    assert found[pd.Timestamp("2023-11-08")][1] == "z1"


def test_roundtrip_two_releases(local_config, tmp_path, monkeypatch):
    provider = uspvdb.USPVDBProvider()
    p4 = tmp_path / "uspvdb_v4_0_20260414.csv"
    p4.write_text(V4)
    p1 = tmp_path / "uspvdb_v1_0_20231108.csv"
    p1.write_text(V1)
    files = {"2026-04-14": p4, "2023-11-08": p1}
    monkeypatch.setattr(
        provider, "fetch", lambda it, temp_dir=None, **kw: [str(files[str(it.date())])]
    )
    assert provider.run_partition(pd.Timestamp("2023-11-08"), check_present=False)
    assert provider.run_partition(pd.Timestamp("2026-04-14"), check_present=False)
    days = [pd.Timestamp("2023-11-08"), pd.Timestamp("2026-04-14"), pd.Timestamp("2025-04-30")]
    assert provider.missing_timesteps(days) == [pd.Timestamp("2025-04-30")]
