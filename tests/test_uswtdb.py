"""Offline tests for the USWTDB snapshot provider."""

import io
import zipfile

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.energy import uswtdb

CSV = """case_id,faa_ors,faa_asn,usgs_pr_id,eia_id,t_state,t_county,t_fips,p_name,p_year,p_tnum,p_cap,t_manu,t_model,t_cap,t_hh,t_rd,t_rsa,t_ttlh,t_retrofit,t_retro_yr,t_offshore,t_conf_atr,t_conf_loc,t_img_date,t_img_src,xlong,ylat
1,40-1,2021-A,,65511,OK,Ellis County,40045,25 Mile Creek,2022,2,8.4,Vestas,V150-4.2,4200,105,150,17671.46,180.1,0,,0,3,3,1/4/2023,Vantor,-99.75,36.49
2,,,5,,TX,X County,48001,Foo,,1,,,,,,,,,1,2020,0,2,1,,,-100.5,35.2
"""


def _table(tmp_path):
    path = tmp_path / "uswtdb_V9_1_20260928.csv"
    path.write_text(CSV)
    return path


def test_release_of():
    stamp, version = uswtdb.release_of("x/uswtdb_V9_1_20260928.csv")
    assert stamp == pd.Timestamp("2026-09-28") and version == "9.1"
    with pytest.raises(ValueError):
        uswtdb.release_of("other.csv")


def test_to_dataset_values_and_attrs(tmp_path):
    path = _table(tmp_path)
    stamp, version = uswtdb.release_of(path.name)
    ds = uswtdb.to_dataset(
        pd.read_csv(path, dtype={"faa_ors": str, "faa_asn": str, "t_img_date": str}), stamp, version
    )
    assert ds.sizes["time"] == 2
    assert (ds["time"].values == np.datetime64("2026-09-28")).all()
    assert ds["t_hh"].values[0] == 105 and np.isnan(ds["t_hh"].values[1])
    assert ds["p_name"].values[1] == "Foo" and ds["faa_asn"].values[1] == ""
    assert "public domain" in ds.attrs["license"] and ds.attrs["snapshot_date"] == "2026-09-28"


def test_fetch_skips_other_dates(local_config, tmp_path, monkeypatch):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("uswtdb_V9_1_20260928.csv", CSV)

    class Resp:
        content = buf.getvalue()

        def raise_for_status(self):
            pass

    monkeypatch.setattr(uswtdb.requests, "get", lambda *a, **k: Resp())
    provider = uswtdb.USWTDBProvider()
    assert provider.fetch(pd.Timestamp("2026-06-22"), temp_dir=tmp_path) == []
    assert len(provider.fetch(pd.Timestamp("2026-09-28"), temp_dir=tmp_path)) == 1


def test_roundtrip_and_append_second_release(local_config, tmp_path, monkeypatch):
    provider = uswtdb.USWTDBProvider()
    path = _table(tmp_path)
    monkeypatch.setattr(provider, "fetch", lambda it, temp_dir=None, **kw: [str(path)])
    assert provider.run_partition(pd.Timestamp("2026-09-28"), check_present=False)
    assert provider.missing_timesteps([pd.Timestamp("2026-09-28")]) == []
    assert provider.missing_timesteps([pd.Timestamp("2026-06-22")]) == [pd.Timestamp("2026-06-22")]
