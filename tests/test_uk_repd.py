"""Offline tests for the UK REPD provider."""

import pandas as pd
import pytest

from planetary_datasets.providers.assets import uk_repd

CSV = (
    "Old Ref ID,Ref ID,Record Last Updated (dd/mm/yyyy),Operator (or Applicant),Site Name,"
    "Technology Type,Installed Capacity (MWelec),No. of Turbines,Development Status,"
    "Development Status (short),X-coordinate,Y-coordinate,Planning Application Submitted,"
    "Operational,Are they re-applying (Old REPD Ref) \n"
    ",1,16/01/2026,Op å Ltd,Farm A,Wind Onshore,19.8,3,Operational,Operational,"
    "256000,665000,16/04/2004,01/05/2007,\n"
    "N1,2,01/02/2025,Op B,Farm B,Solar Photovoltaics, ,,Awaiting Construction,"
    "Awaiting Construction,\t91228,,,,\n"
)
PAGE = (
    '<a href="https://assets.publishing.service.gov.uk/media/abc/REPD_Publication_Q3_2026.csv">'
    "Renewable Energy Planning Database (REPD): October 2026 (CSV)</a>"
)


@pytest.fixture
def csv_path(tmp_path):
    path = tmp_path / "r.csv"
    path.write_bytes(CSV.encode("cp1252"))
    return str(path)


def test_release_from_page():
    url, month = uk_repd.release_from_page(PAGE)
    assert url.endswith("REPD_Publication_Q3_2026.csv") and month == pd.Timestamp("2026-10-01")
    with pytest.raises(ValueError):
        uk_repd.release_from_page("<html></html>")


def test_parse_types_dates_and_position(csv_path):
    df = uk_repd.parse(csv_path)
    assert df["operator"].tolist() == ["Op å Ltd", "Op B"]
    assert df.loc[0, "capacity_mw"] == 19.8 and pd.isna(df.loc[1, "capacity_mw"])
    assert df.loc[0, "operational"] == pd.Timestamp("2007-05-01")
    assert pd.isna(df.loc[1, "operational"])
    assert df.loc[0, "x_osgb"] == 256000 and df.loc[1, "x_osgb"] == 91228
    assert 55 < df.loc[0, "latitude"] < 56.5 and -5 < df.loc[0, "longitude"] < -3
    assert pd.isna(df.loc[1, "latitude"])  # y missing


def test_provider_roundtrip(local_config, csv_path, monkeypatch):
    p = uk_repd.UKREPDProvider()
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **kw: [csv_path])
    assert p.run_partition(pd.Timestamp("2026-10-01"))
    out = p.read()
    assert len(out) == 2 and out["site_name"].tolist() == ["Farm A", "Farm B"]
    assert out["snapshot_date"].iloc[0] == pd.Timestamp("2026-10-01")
