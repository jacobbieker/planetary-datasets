"""Offline tests for the EU ETS provider, on a synthetic data package."""

import zipfile

import pandas as pd
import pytest

from planetary_datasets.providers.assets import eu_ets

INSTALLATIONS = (
    "id,name,permitID,eperID,ets_id,registry_id,registry_name,activity_id,activity_name,"
    "permit_revocation_date,city,postal_code,address_main,address_secondary,"
    "year_of_first_emissions,year_of_last_emissions,snapshot_date,created_at\n"
    "AT_1,Calmit Bad Ischl,P1,,euets,AT,Austria,29,Production of lime,,Bad Ischl,4820,Main 1,,2005,,2026-11-06,x\n"
    "CZ_9,Some Airline,Version 1,,euets,CZ,Czech Republic,10,Aircraft operator,2020-01-01,-,-,-,,2024,,2026-11-06,x\n"
)
LOCATIONS = "installation_id,latitude,longitude,source,created_at\nAT_1,47.71,13.62,geoapify,x\n"
COMPLIANCE = (
    "installation_id,year,installation_name,registry_id,registry_name,allocated,allocated_free,"
    "allocated_ch,allocated_reserve,allocated_transitional,verified,verified_ch,surrendered,"
    "surrendered_eua,surrendered_euaa,surrendered_chu,surrendered_chua,surrendered_eru_from_aau,"
    "surrendered_former_eua,surrendered_cer,excluded,excluded_ch,snapshot_date,created_at\n"
    "AT_1,2005,Calmit,AT,Austria,44894,44894.0,,0.0,0.0,41399.0,,41399.0,,,,,,,,False,False,d,c\n"
    "AT_1,2006,Calmit,AT,Austria,44894,44894.0,,0.0,0.0,42708.0,,42708.0,,,,,,,,False,False,d,c\n"
    "CZ_9,2024,Some Airline,CZ,Czech Republic,10,10.0,,,,8.0,,8.0,,,,,,,,True,False,d,c\n"
)
IED = (
    "installation_id,facility_inspire_id,match_probability\n"
    "AT_1,AT.EEA/1.FACILITY,0.4\nAT_1,AT.CAED/2.FACILITY,0.99\n"
)


def xr_rows(session):
    import xarray as xr

    return xr.open_zarr(session.store, consolidated=False)["installation_id"].values


@pytest.fixture
def package(tmp_path):
    path = tmp_path / "eutl_data_package_2026-11-06.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("installations.csv", INSTALLATIONS)
        z.writestr("installation_locations.csv", LOCATIONS)
        z.writestr("compliance.csv", COMPLIANCE)
        z.writestr("map_installation_to_eid_facility.csv", IED)
    return str(path)


def test_package_date():
    assert eu_ets.package_date("eutl_data_package_2026-07-21.zip") == pd.Timestamp("2026-07-21")
    with pytest.raises(ValueError):
        eu_ets.package_date("nope.zip")


def test_provider_joins_and_roundtrips(local_config, package, monkeypatch):
    p = eu_ets.EUETSProvider()
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **kw: [package, "2026-11-06"])
    assert p.run_partition(pd.Timestamp("2026-11-01"))
    out = p.read()
    assert len(out) == 3 and out["snapshot_date"].iloc[0] == pd.Timestamp("2026-11-06")
    first = out.iloc[0]
    assert first["verified_emissions_t"] == 41399.0 and first["country_code"] == "AT"
    assert first["latitude"] == 47.71 and first["ied_facility_id"] == "AT.CAED/2.FACILITY"
    assert first["activity"] == "Production of lime" and first["excluded"] == 0
    airline = out.iloc[2]
    assert (
        pd.isna(airline["latitude"])
        and airline["excluded"] == 1
        and airline["ied_facility_id"] == ""
    )
    assert airline["permit_revoked"] == pd.Timestamp("2020-01-01")


def test_older_package_without_ied_map(local_config, tmp_path, monkeypatch):
    path = tmp_path / "eutl_data_package_2026-06-20.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("installations.csv", INSTALLATIONS)
        z.writestr("installation_locations.csv", LOCATIONS)
        z.writestr("compliance.csv", COMPLIANCE)
    p = eu_ets.EUETSProvider()
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **kw: [str(path), "2026-06-20"])
    assert p.run_partition(pd.Timestamp("2026-06-01"))
    out = p.read()
    assert len(out) == 3 and (out["ied_facility_id"] == "").all()
    assert out["ied_match_probability"].isna().all()


def test_multiple_locations_do_not_duplicate_rows(local_config, tmp_path, monkeypatch):
    path = tmp_path / "eutl_data_package_2026-11-06.zip"
    locations = LOCATIONS + "AT_1,48.0,14.0,geoapify,x\nAT_1,,,geoapify,x\n"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("installations.csv", INSTALLATIONS)
        z.writestr("installation_locations.csv", locations)
        z.writestr("compliance.csv", COMPLIANCE)
    p = eu_ets.EUETSProvider()
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **kw: [str(path), "2026-11-06"])
    assert p.run_partition(pd.Timestamp("2026-11-01"))
    out = p.read()
    assert len(out) == len(COMPLIANCE.strip().splitlines()) - 1
    assert not out.duplicated(["installation_id", "year"]).any()
    assert out.iloc[0]["latitude"] == 47.71 and out.iloc[0]["longitude"] == 13.62


def test_read_drops_rows_duplicated_by_old_snapshots(local_config, tmp_path, monkeypatch):
    path = tmp_path / "eutl_data_package_2026-11-06.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("installations.csv", INSTALLATIONS)
        z.writestr("installation_locations.csv", LOCATIONS + "AT_1,48.0,14.0,geoapify,x\n")
        z.writestr("compliance.csv", COMPLIANCE)
    p = eu_ets.EUETSProvider()
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **kw: [str(path), "2026-11-06"])
    # the old build kept every location row, repeating AT_1's compliance rows
    monkeypatch.setattr(eu_ets, "one_location", lambda loc: loc)
    assert p.run_partition(pd.Timestamp("2026-11-01"))
    ds = p.get_icechunk_repo().readonly_session("main")
    assert len(xr_rows(ds)) == 5
    out = p.read()
    assert len(out) == 3 and not out.duplicated(["installation_id", "year"]).any()
    assert out.iloc[0]["latitude"] == 47.71
