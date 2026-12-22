"""Offline tests for the E-PRTR / IED provider, on a tiny DuckDB file."""

import pandas as pd
import pytest

from planetary_datasets.providers.assets import eprtr_ied

duckdb = pytest.importorskip("duckdb")


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "eprtr.duckdb"
    con = duckdb.connect(str(path))
    con.execute(
        'CREATE TABLE "2_ProductionFacility" (fileId_EUReg BIGINT, Facility_INSPIRE_ID VARCHAR, '
        "nameOfFeature VARCHAR, parentCompanyName VARCHAR, facilityType VARCHAR, countryCode VARCHAR, "
        "city VARCHAR, postalCode VARCHAR, NUTSRegionSourceCode VARCHAR, mainActivityCode VARCHAR, "
        "mainActivityName VARCHAR, dateOfStartOfOperation VARCHAR, pointGeometryLat DOUBLE, "
        "pointGeometryLon DOUBLE, streetName VARCHAR)"
    )
    con.execute(
        'INSERT INTO "2_ProductionFacility" VALUES '
        "(1, 'EE.A.FACILITY', 'Old name', NULL, 'EPRTR', 'EE', 'Parnu', '80042', 'EE004', '9(c)', "
        "'Surface treatment', '01/01/00 00:00:00', 58.38, 24.53, 'Street'),"
        "(2, 'EE.A.FACILITY', 'Skano', 'Skano AS', 'EPRTR', 'EE', 'Parnu', '80042', 'EE004', '9(c)', "
        "'Surface treatment', '01/01/00 00:00:00', 58.38, 24.53, 'Street')"
    )
    con.execute(
        'CREATE TABLE "2f_PollutantRelease" (fileId_EPRTR_LCP BIGINT, PollutantReleaseId BIGINT, '
        "Facility_INSPIRE_ID VARCHAR, reportingYear BIGINT, pollutantCode VARCHAR, pollutantName VARCHAR, "
        "medium VARCHAR, totalPollutantQuantityKg DOUBLE, accidentalPollutantQuantityKG DOUBLE, "
        "methodCode VARCHAR, methodName VARCHAR)"
    )
    con.execute(
        'INSERT INTO "2f_PollutantRelease" VALUES '
        "(1, 1, 'EE.A.FACILITY', 2008, 'CO2', 'Carbon dioxide', 'AIR', 1.5e6, 0, 'M', 'Measured'),"
        "(1, 2, 'EE.A.FACILITY', 2007, 'TOC', 'Total organic carbon', 'WATER', 564000, NULL, 'C', 'Calculated'),"
        "(1, 3, 'XX.UNKNOWN', 2007, 'CO2', 'Carbon dioxide', 'AIR', 10, 0, 'E', 'Estimated')"
    )
    con.close()
    return str(path)


def test_read_releases_joins_latest_facility_and_orders(db):
    df = eprtr_ied.read_releases(db)
    assert df["ied_facility_id"].tolist() == ["EE.A.FACILITY", "EE.A.FACILITY", "XX.UNKNOWN"]
    assert df["year"].tolist() == [2007, 2008, 2007]
    assert (df["facility_name"].iloc[:2] == "Skano").all() and pd.isna(df["facility_name"].iloc[2])
    assert df.loc[1, "total_release_kg"] == 1.5e6 and df.loc[1, "latitude"] == 58.38
    assert df.loc[0, "start_of_operation"] == pd.Timestamp("2000-01-01")
    assert "street" not in " ".join(df.columns).lower()


def test_provider_roundtrip_and_other_months_skipped(local_config, db, monkeypatch):
    p = eprtr_ied.EPRTRIEDProvider()
    assert p.fetch(pd.Timestamp("2025-01-01")) == []
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **kw: [db, "16.0", "2026-02-20"])
    assert p.run_partition(pd.Timestamp("2026-02-01"))
    out = p.read()
    assert len(out) == 3 and out["snapshot_date"].iloc[0] == pd.Timestamp("2026-02-20")
    assert out["medium"].tolist() == ["WATER", "AIR", "AIR"]
