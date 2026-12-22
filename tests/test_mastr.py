"""Offline tests for the MaStR providers, on a synthetic export zip."""

import zipfile

import pandas as pd
import pytest

from planetary_datasets.providers.assets import mastr


def _xml(root, record, rows):
    body = "".join(
        f"<{record}>" + "".join(f"<{k}>{v}</{k}>" for k, v in row.items()) + f"</{record}>"
        for row in rows
    )
    return f"<?xml version='1.0' encoding='UTF-16'?><{root}>{body}</{root}>".encode("utf-16")


CATALOG = [
    {"Id": "35", "Wert": "In Betrieb", "KatalogKategorieId": "4"},
    {"Id": "2497", "Wert": "Wind", "KatalogKategorieId": "150"},
    {"Id": "888", "Wert": "Windkraft an Land", "KatalogKategorieId": "87"},
    {"Id": "1405", "Wert": "Hessen", "KatalogKategorieId": "101"},
    {"Id": "524", "Wert": "Batterie", "KatalogKategorieId": "29"},
]
WIND = [
    {"EinheitMastrNummer": "SEE1", "DatumLetzteAktualisierung": "2024-12-13T10:28:30.8118541",
     "EinheitBetriebsstatus": "35", "Energietraeger": "2497", "Bruttoleistung": "3000.000",
     "Nettonennleistung": "3000.000", "WindAnLandOderAufSee": "888", "Bundesland": "1405",
     "Rotordurchmesser": "115.710", "Nabenhoehe": "149.080", "Laengengrad": "9.739374",
     "Breitengrad": "51.270068", "Inbetriebnahmedatum": "2017-09-01", "Strasse": "Secret",
     "Buergerenergie": "0", "Typenbezeichnung": "E-115", "AnschlussAnHoechstOderHochSpannung": "1"},
    {"EinheitMastrNummer": "SEE2", "DatumLetzteAktualisierung": "2025-01-01T00:00:00",
     "EinheitBetriebsstatus": "99", "Bruttoleistung": "2.5"},
]  # fmt: skip
STORAGE = [
    {"EinheitMastrNummer": "SEE3", "SpeMastrNummer": "SSE1", "Technologie": "524",
     "Bruttoleistung": "5.0", "DatumLetzteAktualisierung": "2025-01-01T00:00:00"},
    {"EinheitMastrNummer": "SEE4", "SpeMastrNummer": "SSE2", "Technologie": "524",
     "Bruttoleistung": "7.0", "DatumLetzteAktualisierung": "2025-01-01T00:00:00"},
]  # fmt: skip
ANLAGEN = [{"MaStRNummer": "SSE1", "NutzbareSpeicherkapazitaet": "10.5"}]


@pytest.fixture
def export(tmp_path):
    path = tmp_path / "Gesamtdatenexport_20261001_26.1.zip"
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("Katalogwerte.xml", _xml("Katalogwerte", "Katalogwert", CATALOG))
        z.writestr("EinheitenWind.xml", _xml("EinheitenWind", "EinheitWind", WIND[:1]))
        z.writestr("EinheitenWind_2.xml", _xml("EinheitenWind", "EinheitWind", WIND[1:]))
        z.writestr("EinheitenStromSpeicher.xml", _xml("X", "EinheitStromSpeicher", STORAGE))
        z.writestr("AnlagenStromSpeicher.xml", _xml("X", "AnlageStromSpeicher", ANLAGEN))
    return str(path)


PAGE = """
<a href="https://download.marktstammdatenregister.de/Gesamtdatenexport_20261222_26.2.zip">d</a>
<a href="https://download.marktstammdatenregister.de/Stichtag/Gesamtdatenexport_20251001_25.1.zip">a</a>
<a href="https://download.marktstammdatenregister.de/Stichtag/Gesamtdatenexport_20251001_25.2.zip">b</a>
<a href="https://download.marktstammdatenregister.de/Stichtag/Gesamtdatenexport_20230401_22.2_e9dfe43b5f3d4b3cba437ca86729c43f.zip">c</a>
"""


def test_exports_from_page_picks_newest_version():
    found = mastr.exports_from_page(PAGE)
    assert list(found) == [
        pd.Timestamp("2023-04-01"),
        pd.Timestamp("2025-10-01"),
        pd.Timestamp("2026-12-22"),
    ]
    assert found[pd.Timestamp("2025-10-01")].endswith("25.2.zip")


def test_members_and_utf16_table(export):
    zf = mastr.open_export(export)
    assert mastr.members(zf, "EinheitenWind") == ["EinheitenWind.xml", "EinheitenWind_2.xml"]
    frame = mastr.table(zf, "EinheitenWind", "EinheitWind", mastr.WIND, mastr.read_catalog(zf))
    assert len(frame) == 2
    row = frame.iloc[0]
    assert row["operating_status"] == "In Betrieb" and row["land_or_sea"] == "Windkraft an Land"
    assert row["state"] == "Hessen" and row["net_power_kw"] == 3000.0
    assert row["hub_height_m"] == 149.08 and row["high_voltage_connection"] == 1
    assert row["commissioned"] == pd.Timestamp("2017-09-01") and row["citizen_energy"] == 0
    assert frame.iloc[1]["operating_status"] == "99"  # unresolved code kept
    assert frame.iloc[1]["high_voltage_connection"] == -1 and pd.isna(frame.iloc[1]["latitude"])
    assert "Secret" not in frame.to_string()


def test_wind_provider_roundtrip(local_config, export, monkeypatch):
    p = mastr.MaStRWindProvider()
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **kw: [export, "2026-10-01"])
    assert p.run_partition(pd.Timestamp("2026-10-01"))
    assert not p.run_partition(pd.Timestamp("2026-10-01"))
    out = p.read()
    assert out["mastr_id"].tolist() == ["SEE1", "SEE2"]
    assert out["snapshot_date"].iloc[0] == pd.Timestamp("2026-10-01")


def test_storage_capacity_join(local_config, export, monkeypatch):
    p = mastr.MaStRStorageProvider()
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **kw: [export, "2026-10-01"])
    assert p.run_partition(pd.Timestamp("2026-10-01"))
    out = p.read()
    assert out["usable_capacity_kwh"].iloc[0] == 10.5 and pd.isna(
        out["usable_capacity_kwh"].iloc[1]
    )
    assert out["technology"].tolist() == ["Batterie", "Batterie"]


def test_placeholder_dates_become_missing():
    raw = pd.Series(["2017-09-01", "9999-12-31", None, "1900-01-01T00:00:00"], dtype=object)
    out = mastr._convert(raw, "d", {})
    assert out.dtype == "datetime64[ns]"
    assert out.iloc[0] == pd.Timestamp("2017-09-01") and out.iloc[3] == pd.Timestamp("1900-01-01")
    assert out.iloc[[1, 2]].isna().all()
