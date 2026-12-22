"""Offline tests for the UK EV adoption provider and the ODS reader."""

import zipfile

import pandas as pd
import pytest

from planetary_datasets.common import ods
from planetary_datasets.providers.energy import uk_ev_adoption as ev

NS = (
    'xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0" '
    'xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0" '
    'xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0"'
)


def _cell(value):
    if value is None:
        return "<table:table-cell/>"
    if isinstance(value, float):
        return f'<table:table-cell office:value-type="float" office:value="{value}"/>'
    return (
        f'<table:table-cell office:value-type="string"><text:p>{value}</text:p></table:table-cell>'
    )


def _write_ods(path, sheets):
    body = ""
    for name, rows in sheets.items():
        body += f'<table:table table:name="{name}">'
        for row in rows:
            body += "<table:table-row>" + "".join(_cell(v) for v in row) + "</table:table-row>"
        body += "</table:table>"
    xml = (
        f'<?xml version="1.0"?><office:document-content {NS}><office:body><office:spreadsheet>'
        f"{body}</office:spreadsheet></office:body></office:document-content>"
    )
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr("content.xml", xml)
    return str(path)


@pytest.fixture
def workbooks(tmp_path):
    evci = _write_ods(
        tmp_path / "evci9001.ods",
        {
            "Cover": [["Last updated: 25 November 2026"]],
            "1a": [
                ["Table 1a"],
                ["Local authority / region code", "Name", "Oct-19", "Jan-20 [Note 14]"],
                ["K02000001", "United Kingdom", 15116.0, 16505.0],
                ["E07000223", "Adur", 10.0, "[x]"],
            ],
            "1b": [
                [
                    "Local authority / region code",
                    "Name",
                    "Oct-19\n(25kW and above)",
                    "Jan-20\n(25kW and above)",
                ],
                ["K02000001", "United Kingdom", 2495.0, 2829.0],
            ],
            "3": [
                ["Year", "Month", "Total", "50kW", "Rapid former"],
                [2019.0, "July", 14000.0, "[x]", 2000.0],
                [2019.0, "October", 15116.0, "[x]", 2495.0],
            ],
        },
    )
    head = [
        "Units",
        "Fuel",
        "Keepership",
        "ONS Sort",
        "ONS Code",
        "ONS Geography",
        "2026 Q2",
        "2026 Q1",
    ]
    veh132 = _write_ods(
        tmp_path / "veh0132.ods",
        {
            "Cover_sheet": [["Last updated: 23 September 2026"]],
            "VEH0132": [
                ["t"],
                head,
                [
                    "Numbers",
                    "Battery electric",
                    "Company",
                    1.0,
                    "K02000001",
                    "United Kingdom",
                    1154002.0,
                    1096140.0,
                ],
            ],
        },
    )
    head2 = [
        "Units",
        "BodyType",
        "Fuel",
        "Keepership",
        "ONS Sort",
        "ONS Code",
        "ONS Geography",
        "2026 Q2",
        "2026 Q1",
    ]
    veh142 = _write_ods(
        tmp_path / "veh0142.ods",
        {
            "Cover_sheet": [["Last updated: 23 September 2026"]],
            "VEH0142": [
                ["t"],
                head2,
                [
                    "Number",
                    "Cars",
                    "Battery electric",
                    "Private",
                    1.0,
                    "[z]",
                    "Unknown",
                    5.0,
                    "[x]",
                ],
            ],
        },
    )
    return evci, veh132, veh142


def test_ods_reader(tmp_path):
    path = _write_ods(tmp_path / "a.ods", {"S": [["a", 1.0], [None], ["b", None, 2.0]]})
    assert ods.sheet_names(path) == ["S"]
    assert list(ods.read_rows(path, "S")) == [["a", 1.0], ["b", None, 2.0]]


def test_load_all_long_table(workbooks):
    ev.load_all.cache_clear()
    table = ev.load_all(*workbooks)
    uk = table[(table.area_code == "K02000001") & (table.measure == "public_charging_devices")]
    assert uk.set_index("time")["value"].to_dict() == {
        pd.Timestamp("2019-07-01"): 14000.0,
        pd.Timestamp("2019-10-01"): 15116.0,
        pd.Timestamp("2020-01-01"): 16505.0,
    }
    rapid = table[table.measure == "public_charging_devices_rapid"]
    assert set(rapid.note) == {"25kW and above", "25kW and above (former definition)"}
    bev = table[(table.measure == "ulev_vehicles") & (table.time == "2026-06-30")].iloc[0]
    assert bev["value"] == 1154002.0 and bev["time"] == pd.Timestamp("2026-06-30")
    assert bev["release"] == "2026-09-23"
    pif = table[table.measure == "plug_in_vehicles"]
    assert len(pif) == 1 and pif.iloc[0]["area_code"] == "" and pif.iloc[0]["body_type"] == "Cars"


def test_roundtrip_appends_quarters(local_config, workbooks, monkeypatch):
    ev.load_all.cache_clear()
    provider = ev.UKEVAdoptionProvider()
    monkeypatch.setattr(ev, "resolve_urls", lambda *a, **k: dict(zip(ev.FILES, workbooks)))
    monkeypatch.setattr(ev, "download_one", lambda url, dest, **k: url)
    assert provider.run_partition(pd.Timestamp("2019-10-01"), check_present=False)
    assert provider.run_partition(pd.Timestamp("2020-01-01"), check_present=False)
    assert not provider.run_partition(pd.Timestamp("2030-01-01"), check_present=False)
    quarters = [pd.Timestamp(q) for q in ("2019-10-01", "2020-01-01", "2020-04-01")]
    assert provider.missing_timesteps(quarters) == [pd.Timestamp("2020-04-01")]
