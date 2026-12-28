"""Offline tests for the Boiler Upgrade Scheme provider."""

import zipfile

import pandas as pd
import pytest

from planetary_datasets.providers.energy import uk_bus_heatpumps as bus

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
def workbook(tmp_path):
    return _write_ods(
        tmp_path / "bus.ods",
        {
            "Cover_Sheet": [
                ["Boiler Upgrade Scheme"],
                ["These statistics were published on 22 December 2026."],
            ],
            "M1_1": [
                ["Table M1.1"],
                ["Voucher status", "Technology type", "May\n2022", "Jun\n2022"],
                ["Redemptions paid", "All technology types", 7.0, 146.0],
            ],
            "M1_2": [
                ["Table M1.2"],
                ["Status", "Area Codes", "Country or Region", "May\n2022", "Jun\n2022"],
                ["Redemptions paid", "E12000001", "North East", 0.0, 3.0],
            ],
            "Q1_2": [
                [
                    "Table Q1.2 - Number of redemptions paid by Local Authority, "
                    "England and Wales, May 2022 to June 2022"
                ],
                [
                    "Area Codes",
                    "Country or Region",
                    "County or Unitary Authority",
                    "Local Authority Districts",
                    "Heat pump",
                    "Biomass",
                ],
                ["E92000001", "England", None, None, 10.0, 1.0],
                ["E06000001", None, "Hartlepool", None, 5.0, "[c1]"],
                ["E07000001", None, "Kent", "Ashford", 3.0, 0.0],
            ],
        },
    )


def test_load_all_long_table(workbook):
    bus.load_all.cache_clear()
    table = bus.load_all(workbook)
    assert set(table["release"]) == {"2026-12-22"}
    monthly = table[table.source == "desnz_bus_m1_1"].set_index("time")["value"].to_dict()
    assert monthly == {pd.Timestamp("2022-05-01"): 7.0, pd.Timestamp("2022-06-01"): 146.0}
    cum = table[table.source == "desnz_bus_q1_2"]
    assert set(cum["time"]) == {pd.Timestamp("2022-06-01")}
    levels = cum.drop_duplicates("area_code").set_index("area_code")["area_level"].to_dict()
    assert levels == {
        "E92000001": "country_or_region",
        "E06000001": "county_or_unitary",
        "E07000001": "district",
    }
    assert len(cum) == 5  # the suppressed "[c1]" cell is dropped


def test_roundtrip(local_config, workbook, monkeypatch):
    bus.load_all.cache_clear()
    provider = bus.UKBusHeatPumpsProvider()
    monkeypatch.setattr(bus, "latest_release", lambda *a, **k: "https://x/media/abc/bus.ods")
    monkeypatch.setattr(bus, "download_one", lambda url, dest, **k: workbook)
    assert provider.run_partition(pd.Timestamp("2022-06-01"), check_present=False)
    assert not provider.run_partition(pd.Timestamp("2030-01-01"), check_present=False)
    months = [pd.Timestamp("2022-06-01"), pd.Timestamp("2022-07-01")]
    assert provider.missing_timesteps(months) == [pd.Timestamp("2022-07-01")]
