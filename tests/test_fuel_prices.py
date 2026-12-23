"""GB SAP gas provider, offline: a synthetic ONS-style workbook and a local store."""

import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers import fuel_prices as m

_CT = '<?xml version="1.0"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"/>'
_MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
_REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"


def _serial(day) -> int:
    return int((pd.Timestamp(day) - m._EPOCH).days)


def _workbook(path, rows, extra_sheet=True):
    """Write a minimal xlsx whose daily sheet is the second sheet; rows are (date, sap, mean)."""
    cells = ['<row r="5"><c r="A5" t="s"><v>0</v></c><c r="B5" t="s"><v>1</v></c></row>']
    for i, (d, a, b) in enumerate(rows, start=6):
        c = f'<c r="A{i}"><v>{_serial(d)}</v></c>'
        c += f'<c r="B{i}"><v>{a}</v></c>' if a is not None else f'<c r="B{i}" t="s"><v>2</v></c>'
        c += f'<c r="C{i}"><v>{b}</v></c>' if b is not None else f'<c r="C{i}" t="s"><v>2</v></c>'
        cells.append(f'<row r="{i}">{c}</row>')
    daily = f'<worksheet xmlns="{_MAIN}"><sheetData>{"".join(cells)}</sheetData></worksheet>'
    row = '<row r="1"><c r="A1"><v>99999</v></c></row>'
    other = f'<worksheet xmlns="{_MAIN}"><sheetData>{row}</sheetData></worksheet>'
    sheets = '<sheet name="Cover" sheetId="1" r:id="rId1"/>'
    sheets += f'<sheet name="{m.SHEET}" sheetId="2" r:id="rId2"/>'
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("[Content_Types].xml", _CT)
        z.writestr(
            "xl/workbook.xml",
            f'<workbook xmlns="{_MAIN}" xmlns:r="{_REL}"><sheets>{sheets}</sheets></workbook>',
        )
        z.writestr(
            "xl/_rels/workbook.xml.rels",
            '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
            '<Relationship Id="rId1" Target="worksheets/sheet1.xml"/>'
            '<Relationship Id="rId2" Target="worksheets/sheet2.xml"/></Relationships>',
        )
        z.writestr("xl/worksheets/sheet1.xml", other)
        z.writestr("xl/worksheets/sheet2.xml", daily)


ROWS = [
    ("2024-03-30", 5.5, None),  # mean unavailable ([x])
    ("2024-03-31", 5.75, 5.6),  # UK clock change day
    ("2024-04-01", None, 5.7),  # actual unavailable
    ("2024-10-26", 6.0, 5.9),
    ("2024-10-27", 6.25, 6.1),  # UK clock change day (25 h)
]


def test_read_daily_sheet(tmp_path):
    p = tmp_path / "sap.xlsx"
    _workbook(p, ROWS)
    df = m.read_daily_sheet(p)
    assert list(df.index) == [pd.Timestamp(r[0]) for r in ROWS]
    assert df.loc["2024-03-31", "sap"] == 5.75
    assert np.isnan(df.loc["2024-03-30", "sap_7d_mean"])
    assert np.isnan(df.loc["2024-04-01", "sap"])
    assert df.loc["2024-10-27", "sap_7d_mean"] == 6.1  # the other sheet's 99999 is not read


def test_latest_file_url():
    html = (
        '<a href="/file?uri=/x/systemaveragepriceofgasdataset171226.xlsx">2026</a>'
        '<a href="/file?uri=/x/systemaveragepriceofgasdataset181225.xlsx">2025</a>'
    )
    assert m.latest_file_url(html).endswith("dataset171226.xlsx")
    with pytest.raises(RuntimeError):
        m.latest_file_url("<html></html>")


def test_roundtrip_and_dedup(local_config, monkeypatch, tmp_path):
    book = tmp_path / "book.xlsx"
    _workbook(book, ROWS[:3])

    def fake_fetch(self, it, temp_dir=None, **kwargs):
        return [str(book)]

    monkeypatch.setattr(m.FuelPricesProvider, "fetch", fake_fetch)
    p = m.FuelPricesProvider(config=local_config)
    assert p.run_available() == 3
    assert p.run_available() == 0
    _workbook(book, ROWS)  # later edition adds two days
    assert p.run_available() == 2
    assert p.run_partition(pd.Timestamp("2024-10-27")) is False  # already stored
    assert p.run_partition(pd.Timestamp("2025-01-01")) is False  # not published yet
    ds = xr.open_zarr(
        p.get_icechunk_repo().readonly_session("main").store, group="gb_sap", consolidated=False
    )
    assert ds.sizes["time"] == 5
    assert float(ds["sap"].sel(time="2024-10-27")) == 6.25
    assert np.isnan(float(ds["sap"].sel(time="2024-04-01")))
    assert ds.attrs["license"] == m.LICENSE
    assert ds.attrs["license_text"] == m.LICENSE_QUOTE
    assert ds["sap"].attrs["units"] == "p/kWh"


def test_run_partition_single_day(local_config, monkeypatch, tmp_path):
    book = tmp_path / "book.xlsx"
    _workbook(book, ROWS)
    monkeypatch.setattr(
        m.FuelPricesProvider, "fetch", lambda self, it, temp_dir=None, **k: [str(book)]
    )
    p = m.FuelPricesProvider(config=local_config)
    assert p.run_partition(pd.Timestamp("2024-03-31")) is True
    assert p.run_partition(pd.Timestamp("2024-03-31")) is False
    assert p.run_available() == 4


def _bulk(path, rows):
    import json

    other = json.dumps({"series_id": "NG.OTHER.D", "data": [["20240101", 9.0]]})
    hh = json.dumps({"series_id": m.EIA_SERIES, "units": "Dollars per Million Btu", "data": rows})
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("NG.txt", other + "\n" + hh + "\n")


def test_henry_hub_roundtrip(local_config, monkeypatch, tmp_path):
    bulk = tmp_path / "NG.zip"
    _bulk(bulk, [["20240312", 1.5], ["20240311", None], ["20240308", 1.25]])
    df = m.read_henry_hub(bulk)
    assert list(df.index) == [pd.Timestamp(x) for x in ("2024-03-08", "2024-03-11", "2024-03-12")]
    assert np.isnan(df.loc["2024-03-11", "henry_hub"])
    monkeypatch.setattr(
        m.HenryHubProvider, "fetch", lambda self, it, temp_dir=None, **k: [str(bulk)]
    )
    p = m.HenryHubProvider(config=local_config)
    assert p.run_available() == 3
    assert p.run_available() == 0
    assert p.run_partition(pd.Timestamp("2024-03-12")) is False
    ds = xr.open_zarr(
        p.get_icechunk_repo().readonly_session("main").store, group="henry_hub", consolidated=False
    )
    assert float(ds["henry_hub"].sel(time="2024-03-12")) == 1.5
    assert ds.attrs["license_class"] == "research-only"
    assert "Thomson-Reuters" in ds.attrs["copyright_marker"]
