"""DESNZ solar deployment: stdlib xlsx reader, table blocks, vintage groups, offline."""

from __future__ import annotations

import io
import json
import zipfile
from xml.sax.saxutils import escape

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.grid import desnz_solar as desnz


def column_letters(index: int) -> str:
    letters = ""
    index += 1
    while index:
        index, rest = divmod(index - 1, 26)
        letters = chr(65 + rest) + letters
    return letters


def make_xlsx(sheets: dict[str, list[list]]) -> bytes:
    """A minimal workbook with inline strings (and one shared-string-free layout)."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        sheet_tags, rel_tags = [], []
        for n, (name, rows) in enumerate(sheets.items(), 1):
            body = []
            for r, row in enumerate(rows, 1):
                cells = []
                for c, value in enumerate(row):
                    ref = f"{column_letters(c)}{r}"
                    if value is None:
                        continue
                    if isinstance(value, str):
                        cells.append(
                            f'<c r="{ref}" t="inlineStr"><is><t>{escape(value)}</t></is></c>'
                        )
                    else:
                        cells.append(f'<c r="{ref}"><v>{value}</v></c>')
                body.append(f'<row r="{r}">{"".join(cells)}</row>')
            archive.writestr(
                f"xl/worksheets/sheet{n}.xml",
                '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                f"<sheetData>{''.join(body)}</sheetData></worksheet>",
            )
            sheet_tags.append(f'<sheet name="{name}" sheetId="{n}" r:id="rId{n}"/>')
            rel_tags.append(f'<Relationship Id="rId{n}" Target="worksheets/sheet{n}.xml"/>')
        archive.writestr(
            "xl/workbook.xml",
            '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
            'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
            f"<sheets>{''.join(sheet_tags)}</sheets></workbook>",
        )
        archive.writestr(
            "xl/_rels/workbook.xml.rels",
            f'<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">{"".join(rel_tags)}</Relationships>',
        )
    return buffer.getvalue()


MONTHS = ["Jan\n2010", "Feb\n2010"]
SIZE_ROWS = [
    ["Solar photovoltaics deployment by capacity"],
    [],
    ["CUMULATIVE CAPACITY (MW) [note 1]", *MONTHS],
    ["GB"],
    ["0 to < 4 kW", 8.0, 9.0],
    ["≥ 25 MW", 0, 0],
    ["TOTAL", 8.0, 9.0],
    ["NI"],
    ["0 to < 4 kW", 0.3, 0.4],
    ["TOTAL", 0.3, 0.4],
    ["UK"],
    ["0 to < 4 kW", 8.3, 9.4],
    ["Pre 2009 estimate [note 2]", 14.6, 14.6],
    ["TOTAL", 22.9, 24.0],
    ["of which: domestic [note 3]", 10.0, 11.0],
    [],
    ["CUMULATIVE COUNT", *MONTHS],
    ["GB"],
    ["0 to < 4 kW", 4200, 4300],
    ["TOTAL", 4200, 4300],
    ["UK"],
    ["0 to < 4 kW", 4338, 4400],
    ["TOTAL", 4338, 4400],
]
REGION_ROWS = [
    ["Solar photovoltaics deployment by region of the UK"],
    ["CUMULATIVE CAPACITY (MW) [note 1]", *MONTHS],
    ["North East", 1.0, 2.0],
    ["Unallocated (includes pre 2009 estimate)", 14.6, 14.6],
    ["TOTAL", 15.6, 16.6],
    [],
    ["CUMULATIVE COUNT", *MONTHS],
    ["North East", 10, 20],
    ["TOTAL", 10, 20],
]
CONSTITUENCY_ROWS = [
    ["Domestic solar photovoltaic deployment by parliamentary constituency - November 2026"],
    [
        "Constituency Code",
        "Country/Region",
        "Constituency",
        "Installed capacity (MW)",
        "Number of installations",
    ],
    ["All constituencies", "All countries", "All constituencies", 100.0, 1000],
    ["Unallocated", "Unallocated", "Unallocated", 1.0, 5],
    ["E92000001", "England", None, None, None],
    ["E14001101", "North East", "Aldershot", 7.5, 800],
    ["S14000001", "Scotland", "Aberdeen North", 2.5, 190],
]
SHEETS = {
    "Cover_sheet": [["Solar Photovoltaics deployment in the UK - November 2026"]],
    "Table_1_by_Capacity": SIZE_ROWS,
    "Table_3_dom_by_PC": CONSTITUENCY_ROWS,
    "Table_4_by_Region": REGION_ROWS,
}


def test_reader_and_cover_month():
    sheets = desnz.read_sheets(make_xlsx(SHEETS))
    assert list(sheets) == list(SHEETS)
    assert desnz.release_month(sheets) == pd.Timestamp("2026-11-01")
    assert sheets["Table_1_by_Capacity"][4][:3] == ["0 to < 4 kW", 8.0, 9.0]


def test_dataset_shapes_values_and_attrs():
    sheets = desnz.read_sheets(make_xlsx(SHEETS))
    ds = desnz.to_dataset(sheets, desnz.release_month(sheets))
    assert list(ds["month"].values.astype("datetime64[M]").astype(str)) == ["2010-01", "2010-02"]
    uk = ds["capacity_mw_by_size"].sel(area="UK", month="2010-02-01").isel(release=0)
    assert float(uk.sel(size_band="0 to < 4 kW")) == pytest.approx(9.4)
    assert float(uk.sel(size_band="domestic")) == 11.0 and float(
        uk.sel(size_band="pre_2009_estimate")
    ) == pytest.approx(14.6)
    assert np.isnan(
        float(
            ds["count_by_size"]
            .sel(area="UK", size_band="pre_2009_estimate", month="2010-01-01")
            .isel(release=0)
        )
    )
    assert (
        float(
            ds["count_by_size"]
            .sel(area="GB", size_band="total", month="2010-01-01")
            .isel(release=0)
        )
        == 4200
    )
    assert list(ds["region"].values) == ["North East", "Unallocated (includes pre 2009 estimate)"]
    assert list(ds["constituency"].values) == ["E14001101", "S14000001"]
    assert float(ds["domestic_capacity_mw"].sum()) == 10.0
    assert "Open Government Licence v3.0" in ds.attrs["license"]


def test_sept_header_and_boundary_attr_and_mismatched_months():
    assert desnz.month_header("Sept\n2010") == pd.Timestamp("2010-09-01")
    sheets = desnz.read_sheets(make_xlsx(SHEETS))
    sheets["Notes"] = [["Note 3", "look-up table as used in the 2024 General ELection."]]
    ds = desnz.to_dataset(sheets, desnz.release_month(sheets))
    assert "2024 General Election" in ds.attrs["constituency_boundaries"]
    bad = {**sheets, "Table_4_by_Region": [r[:2] for r in sheets["Table_4_by_Region"]]}
    with pytest.raises(ValueError, match="different months"):
        desnz.to_dataset(bad, desnz.release_month(bad))


def test_workbook_url_picked_from_page():
    page = {
        "details": {
            "attachments": [
                {"url": "https://assets.publishing.service.gov.uk/media/a/ET_6.1_DEC_26.xlsx"},
                {
                    "url": "https://assets.publishing.service.gov.uk/media/b/ET_6.3_SOLAR_PV_DEC_26.xlsx"
                },
            ]
        }
    }
    assert desnz.workbook_url(page).endswith("ET_6.3_SOLAR_PV_DEC_26.xlsx")
    assert desnz.workbook_url({"details": {}}) is None


def test_vintage_group_roundtrip_and_skip(local_config, monkeypatch):
    page = {"a": "https://assets.publishing.service.gov.uk/media/b/ET_6.3_SOLAR_PV_DEC_26.xlsx"}
    book = make_xlsx(SHEETS)
    monkeypatch.setattr(
        desnz,
        "get_bytes",
        lambda url, timeout=0: json.dumps(page).encode() if url == desnz.PAGE_API else book,
    )
    provider = desnz.DesnzSolarProvider()
    assert provider.run_partition(pd.Timestamp("2026-11-15")) is True
    assert provider.run_partition(pd.Timestamp("2026-11-01")) is False
    assert provider.run_partition(pd.Timestamp("2026-10-01")) is False
    session = provider.get_icechunk_repo().readonly_session("main")
    ds = xr.open_zarr(session.store, group="release_202611", consolidated=False)
    assert ds["release"].values[0] == np.datetime64("2026-11-01")
    assert (
        float(
            ds["capacity_mw_by_size"]
            .sel(area="GB", size_band="total", month="2010-01-01")
            .isel(release=0)
        )
        == 8.0
    )


class FakeResponse:
    def __init__(self, status, content=b""):
        self.status_code, self.content = status, content

    def raise_for_status(self):
        if self.status_code >= 400:
            import requests

            raise requests.HTTPError(str(self.status_code))


def test_get_bytes_uses_the_shared_retry_helper(monkeypatch):
    import requests

    answers = iter([FakeResponse(503), FakeResponse(200, b"data")])
    monkeypatch.setattr(requests, "get", lambda url, **kwargs: next(answers))
    monkeypatch.setattr("planetary_datasets.common.download.time.sleep", lambda seconds: None)
    assert desnz.get_bytes("https://example.org/x") == b"data"
    monkeypatch.setattr(requests, "get", lambda url, **kwargs: FakeResponse(404))
    with pytest.raises(FileNotFoundError):
        desnz.get_bytes("https://example.org/x")
