"""Ofgem FiT reports: streaming reader, aggregation, page parsing, report groups, offline."""

from __future__ import annotations

import io
import zipfile
from xml.sax.saxutils import escape

import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.grid import ofgem_fit as fit

HEADER = [
    "Extension (Y/N)",
    "PostCode",
    "Technology",
    "Installed capacity",
    "Declared net capacity",
    "Application date",
    "Commissioning date",
    "Installation Type",
    "Local Authority",
    "LLSOA Code",
    "FIT ID",
]


def serial(day: str) -> float:
    return float((pd.Timestamp(day) - fit.EXCEL_EPOCH).days)


IDS = iter(range(1, 10_000))


def row(ext, tech, kw, net, day, kind, authority, llsoa, fit_id=None):
    fit_id = float(next(IDS)) if fit_id is None else fit_id
    return [ext, "AB1", tech, kw, net, serial(day), serial(day), kind, authority, llsoa, fit_id]


ROWS = [
    row("N", "Photovoltaic", 3.5, 3.5, "2012-03-05", "Domestic", "Leeds", "E01000001"),
    row("N", "Photovoltaic", 4.0, 4.0, "2012-09-20", "Domestic", "Leeds", "E01000001"),
    row("Y", "Photovoltaic", 2.0, 2.0, "2012-10-01", "Domestic", "Leeds", "E01000001"),
    row(
        "N",
        "Photovoltaic",
        30.0,
        28.0,
        "2013-01-11",
        "Non Domestic (Commercial)",
        "Leeds",
        "E01000002",
    ),
    row("N", "Wind", 500.0, 480.0, "2013-06-30", "Community", "Ryedale", None),
    row("N", "Photovoltaic", 1.0, 1.0, "2013-06-30", "Domestic", "Ryedale", "E01000003"),
]


def column_letters(index: int) -> str:
    letters = ""
    index += 1
    while index:
        index, rest = divmod(index - 1, 26)
        letters = chr(65 + rest) + letters
    return letters


def make_xlsx(rows: list[list], header: list[str] = HEADER) -> bytes:
    """A workbook with two title rows, then the header and the data rows."""
    strings: list[str] = []
    body = []
    for r, values in enumerate([["Title"], []] + [header] + rows, 1):
        cells = []
        for c, value in enumerate(values):
            ref = f"{column_letters(c)}{r}"
            if value is None:
                continue
            if isinstance(value, str):
                strings.append(value)
                cells.append(f'<c r="{ref}" t="s"><v>{len(strings) - 1}</v></c>')
            else:
                cells.append(f'<c r="{ref}"><v>{value}</v></c>')
        body.append(f'<row r="{r}">{"".join(cells)}</row>')
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(
            "xl/worksheets/sheet1.xml",
            '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
            f"<sheetData>{''.join(body)}</sheetData></worksheet>",
        )
        items = "".join(f"<si><t>{escape(s)}</t></si>" for s in strings)
        archive.writestr(
            "xl/sharedStrings.xml",
            f'<sst xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">{items}</sst>',
        )
    return buffer.getvalue()


def write_parts(tmp_path, parts: list[list[list]]) -> list[str]:
    paths = []
    for n, rows in enumerate(parts, 1):
        path = tmp_path / f"part{n}.xlsx"
        path.write_bytes(make_xlsx(rows))
        paths.append(str(path))
    return paths


def test_capacity_bands_and_slugs():
    assert [fit.capacity_band(v) for v in (0.5, 4.0, 4.1, 10, 50, 250, 251)] == [
        "<=4", "<=4", "4-10", "4-10", "10-50", "50-250", ">250",
    ]  # fmt: skip
    assert fit.capacity_band(None) == fit.capacity_band(float("nan")) == "unknown"
    assert fit.report_slug(pd.Timestamp("2026-03-31")) == "31-march-2026"
    assert fit.report_slug(pd.Timestamp("2025-09-30")) == "30-september-2025"
    assert fit.is_quarter_end("2025-12-31") and not fit.is_quarter_end("2025-12-30")


def test_part_urls_ordered_and_absolute():
    base = "/sites/default/files/2025-06/Feed-in%20Tariff%20Installation%20Report%20Part%20"
    page = "".join(f'<a href="{base}{n}.xlsx">' for n in (3, 1, 2))
    urls = fit.part_urls(page)
    assert [u.split("Part%20")[1][0] for u in urls] == ["1", "2", "3"]
    assert urls[0].startswith("https://www.ofgem.gov.uk/") and "Part%201" in urls[0]
    assert "Part%203" in urls[2]


def test_aggregation_two_tables_and_no_rows_kept(tmp_path):
    agg = fit.Aggregate()
    for path in write_parts(tmp_path, [ROWS[:3], ROWS[3:]]):
        agg.read(path)
    assert agg.rows == 6 and agg.dropped_without_date == 0
    ds = fit.to_dataset(agg, pd.Timestamp("2026-03-31"))
    assert ds.attrs["installations"] == 6
    # LLSOA table: up to 50 kW only (the 500 kW wind turbine is not in it).
    assert int(ds["llsoa_count"].sum()) == 5
    cells = ds["llsoa_cell"].values
    first = [
        i for i in cells
        if ds["llsoa_llsoa"].values[i] == "E01000001"
        and ds["llsoa_extension"].values[i] == "N"
        and ds["llsoa_band"].values[i] == "<=4"
    ]  # fmt: skip
    assert len(first) == 1
    assert int(ds["llsoa_count"].values[0, first[0]]) == 2
    assert float(ds["llsoa_installed_kw"].values[0, first[0]]) == pytest.approx(7.5)
    assert int(ds["llsoa_year"].values[first[0]]) == 2012
    # LA table: everything, monthly, with the wind turbine and its unknown LLSOA irrelevant.
    assert int(ds["la_count"].sum()) == 6
    assert "FIT ID" not in ds and not any("postcode" in str(v).lower() for v in ds.variables)
    wind = ds["la_technology"].values == "Wind"
    assert float(ds["la_installed_kw"].values[0][wind].sum()) == pytest.approx(500.0)
    assert ds["la_month"].values[wind][0] == pd.Timestamp("2013-06-01").to_datetime64()


def test_missing_header_raises_and_dateless_rows_are_counted(tmp_path):
    bad = tmp_path / "bad.xlsx"
    bad.write_bytes(make_xlsx([], [h.replace("Technology", "Tech") for h in HEADER]))
    with pytest.raises(ValueError, match="no header"):
        fit.Aggregate().read(bad)
    undated = row("N", "Photovoltaic", 3.0, 3.0, "2012-03-05", "Domestic", "Leeds", "E01000001")
    undated[6] = None
    path = tmp_path / "u.xlsx"
    path.write_bytes(make_xlsx([undated, ROWS[0]]))
    agg = fit.Aggregate()
    agg.read(path)
    assert agg.dropped_without_date == 1
    assert fit.to_dataset(agg, pd.Timestamp("2026-03-31")).attrs["dropped_without_date"] == 1


def test_report_group_round_trip_and_missing_reports(local_config, monkeypatch, tmp_path):
    parts = write_parts(tmp_path, [ROWS[:3], ROWS[3:]])
    served = {fit.REPORT_URL + "31-march-2026": ""}
    page = "".join(f'<a href="/files/part {n}.xlsx">' for n in (1, 2))
    served[fit.REPORT_URL + "31-march-2026"] = page
    for n, path in enumerate(parts, 1):
        served[f"https://www.ofgem.gov.uk/files/part {n}.xlsx"] = open(path, "rb").read()

    def get_bytes(url, timeout=0):
        if url not in served:
            raise FileNotFoundError(url)
        data = served[url]
        return data.encode() if isinstance(data, str) else data

    monkeypatch.setattr(fit, "get_bytes", get_bytes)
    provider = fit.OfgemFitProvider()
    assert provider.run_partition(pd.Timestamp("2026-03-31")) is True
    assert provider.run_partition(pd.Timestamp("2026-03-31")) is False
    assert provider.run_partition(pd.Timestamp("2026-06-30")) is False
    assert provider.run_partition(pd.Timestamp("2026-03-30")) is False
    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        group="report_20260331",
        consolidated=False,
    )
    assert ds["la_count"].sum() == 6 and ds["llsoa_count"].sum() == 5
    assert ds.attrs["license"] == "Open Government Licence v3.0"
    assert provider.missing_timesteps([pd.Timestamp("2026-03-31"), pd.Timestamp("2025-12-31")]) == [
        pd.Timestamp("2025-12-31")
    ]


def test_a_repeated_fit_id_across_parts_is_refused(tmp_path):
    first = row("N", "Photovoltaic", 3.0, 3.0, "2012-03-05", "Domestic", "Leeds", "E01", 42.0)
    again = row("N", "Photovoltaic", 3.0, 3.0, "2012-03-05", "Domestic", "Leeds", "E01", 42.0)
    paths = write_parts(tmp_path, [[first], [again]])
    agg = fit.Aggregate()
    agg.read(paths[0])
    with pytest.raises(ValueError, match="overlap"):
        agg.read(paths[1])
