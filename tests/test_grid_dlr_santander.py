"""Offline tests for the Santander measured overhead-line providers. No network."""

from __future__ import annotations

import zipfile

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers import grid_dlr_santander as dlr

CSV = (
    "timestamp_utc,current,temperature_conductor,temperature_ambient,wind_speed,"
    "wind_direction,irradiance,humidity\n"
    "2026-04-25T03:02:00.000Z,0,15.25,14.05,2.4,226.2,0,83.2\n"
    "2026-04-25T03:01:00.000Z,0,15.21,14.06,3.48,230.8,0,83.2\n"
    "2026-04-25T03:03:00.000Z,5,,14.05,2.0,220.0,10,83.0\n"
)


def _xlsx(path, rows, strings):
    """A minimal one-sheet workbook; a str cell is a shared string, a float a number."""
    cells = []
    for r, row in enumerate(rows, 1):
        out = []
        for col, v in row.items():
            if isinstance(v, str):
                out.append(f'<c r="{col}{r}" t="s"><v>{strings.index(v)}</v></c>')
            else:
                out.append(f'<c r="{col}{r}"><v>{v}</v></c>')
        cells.append(f'<row r="{r}">{"".join(out)}</row>')
    ns = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
    sst = "".join(f"<si><t>{s}</t></si>" for s in strings)
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("xl/sharedStrings.xml", f'<sst xmlns="{ns}">{sst}</sst>')
        z.writestr(
            "xl/worksheets/sheet1.xml",
            f'<worksheet xmlns="{ns}"><sheetData>{"".join(cells)}</sheetData></worksheet>',
        )
    return path


@pytest.fixture
def htls(tmp_path):
    strings = ["DATE", "T1", "NULL"]
    rows = [
        {"A": "DATE", "B": "T1"},
        {
            "A": 45568.5,
            "B": 170.0,
            "C": 168.0,
            "D": 200.0,
            "E": 770.0,
            "F": 16.0,
            "G": 82.0,
            "H": 1.2,
            "I": 195.0,
            "J": 104.0,
            "K": 91.0,
        },  # fmt: skip
        {
            "A": 45568.499305555555,
            "B": "NULL",
            "C": 168.5,
            "D": 199.0,
            "E": 771.0,
            "F": 16.1,
            "G": 82.1,
            "H": 1.1,
            "I": 190.0,
            "J": 104.0,
            "K": 86.0,
        },  # fmt: skip
        {"A": 45568.5, "B": 1.0},  # repeated timestamp: first row wins
    ]
    return _xlsx(tmp_path / "d.xlsx", rows, strings)


def test_reader_and_times(htls):
    rows = list(dlr.read_xlsx_rows(htls))
    assert rows[0]["A"] == "DATE" and rows[1]["B"] == 170.0 and "L" not in rows[1]
    t = dlr.excel_times(np.array([45568.5, 45568.499305555555]))
    assert list(t) == [pd.Timestamp("2024-10-03 12:00"), pd.Timestamp("2024-10-03 11:59")]


def test_htls_frame_nulls_sorted_deduped(htls):
    frame = dlr.tidy(dlr.HtlsConductorProvider().read(htls))
    assert list(frame.index) == [pd.Timestamp("2024-10-03 11:59"), pd.Timestamp("2024-10-03 12:00")]
    assert np.isnan(frame["temperature_conductor_1"].iloc[0])
    assert frame["temperature_conductor_1"].iloc[1] == 170.0
    assert frame["wind_angle"].iloc[1] == 91.0


def test_la125_group_written_once(tmp_path, local_config, monkeypatch):
    (tmp_path / "la.csv").write_text(CSV)
    prov = dlr.La125Provider()
    monkeypatch.setattr(prov, "fetch", lambda it, temp_dir=None, **k: [str(tmp_path / "la.csv")])
    assert prov.run_partition(dlr.PARTITION)
    ds = pd.DataFrame()  # noqa: F841
    import xarray as xr

    ds = xr.open_zarr(
        prov.get_icechunk_repo().readonly_session("main").store, group="la125", consolidated=False
    )
    assert ds.sizes["time"] == 3
    assert ds.time.values[0] == np.datetime64("2026-04-25T03:01")
    assert float(ds.temperature_conductor.isel(time=0)) == pytest.approx(15.21)
    assert np.isnan(float(ds.temperature_conductor.isel(time=2)))
    assert "CC BY 4.0" in ds.attrs["license"] and "23042616" in ds.attrs["source_url"]
    assert not prov.run_partition(dlr.PARTITION)  # already stored: skipped


def test_groups_side_by_side(tmp_path, local_config, htls, monkeypatch):
    (tmp_path / "la.csv").write_text(CSV)
    a, b = dlr.La125Provider(), dlr.HtlsConductorProvider()
    monkeypatch.setattr(a, "fetch", lambda it, temp_dir=None, **k: [str(tmp_path / "la.csv")])
    monkeypatch.setattr(b, "fetch", lambda it, temp_dir=None, **k: [str(htls)])
    assert a.run_partition(dlr.PARTITION) and b.run_partition(dlr.PARTITION)
    import xarray as xr

    ds = xr.open_zarr(
        b.get_icechunk_repo().readonly_session("main").store,
        group="htls_conductor",
        consolidated=False,
    )
    assert ds.sizes["time"] == 2 and "temperature_conductor_2" in ds
