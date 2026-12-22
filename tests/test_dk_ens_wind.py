"""Offline tests for the Danish Energy Agency wind register provider."""

import pandas as pd
import pytest

from planetary_datasets.providers.assets import dk_ens_wind as dk

openpyxl = pytest.importorskip("openpyxl")

PAGE = """
<a href="/media/8947/download">Vinddata (ultimo 11 2026) &ndash; Uploadet december 2026&nbsp;</a>
<a href="/media/8948/download">Parkproduktion (ultimo 11 2026)</a>
<a href="/media/8746/download">Historiske vinddata (ultimo 2022) - Uploadet september 2026</a>
"""


def _workbook(path, rows, header):
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Stamdata"])
    ws.append(["Identifikation"])
    ws.append(header)
    for row in rows:
        ws.append(row)
    wb.save(path)


HEADER = list(dk.COLUMNS)


@pytest.fixture
def workbooks(tmp_path):
    cur = tmp_path / "cur.xlsx"
    hist = tmp_path / "hist.xlsx"
    _workbook(
        cur,
        [
            ["571313134499095271", "", "2017-12-29", "", "3600", "117", "91", "Vestas",
             "V117-3.6 MW", "LAND", "760 - Ringkøbing-Skjern", "Hemmet", "5c", "463605,65",
             "6189629,366", "SDFE2018"],
            ["570715000001510723", "", "2016-03-02", "", "10", "14", "18", "Solid", "SWP10",
             "", "707 - Norddjurs", "", "", "", "", "SDFE2018"],
        ],
        HEADER,
    )  # fmt: skip
    _workbook(
        hist,
        [
            ["570715000000032516", pd.Timestamp("1977-12-15"), pd.Timestamp("2002-11-30"), 22.0,
             0.1, 0.1, "Ukendt", "Ukendt", "573 - Varde", "LAND", "Ansager", "3i", 484623.22,
             6172647.13, "Stamdata"],
        ],
        [h for h in HEADER if h != "Parknummer (relation)"],
    )  # fmt: skip
    return str(cur), str(hist)


def test_releases_from_page():
    rel = dk.releases_from_page(PAGE)
    assert rel["current"] == "https://ens.dk/media/8947/download"
    assert rel["historic"] == "https://ens.dk/media/8746/download"
    assert rel["snapshot"] == pd.Timestamp("2026-11-30")
    with pytest.raises(ValueError):
        dk.releases_from_page("<html></html>")


def test_read_workbook_decimal_comma_and_position(workbooks):
    cur = dk.read_workbook(workbooks[0], "current")
    assert cur["capacity_kw"].tolist() == [3600.0, 10.0]
    assert cur.loc[0, "x_utm32"] == 463605.65
    assert 55.8 < cur.loc[0, "latitude"] < 56.2 and 8 < cur.loc[0, "longitude"] < 9
    assert pd.isna(cur.loc[1, "latitude"]) and cur.loc[1, "placement"] == ""
    assert cur.loc[0, "connected"] == pd.Timestamp("2017-12-29") and pd.isna(
        cur.loc[0, "deregistered"]
    )
    hist = dk.read_workbook(workbooks[1], "historic")
    assert (
        hist.loc[0, "deregistered"] == pd.Timestamp("2002-11-30") and hist.loc[0, "park_id"] == ""
    )


def test_provider_roundtrip(local_config, workbooks, monkeypatch):
    p = dk.DKENSWindProvider()
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **kw: list(workbooks))
    assert p.run_partition(pd.Timestamp("2026-11-01"))
    out = p.read()
    assert len(out) == 3 and out["snapshot_date"].iloc[0] == pd.Timestamp("2026-11-30")
    assert out["register_part"].tolist() == ["current", "current", "historic"]
