"""Offline tests for the IMPROVE store: FED's files and site tables are synthetic."""

from __future__ import annotations

import io
import os
import pathlib
import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import improve
from planetary_datasets.providers.observations.improve import (
    AQS_SITES_URL,
    LISTING_URL,
    SITES_URL,
    ImproveProvider,
    file_name,
    open_improve,
    parse_fed_sites,
    parse_listing,
    read_aqs_sites,
    site_roster,
    year_settled,
)

HEADER = (
    "SiteCode|POC|FactDate|ParamCode|MethodID|Units|FactValue|Status|ProviderStatus|F2|F3|Unc|MDL"
)


def listing_html(files: dict[str, str]) -> str:
    rows = "".join(
        f'<tr><td><a href="https://vibe.cira.colostate.edu/data/export/IMPAER/{name}">{name}'
        f"</a></td><td>1</td><td>16 MB</td><td>{updated}</td></tr>\n"
        for name, updated in files.items()
    )
    return f'<table class="dsfiles"><tr><th>Filename</th></tr>{rows}</table>'


SITES_HTML = """
<table id="xplSite" class="xfl-innerlist"><thead><tr><th></th><th>SiteCode</th></tr></thead>
<tbody>
<tr><td class="t0"><input type="radio"/></td><td><a href="javascript:sc('1');">ACAD1</a></td>
<td>Acadia NP</td><td>US</td><td>ME</td><td>230090103</td><td>44.38</td><td>-68.26</td>
<td>157</td><td>03/02/88</td><td>05/29/26</td></tr>
<tr><td class="t0"><input type="radio"/></td><td><a href="javascript:sc('2');">BALA1</a></td>
<td>Barrier Lake</td><td>CA</td><td>AB</td><td></td><td>51.03</td><td>-115.03</td>
<td>1391</td><td>01/15/11</td><td>03/29/17</td></tr>
</tbody></table>
"""


def aqs_zip() -> bytes:
    text = (
        '"State Code","County Code","Site Number","Latitude","Longitude","Elevation","GMT Offset"\n'
        '"23","009","0103",44.377099,-68.260999,158,-5\n'
    )
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("aqs_sites.csv", text)
    return buffer.getvalue()


def data_zip(name: str, lines: list[str]) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(name.removesuffix(".zip"), "\n".join([HEADER, *lines]) + "\n")
    return buffer.getvalue()


def sample(site, date, param="SO4f", value="0.2424", status="V0", module="B", unc="0.0081"):
    return f"{site}|1|{date}|{param}|919|ug/m^3|{value}|{status}|NM|RT|{module}|{unc}|0.0037"


FILES = {
    "IMPAER_2024.txt.zip": [
        sample("ACAD1", "2024-01-01"),
        sample("ACAD1", "2024-01-01", param="OCf", value="0.030100000000000002", module="C"),
        sample("BALA1", "2024-01-04", value="-999", status="M1", unc="-999"),
        "ACAD1|1|2024-01-04|ammSO4f|903|ug/m^3|0.13998|V0|NM|---|---|-999|-999",
    ],
    "IMPAER_2025.txt.zip": [
        sample("ACAD1", "2025-01-01"),
        sample("XXXX1", "2025-01-01"),
    ],
    "IMPAER_1988_1999.txt.zip": [sample("ACAD1", "1988-03-02"), sample("ACAD1", "1999-12-29")],
}
LISTED = {
    "IMPAER_2025.txt.zip": "8/7/2026",
    "IMPAER_2024.txt.zip": "9/5/2025",
    "IMPAER_2020_2024.txt.zip": "9/5/2025",
    "IMPAER_1988_1999.txt.zip": "4/3/2023",
}


@pytest.fixture
def fed(monkeypatch):
    """FED and AQS served from memory; returns the download counter."""
    pages = {
        LISTING_URL: listing_html(LISTED).encode(),
        SITES_URL: SITES_HTML.encode(),
        AQS_SITES_URL: aqs_zip(),
    }
    downloads: list[str] = []

    def fake_download(url, dest, **kwargs):
        name = url.rsplit("/", 1)[1]
        downloads.append(name)
        pathlib.Path(dest).parent.mkdir(parents=True, exist_ok=True)
        pathlib.Path(dest).write_bytes(data_zip(name, FILES[name]))
        return pathlib.Path(dest)

    monkeypatch.setattr(improve, "read_bytes", lambda url, **kw: pages.get(url))
    monkeypatch.setattr(improve, "download_one", fake_download)
    return downloads


def test_listing_keeps_yearly_and_early_files():
    listed = parse_listing(listing_html(LISTED))
    assert set(listed) == {"IMPAER_2025.txt.zip", "IMPAER_2024.txt.zip", "IMPAER_1988_1999.txt.zip"}
    assert listed["IMPAER_2025.txt.zip"] == pd.Timestamp("2026-08-07")


def test_a_year_settles_once_exported_after_the_next_july():
    listed = parse_listing(listing_html({"IMPAER_2025.txt.zip": "2/1/2026"}))
    assert not year_settled(2025, listed)
    assert not year_settled(2026, listed)
    assert year_settled(2025, parse_listing(listing_html({"IMPAER_2025.txt.zip": "7/1/2026"})))
    assert year_settled(1990, parse_listing(listing_html({"IMPAER_1988_1999.txt.zip": "4/3/2023"})))
    assert file_name(1995) == "IMPAER_1988_1999.txt.zip"


def test_sites_take_aqs_position_and_offset_or_the_longitude():
    roster = site_roster(parse_fed_sites(SITES_HTML), read_aqs_sites(aqs_zip())).set_index(
        "site_code"
    )
    assert roster.loc["ACAD1", "latitude"] == pytest.approx(44.377099)
    assert roster.loc["ACAD1", "utc_offset_hours"] == -5
    assert roster.loc["ACAD1", "utc_offset_source"] == "aqs"
    assert roster.loc["BALA1", "latitude"] == pytest.approx(51.03)
    assert roster.loc["BALA1", "utc_offset_hours"] == -8
    assert roster.loc["BALA1", "utc_offset_source"] == "longitude"


def test_an_unlisted_year_is_not_fetched(local_config, fed):
    assert ImproveProvider().fetch(pd.Timestamp("2026-01-01")) == []
    assert fed == []


def test_years_are_written_with_series_days_and_ledger(local_config, fed):
    provider = ImproveProvider()
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    assert provider.run_partition(pd.Timestamp("2025-01-01"))
    assert not provider.run_partition(pd.Timestamp("2025-01-01"))
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2024", "2025"}

    ds = open_improve("2024-01-01", "2026-01-01", repo=repo)
    assert ds.sizes["observation"] == 6
    acad = ds.isel(observation=np.flatnonzero(ds["site_code"].values == "ACAD1"))
    # Local midnight at UTC-5 is 05Z.
    assert acad["time"].values[0] == np.datetime64("2024-01-01T05:00")
    oc = ds.isel(observation=np.flatnonzero(ds["parameter"].values == "OCf"))
    assert oc["value"].values[0] == 0.030100000000000002
    missing = ds.isel(observation=np.flatnonzero(ds["status"].values == "M1"))
    assert np.isnan(missing["value"].values[0]) and np.isnan(missing["uncertainty"].values[0])
    assert missing["time"].values[0] == np.datetime64("2024-01-04T08:00")
    derived = ds.isel(observation=np.flatnonzero(ds["parameter"].values == "ammSO4f"))
    assert derived["module"].values[0] == "" and derived["objective"].values[0] == ""
    assert np.isnan(derived["mdl"].values[0])
    unknown = ds.isel(observation=np.flatnonzero(ds["site_code"].values == "XXXX1"))
    assert unknown["utc_offset_source"].values[0] == "unknown"
    stored = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    # ACAD1 SO4f, OCf, ammSO4f and BALA1 SO4f from 2024; only XXXX1 SO4f is new in 2025.
    assert stored.sizes["series"] == 5
    assert stored.attrs["license"].startswith("Public domain")
    assert stored["day_count"].values.sum() == stored.sizes["observation"]


def test_the_early_file_is_downloaded_once_for_its_years(local_config, fed):
    provider = ImproveProvider()
    assert provider.run_partition(pd.Timestamp("1988-01-01"))
    assert provider.run_partition(pd.Timestamp("1999-01-01"))
    assert not provider.run_partition(pd.Timestamp("1993-01-01"))
    assert fed == ["IMPAER_1988_1999.txt.zip"]
    repo = provider.get_icechunk_repo()
    assert {"1988", "1993", "1999"} <= multidim.ledger(repo)
    ds = open_improve("1988-01-01", "2000-01-01", parameter="SO4f", repo=repo)
    assert ds.sizes["observation"] == 2


def test_open_improve_selects_by_box(local_config, fed):
    provider = ImproveProvider()
    provider.run_partition(pd.Timestamp("2024-01-01"))
    repo = provider.get_icechunk_repo()
    ds = open_improve("2024-01-01", "2025-01-01", bbox=(-120, 50, -110, 55), repo=repo)
    assert set(ds["site_code"].values) == {"BALA1"}


@pytest.mark.integration
@pytest.mark.skipif(
    not os.environ.get("RUN_INTEGRATION"), reason="network test; set RUN_INTEGRATION=1"
)
def test_fed_listing_and_site_table_are_readable():
    provider = ImproveProvider()
    listed = provider.listing()
    assert "IMPAER_1988_1999.txt.zip" in listed and len(listed) > 20
    roster = provider.roster()
    assert len(roster) > 200 and (roster["utc_offset_source"] == "aqs").sum() > 100
