"""Offline tests for the EPA AQS store: the AirData files are synthetic zips."""

from __future__ import annotations

import io
import os
import shutil
import zipfile

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import epa_aqs
from planetary_datasets.providers.observations.epa_aqs import (
    EPAAQSProvider,
    file_url,
    open_epa_aqs,
    parse_file_list,
    parse_sites,
    read_csv,
    settled,
    to_rows,
)

HOURLY_HEADER = (
    '"State Code","County Code","Site Num","Parameter Code","POC","Latitude","Longitude",'
    '"Datum","Parameter Name","Date Local","Time Local","Date GMT","Time GMT",'
    '"Sample Measurement","Units of Measure","MDL","Uncertainty","Qualifier","Method Type",'
    '"Method Code","Method Name","State Name","County Name","Date of Last Change"'
)
DAILY_HEADER = (
    '"State Code","County Code","Site Num","Parameter Code","POC","Latitude","Longitude",'
    '"Datum","Parameter Name","Sample Duration","Pollutant Standard","Date Local",'
    '"Units of Measure","Event Type","Observation Count","Observation Percent",'
    '"Arithmetic Mean","1st Max Value","1st Max Hour","AQI","Method Code","Method Name",'
    '"Local Site Name","Address","State Name","County Name","City Name","CBSA Name",'
    '"Date of Last Change"'
)
SITES_HEADER = (
    '"State Code","County Code","Site Number","Latitude","Longitude","Datum","Elevation",'
    '"Land Use","Location Setting","Site Established Date","Site Closed Date",'
    '"Met Site State Code","Met Site County Code","Met Site Site Number","Met Site Type",'
    '"Met Site Distance","Met Site Direction","GMT Offset","Owning Agency",'
    '"Local Site Name","Address","Zip Code","State Name","County Name","City Name",'
    '"CBSA Name","Tribe Name","Extraction Date"'
)
#: Phoenix (UTC-7) and a site missing from the site table, at longitude -75 (UTC-5).
PHOENIX = ("04", "013", "0019", 33.48378, -112.14256)
UNLISTED = ("36", "061", "0999", 40.7, -75.0)


def hourly_csv(year: int, parameter: str, values: list[str], qualifier: str = "") -> str:
    lines = [HOURLY_HEADER]
    for hour, value in enumerate(values):
        state, county, site, lat, lon = PHOENIX
        lines.append(
            f'"{state}","{county}","{site}","{parameter}",3,{lat},{lon},"NAD83",'
            f'"Param {parameter}","{year}-01-01","{hour:02d}:00","{year}-01-01",'
            f'"{hour + 7:02d}:00",{value},"Parts per billion",0.2,"","{qualifier}","FEM",'
            f'"560","Some method","Arizona","Maricopa","{year + 1}-05-15"'
        )
    return "\n".join(lines) + "\n"


def daily_csv(year: int) -> str:
    lines = [DAILY_HEADER]
    for state, county, site, lat, lon in (PHOENIX, UNLISTED):
        lines.append(
            f'"{state}","{county}","{site}","88403",5,{lat},{lon},"WGS84","Sulfate PM2.5 LC",'
            f'"24 HOUR","","{year}-01-02","Micrograms/cubic meter (LC)","None",1,100.0,'
            f'0.030100000000000002,0.0301,0,"","812","Met One SASS","Site","Addr","State",'
            f'"County","City","CBSA","{year + 1}-06-15"'
        )
    return "\n".join(lines) + "\n"


def sites_zip() -> bytes:
    state, county, site, lat, lon = PHOENIX
    row = (
        f'"{state}","{county}","{site}",{lat},{lon},"NAD83",333,"RESIDENTIAL","SUBURBAN",'
        f'"1990-01-01","","","","","","","",-7,"Agency","WEST PHOENIX","addr","85000",'
        f'"Arizona","Maricopa","Phoenix","Phoenix-Mesa","","2026-06-26"'
    )
    return zipped("aqs_sites.csv", SITES_HEADER + "\n" + row + "\n")


def zipped(name: str, text: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(name, text)
    return buffer.getvalue()


@pytest.fixture
def airdata(monkeypatch, tmp_path):
    """Two years of synthetic files: ozone and SO2 hourly, speciation daily."""
    files = {
        "hourly_44201_2023.zip": hourly_csv(2023, "44201", ["41", "42.5", "43"]),
        "hourly_42401_2023.zip": hourly_csv(2023, "42401", ["1.1", "", "0.9"], "IT"),
        "daily_SPEC_2023.zip": daily_csv(2023),
        "hourly_44201_2024.zip": hourly_csv(2024, "44201", ["30", "31"]),
        "daily_SPEC_2024.zip": daily_csv(2024),
    }
    sizes = {name: (len(text.splitlines()) - 1) for name, text in files.items()}
    listing = ["Filename,Rows,Size,Created"]
    listing += [f"{name},{rows},1,2025-06-25" for name, rows in sizes.items()]
    listing += ["hourly_42401_2024.zip,0,0,2025-06-25", "hourly_44201_2025.zip,5,1,2025-06-25"]
    source = tmp_path / "source"
    source.mkdir()
    for name, text in files.items():
        (source / name).write_bytes(zipped(name.replace(".zip", ".csv"), text))
    blobs = {
        epa_aqs.FILE_LIST_URL: ("\n".join(listing) + "\n").encode(),
        epa_aqs.SITES_URL: sites_zip(),
    }
    monkeypatch.setattr(epa_aqs, "read_bytes", lambda url, **kw: blobs.get(url))
    downloads = []

    def fake_download(url, dest, **kw):
        downloads.append(url)
        src = source / url.rsplit("/", 1)[-1]
        if not src.exists():
            return None
        shutil.copy(src, dest)
        return dest

    monkeypatch.setattr(epa_aqs, "download_one", fake_download)
    return downloads


def test_a_year_settles_once_regenerated_after_certification():
    assert settled(2024, pd.Timestamp("2025-06-25"))
    assert not settled(2025, pd.Timestamp("2025-06-25"))
    assert not settled(2024, pd.NaT)


def test_the_file_list_is_indexed_by_name():
    files = parse_file_list(b"Filename,Rows,Size,Created\nhourly_88101_1980.zip,0,0,2026-06-25\n")
    assert files.loc["hourly_88101_1980.zip", "rows"] == 0
    assert files.loc["hourly_88101_1980.zip", "created"] == pd.Timestamp("2026-06-25")


def test_hourly_rows_are_utc_and_exact(tmp_path):
    path = tmp_path / "f.zip"
    path.write_bytes(zipped("f.csv", hourly_csv(2023, "42401", ["0.030100000000000002", ""], "IT")))
    rows = to_rows(read_csv(path, "hourly"), "hourly", parse_sites(sites_zip()))
    assert list(rows["time"]) == [
        pd.Timestamp("2023-01-01T07:00"),
        pd.Timestamp("2023-01-01T08:00"),
    ]
    assert rows["value"].iloc[0] == float("0.030100000000000002")
    assert np.isnan(rows["value"].iloc[1])
    assert list(rows["site_id"].astype(str)) == ["04-013-0019"] * 2
    assert list(rows["qualifier"].astype(str)) == ["IT", "IT"]


def test_daily_rows_start_at_local_midnight_in_utc(tmp_path):
    path = tmp_path / "d.zip"
    path.write_bytes(zipped("d.csv", daily_csv(2023)))
    rows = to_rows(read_csv(path, "daily"), "daily", parse_sites(sites_zip()))
    assert list(rows["time"]) == [
        pd.Timestamp("2023-01-02T07:00"),
        pd.Timestamp("2023-01-02T05:00"),
    ]
    assert list(rows["gmt_offset_source"]) == ["aqs_sites", "longitude"]
    assert rows["value"].iloc[0] == float("0.030100000000000002")


def test_an_uncertified_year_is_not_fetched(local_config, airdata):
    assert EPAAQSProvider().fetch(pd.Timestamp("2025-01-01")) == []


def test_a_year_is_fetched_kind_by_kind(local_config, airdata):
    urls = EPAAQSProvider().fetch(pd.Timestamp("2023-01-01"))
    assert urls == [
        file_url("44201", "hourly", 2023),
        file_url("42401", "hourly", 2023),
        file_url("SPEC", "daily", 2023),
    ]


def test_years_are_written_to_both_groups_once(local_config, airdata):
    provider = EPAAQSProvider()
    assert provider.run_partition(pd.Timestamp("2023-01-01"))
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo, "hourly") == {"2023/44201", "2023/42401", "2024/44201"}
    assert multidim.ledger(repo, "daily") == {"2023/SPEC", "2024/SPEC"}
    # The empty 2024 SO2 file needs no ledger entry for the year to be complete.
    years = pd.DatetimeIndex(["2023-01-01", "2024-01-01", "2025-01-01"])
    assert provider.missing_timesteps(years) == [pd.Timestamp("2025-01-01")]
    downloads = len(airdata)
    assert not provider.run_partition(pd.Timestamp("2023-01-01"))
    assert len(airdata) == downloads

    hourly = open_epa_aqs("2023-01-01", "2025-01-01", group="hourly", repo=repo)
    assert hourly.sizes["observation"] == 8
    # Ozone and SO2 at one site, one POC and method: two series, reused in 2024.
    assert sorted(set(hourly["parameter_code"].values)) == [42401, 44201]
    so2 = hourly.isel(observation=hourly["parameter_code"].values == 42401)
    assert list(so2["qualifier"].values) == ["IT"] * 3
    assert np.isnan(so2["value"].values[1])
    assert set(hourly["local_site_name"].values) == {"WEST PHOENIX"}
    assert (np.diff(hourly["time"].values) >= np.timedelta64(0, "ns")).all()

    daily = open_epa_aqs("2024-01-02", "2024-01-03", group="daily", repo=repo)
    assert daily.sizes["observation"] == 2
    assert set(daily["date_local"].values) == {np.datetime64("2024-01-02", "ns")}
    assert set(daily["event_type"].values) == {"None"}


def test_open_selects_by_parameter_and_box(local_config, airdata):
    provider = EPAAQSProvider()
    provider.run_partition(pd.Timestamp("2023-01-01"))
    repo = provider.get_icechunk_repo()
    ozone = open_epa_aqs("2023-01-01", "2024-01-01", parameter=44201, repo=repo)
    assert set(ozone["parameter_code"].values) == {44201}
    assert ozone.sizes["observation"] == 3
    east = open_epa_aqs("2023-01-01", "2024-01-01", bbox=(-80, 30, -60, 50), repo=repo)
    assert east.sizes["observation"] == 0
    daily_east = open_epa_aqs(
        "2023-01-01", "2024-01-01", group="daily", bbox=(-80, 30, -60, 50), repo=repo
    )
    assert list(daily_east["site_id"].values) == ["36-061-0999"]


def test_a_failed_download_keeps_the_kinds_already_written(local_config, airdata, monkeypatch):
    provider = EPAAQSProvider()
    real = epa_aqs.download_one

    def flaky(url, dest, **kw):
        return None if "daily_SPEC" in url else real(url, dest, **kw)

    monkeypatch.setattr(epa_aqs, "download_one", flaky)
    with pytest.raises(RuntimeError):
        provider.run_partition(pd.Timestamp("2023-01-01"))
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo, "hourly") == {"2023/44201", "2023/42401"}
    monkeypatch.setattr(epa_aqs, "download_one", real)
    assert provider.fetch(pd.Timestamp("2023-01-01")) == [file_url("SPEC", "daily", 2023)]
    assert provider.run_partition(pd.Timestamp("2023-01-01"))
    assert multidim.ledger(repo, "daily") == {"2023/SPEC"}


@pytest.mark.integration
@pytest.mark.skipif(
    not os.environ.get("RUN_INTEGRATION"), reason="reads aqs.epa.gov; set RUN_INTEGRATION=1"
)
def test_the_live_file_list_has_the_kinds_written():
    provider = EPAAQSProvider()
    files = provider.files()
    for group, kind in epa_aqs.year_files(files, 2020):
        assert epa_aqs.file_name(kind, group, 2020) in files.index
    assert len(epa_aqs.year_files(files, 2020)) == len(epa_aqs.HOURLY_KINDS) + 1
