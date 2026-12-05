"""Offline tests for the PSMSL store: synthetic zips in the published layout."""

from __future__ import annotations

import pathlib
import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import psmsl
from planetary_datasets.providers.observations.psmsl import (
    PSMSLProvider,
    decimal_year_to_month,
    open_psmsl,
    parse_flag,
    read_data,
    read_zip,
)

FILELIST = (
    "    1;  48.382850;   -4.494838; BREST                                   ; 190; 091; N\n"
    "   10;  37.807000; -122.465000; SAN FRANCISCO                           ; 823; 011; Y\n"
)
MONTHLY = {
    1: "  1999.9583;  7001; 0;000\n  2000.0417;  6905; 3;010\n  2000.1250;-99999;99;000\n",
    10: "  2000.0417;  7100; 0;001\n  2000.1250;  7120; 0;011\n",
}
ANNUAL = {1: " 1999;  6970;N;000\n 2000;  6980;Y;001\n", 10: " 2000;  7110;N;000\n"}


def make_zip(path: pathlib.Path, top: str, data: dict, suffix: str, release="23 Nov 2026"):
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(f"{top}/filelist.txt", FILELIST)
        archive.writestr(f"{top}/extracted_from_database", release + "\n")
        archive.writestr(f"{top}/docu/10.txt", "SANHO are the copyright owners.\n")
        archive.writestr(f"{top}/docu/1_auth.txt", "Authority text\n")
        for station, text in data.items():
            archive.writestr(f"{top}/data/{station}.{suffix}", text)
    return path


@pytest.fixture
def zips(tmp_path, monkeypatch):
    """The three products, served from ``tmp_path`` instead of psmsl.org."""
    files = {
        psmsl.RLR_MONTHLY_URL: make_zip(tmp_path / "a.zip", "rlr_monthly", MONTHLY, "rlrdata"),
        psmsl.RLR_ANNUAL_URL: make_zip(tmp_path / "b.zip", "rlr_annual", ANNUAL, "rlrdata"),
        psmsl.METRIC_MONTHLY_URL: make_zip(tmp_path / "c.zip", "met_monthly", MONTHLY, "metdata"),
    }

    def fake_download(url, dest, **kwargs):
        pathlib.Path(dest).parent.mkdir(parents=True, exist_ok=True)
        pathlib.Path(dest).write_bytes(files[url].read_bytes())
        return pathlib.Path(dest)

    monkeypatch.setattr(psmsl, "download_one", fake_download)
    return files


def test_decimal_years_are_month_starts():
    got = decimal_year_to_month(np.array([1807.0417, 1807.9583, 2000.5417]))
    assert got.tolist() == [
        pd.Timestamp("1807-01-01").value,
        pd.Timestamp("1807-12-01").value,
        pd.Timestamp("2000-07-01").value,
    ]


def test_flags_are_bits():
    assert parse_flag(pd.Series(["000", "001", "010", "011"])).tolist() == [0, 1, 2, 3]


def test_monthly_and_annual_lines_are_read():
    monthly = read_data(MONTHLY[1].encode(), "monthly")
    assert monthly["sea_level"].tolist() == [7001, 6905]  # -99999 dropped
    assert monthly["missing_days"].tolist() == [0, 3]
    assert monthly["flag"].tolist() == [0, 2]
    assert monthly["time"].tolist() == [pd.Timestamp("1999-12-01"), pd.Timestamp("2000-01-01")]
    annual = read_data(ANNUAL[1].encode(), "annual")
    assert annual["time"].tolist() == [pd.Timestamp("1999-01-01"), pd.Timestamp("2000-01-01")]
    assert annual["incomplete_year"].tolist() == [0, 1]
    assert annual["flag"].tolist() == [0, 1]


def test_a_zip_is_read_with_its_release_and_documentation(zips):
    release, stations, values = read_zip(zips[psmsl.RLR_MONTHLY_URL], "monthly")
    assert release == "2026-11-23"
    assert stations["station_id"].tolist() == [1, 10]
    assert stations["station_name"].tolist() == ["BREST", "SAN FRANCISCO"]
    assert stations["flag_for_attention"].tolist() == [0, 1]
    assert stations["documentation"].tolist() == ["", "SANHO are the copyright owners."]
    assert stations["authority_documentation"].tolist() == ["Authority text", ""]
    # Ordered by time, then station.
    assert values["station_index"].tolist() == [0, 0, 1, 1]
    assert values["time"].tolist()[1:3] == [pd.Timestamp("2000-01-01")] * 2


def test_every_group_is_written_once(local_config, zips):
    provider = PSMSLProvider()
    assert provider.run_partition(pd.Timestamp("2026-12-01"))
    assert not provider.run_partition(pd.Timestamp("2026-12-01"))
    repo = provider.get_icechunk_repo()
    for group in psmsl.GROUPS:
        assert multidim.ledger(repo, group) == {"2026-11-23"}
    session = repo.readonly_session("main")
    monthly = xr.open_zarr(session.store, group="rlr_monthly", consolidated=False)
    assert monthly.sizes == {"observation": 4, "station": 2, "day": 3}
    assert monthly["sea_level"].values.tolist() == [7001, 6905, 7100, 7120]
    assert monthly["day_start"].values.tolist() == [0, 1, 3]
    assert monthly["day_count"].values.tolist() == [1, 2, 1]
    assert monthly.attrs["release"] == "2026-11-23"
    assert "license" in monthly.attrs
    annual = xr.open_zarr(session.store, group="rlr_annual", consolidated=False)
    assert annual["incomplete_year"].values.tolist() == [0, 1, 0]


def test_a_new_release_does_not_append_to_an_old_one(local_config, zips, tmp_path):
    provider = PSMSLProvider(groups=["rlr_annual"])
    assert provider.run_partition(pd.Timestamp("2026-12-01"))
    newer = make_zip(tmp_path / "n.zip", "rlr_annual", ANNUAL, "rlrdata", release="1 Jan 2027")
    processed = xr.Dataset(attrs={"psmsl_inputs": [str(newer.rename(tmp_path / "rlr_annual.zip"))]})
    assert not provider.write_to_icechunk(provider.get_icechunk_repo(), processed)
    assert multidim.ledger(provider.get_icechunk_repo(), "rlr_annual") == {"2026-11-23"}


def test_open_psmsl_selects_periods_and_box(local_config, zips):
    provider = PSMSLProvider()
    provider.run_partition(pd.Timestamp("2026-12-01"))
    repo = provider.get_icechunk_repo()
    got = open_psmsl("2000-01-01", "2000-02-01", repo=repo)
    assert got["station_id"].values.tolist() == [1, 10]
    assert got["sea_level"].values.tolist() == [6905, 7100]
    assert got["flag"].values.tolist() == [2, 1]
    west = open_psmsl("1999-01-01", "2001-01-01", bbox=(-130, 30, -100, 40), repo=repo)
    assert set(west["station_name"].values) == {"SAN FRANCISCO"}
    annual = open_psmsl("2000-01-01", "2001-01-01", group="rlr_annual", repo=repo)
    assert annual.sizes["observation"] == 2
