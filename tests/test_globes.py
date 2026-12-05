"""GLOBES wave series parsed from the release's text format and written to a local store.

The files are synthetic, in the release's layout: a ``#`` header, then
``date time Hs Hm Tp Tz Tm Dir Sp FL1 FL2`` rows with ``-99.9999`` for missing values.
"""

from __future__ import annotations

import pathlib
import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.observations import globes
from planetary_datasets.providers.observations.globes import (
    GlobesProvider,
    open_globes,
    parse_header,
    read_series,
)

NULL = "-99.9999"


def write_series(
    directory: pathlib.Path,
    name: str,
    rows: list[str],
    *,
    lat: str = "37.50000000",
    lon: str = "-73.40000000",
    tz: str = "0",
    usage: str = "Reuse and redistribution permitted for all uses. Cite GLOBES.",
) -> pathlib.Path:
    """A GLOBES file named ``name`` holding ``rows`` (``date time Hs ... FL1 FL2``)."""
    header = [
        "# FORMAT VERSION 1.0. Email: someone@example.org",
        f"# SITE NAME Site {name}",
        "# SITE CODE 44015",
        "# COUNTRY USA",
        "# CONTRIBUTOR NOAA National Data Buoy Center",
        "# CONTRIBUTOR WEBSITE https://www.ndbc.noaa.gov/",
        "# CONTRIBUTOR CONTACT webmaster@example.org",
        "# ORIGINATOR NOAA National Data Buoy Center",
        "# ORIGINATOR WEBSITE https://www.ndbc.noaa.gov/",
        f"# LATITUDE   {lat}",
        f"# LONGITUDE  {lon}",
        "# COORDINATE SYSTEM Unspecified",
        f"# TIME ZONE HOURS {tz}",
        "# BUOY DEPTH 70 m",
        "# INSTRUMENT 3-meter discus buoy",
        "# PRECISION Unspecified",
        "# NULL VALUE -99.9999",
        f"# USAGE {usage}",
        "# ",
        "# COLUMN 1 Date yyyy/mm/dd",
        "# FL2 timestamp-level GLOBES use flag",
        "# ",
    ]
    path = directory / name
    path.write_text("\n".join(header + rows) + "\n")
    return path


def row(when: str, hs: str = "0.7000", direction: str = NULL, fl1: int = 1, fl2: int = 1) -> str:
    """One data row at ``when`` (``yyyy/mm/dd hh:mm:ss``)."""
    values = [hs, NULL, "3.8000", NULL, "3.6000", direction, NULL]
    return f"{when} " + " ".join(f"{v:>12}" for v in values) + f" {fl1} {fl2}"


@pytest.fixture
def release(tmp_path):
    """Three series: two buoys over 1990-1991, one in 2016 only."""
    src = tmp_path / "release"
    src.mkdir()
    write_series(
        src,
        "a-buoy-usa-ndbc",
        [
            row("1990/12/31 22:00:00", "1.2000", "270.0000"),
            row("1990/12/31 23:00:00", NULL, fl1=9, fl2=0),  # every variable missing
            row("1991/01/01 00:00:00", "1.3000", "275.5000"),
        ],
    )
    write_series(
        src,
        "b-buoy-jpn-nowphas",
        [row("1990/12/31 22:00:00", "0.4500"), row("1991/01/01 00:20:00", "0.5000", fl1=2)],
        lat="35.0",
        lon="139.5",
        tz="9",
    )
    write_series(
        src,
        "c-buoy-zaf-sadco",
        [row("2016/06/01 12:00:00", "2.0000")],
        lat="-34.2",
        lon="18.3",
        tz="NaN",
        usage="Restricted to non-commercial research; no third-party redistribution. Cite GLOBES.",
    )
    return src


def test_the_header_and_rows_are_read():
    """Missing values are NaN, all-missing rows are dropped and values stay exact."""
    text = "\n".join(
        [
            "# LATITUDE   -34.20400000",
            "# TIME ZONE HOURS NaN",
            "# CONTRIBUTOR Someone",
            "# CONTRIBUTOR WEBSITE https://example.org",
            row("2001/02/03 04:05:06", "12.3456", "359.9999"),
            row("2001/02/03 05:05:06", NULL, fl1=9, fl2=0),
        ]
    )
    header, rows = read_series(text.encode())
    assert header["latitude"] == -34.204
    assert np.isnan(header["source_utc_offset_hours"])
    assert header["contributor"] == "Someone"
    assert header["contributor_website"] == "https://example.org"
    assert header["site_name"] == ""
    assert list(rows["time"]) == [pd.Timestamp("2001-02-03T04:05:06")]
    assert rows["significant_wave_height"].dtype == np.float32
    # Every value prints back to the four decimals it was published with.
    assert f"{rows['significant_wave_height'][0]:.4f}" == "12.3456"
    assert f"{rows['wave_direction'][0]:.4f}" == "359.9999"
    assert np.isnan(rows["maximum_wave_height"][0])
    assert rows["qc_flag"].dtype == np.uint8


def test_header_fields_do_not_swallow_longer_keys():
    """``CONTRIBUTOR WEBSITE`` is not read as the contributor."""
    header = parse_header(["# CONTRIBUTOR WEBSITE https://x", "# CONTRIBUTOR X"])
    assert header["contributor"] == "X"
    assert header["contributor_website"] == "https://x"


def test_years_are_written_in_time_order_with_a_day_index(local_config, release):
    """A year's rows are ordered by time then series; the series table is written once."""
    provider = GlobesProvider(source=release)
    assert provider.run_partition(pd.Timestamp("1990-01-01"))
    assert provider.run_partition(pd.Timestamp("1991-01-01"))
    assert not provider.run_partition(pd.Timestamp("1991-01-01"))  # in the ledger
    assert not provider.run_partition(pd.Timestamp("2000-01-01"))  # no series covers it
    assert provider.run_partition(pd.Timestamp("2016-01-01"))
    years = pd.to_datetime(["1990", "1991", "1992", "2000", "2016"])
    assert provider.missing_timesteps(years) == [pd.Timestamp("1992")]

    store = xr.open_zarr(provider.get_icechunk_repo().readonly_session("main").store)
    assert store.sizes["series"] == 3
    assert list(store["series_id"].values) == [
        "a-buoy-usa-ndbc",
        "b-buoy-jpn-nowphas",
        "c-buoy-zaf-sadco",
    ]
    np.testing.assert_array_equal(store["source_utc_offset_hours"].values[:2], [0, 9])
    assert "non-commercial" in str(store["usage"].values[2])
    times = pd.to_datetime(store["time"].values)
    assert list(times) == list(
        pd.to_datetime(
            [
                "1990-12-31T22:00",
                "1990-12-31T22:00",
                "1991-01-01T00:00",
                "1991-01-01T00:20",
                "2016-06-01T12:00",
            ]
        )
    )
    np.testing.assert_array_equal(store["series_index"].values, [0, 1, 0, 1, 2])
    assert store["significant_wave_height"].dtype == np.float32
    assert store["wave_direction"].dtype == np.float32
    np.testing.assert_array_equal(store["day_start"].values, [0, 2, 4])
    np.testing.assert_array_equal(store["day_count"].values, [2, 2, 1])
    assert store.attrs["partitions_written"] == ["1990", "1991", "2000", "2016"]


def test_open_globes_reads_a_window_with_its_series(local_config, release):
    """Only the asked-for times come back, with their series' metadata, and bbox filters."""
    provider = GlobesProvider(source=release)
    for year in (1990, 1991, 2016):
        provider.run_partition(pd.Timestamp(f"{year}-01-01"))
    repo = provider.get_icechunk_repo()
    ds = open_globes("1990-12-31T23:00", "1991-01-02", repo=repo)
    assert list(ds["series_id"].values) == ["a-buoy-usa-ndbc", "b-buoy-jpn-nowphas"]
    assert ds["significant_wave_height"].values[0] == pytest.approx(1.3)
    assert ds["qc_flag"].values.tolist() == [1, 2]
    japan = open_globes("1990-01-01", "1992-01-01", bbox=(130, 30, 150, 40), repo=repo)
    assert set(japan["series_id"].values) == {"b-buoy-jpn-nowphas"}


def test_a_zipped_release_reads_like_the_unzipped_one(local_config, release, tmp_path):
    """The release zip is read member by member, without unzipping it."""
    archive = tmp_path / "GLOBES-1_ALL.zip"
    with zipfile.ZipFile(archive, "w") as out:
        for path in sorted(release.iterdir()):
            out.write(path, arcname=path.name)
    provider = GlobesProvider(source=archive)
    assert provider.run_partition(pd.Timestamp("1991-01-01"))
    store = xr.open_zarr(provider.get_icechunk_repo().readonly_session("main").store)
    assert store.sizes["observation"] == 2
    assert store.sizes["series"] == 3


def test_the_release_is_downloaded_once_and_checked(local_config, release, tmp_path, monkeypatch):
    """A download whose md5 differs from the release's is refused and removed."""
    archive = tmp_path / "zipped.zip"
    with zipfile.ZipFile(archive, "w") as out:
        for path in sorted(release.iterdir()):
            out.write(path, arcname=path.name)
    calls = []

    def fake_download(url, dest, **kwargs):
        calls.append(url)
        pathlib.Path(dest).parent.mkdir(parents=True, exist_ok=True)
        pathlib.Path(dest).write_bytes(archive.read_bytes())
        return pathlib.Path(dest)

    monkeypatch.setattr(globes, "download_one", fake_download)
    with pytest.raises(RuntimeError, match="md5"):
        GlobesProvider().archive()
    assert not list((local_config.data_dir / "globes").rglob("*.zip"))

    monkeypatch.setattr(globes, "ARCHIVE_MD5", globes._md5(archive))
    provider = GlobesProvider()
    assert provider.archive().exists()
    provider.archive()
    assert calls == [globes.ARCHIVE_URL] * 2
