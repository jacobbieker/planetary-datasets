"""GESLA records parsed from the release's text format and written to a local store.

The files are synthetic, in the GESLA-4.1 layout: a ``#`` header (with the release's
``ORGINATOR`` spelling), then ``date time sea_level qc_flag use_flag`` rows, with
``-99.9999`` or ``NaN`` for missing levels. The station table mirrors the release's
quirks: carriage-return line ends and the last two column names run together.
"""

from __future__ import annotations

import pathlib
import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.observations import gesla
from planetary_datasets.providers.observations.gesla import (
    GeslaProvider,
    open_gesla,
    read_metadata,
    read_record,
    usage,
)

COLUMNS = (
    "FILE NAME,SITE NAME,SITE CODE,COUNTRY,CONTRIBUTOR (ABBREVIATED),CONTRIBUTOR (FULL),"
    "CONTRIBUTOR WEBSITE,CONTRIBUTOR CONTACT,ORGINATOR,ORIGINATOR WEBSITE,ORIGINATOR CONTACT,"
    "LATITUDE,LONGITUDE,COORDINATE SYSTEM,START DATE/TIME,END DATE/TIME,NUMBER OF YEARS,"
    "TIME ZONE HOURS,DATUM INFORMATION,INSTRUMENT,PRECISION,NULL VALUE,GAUGE TYPE,"
    "OVERALL RECORD QUALITYDOWNLOAD LINK"
)


def header(name: str, lat: str, lon: str, null: str = "-99.9999") -> list[str]:
    """A GESLA-4.1 header for a record ``name``."""
    return [
        "# FORMAT VERSION 5.0 Web: https://gesla.org Email: gesla.help@gmail.com",
        f"# SITE NAME Site_{name}",
        "# SITE CODE 822A",
        "# COUNTRY FRA",
        "# CONTRIBUTOR University of Hawaii Sea Level Center",
        "# CONTRIBUTOR WEBSITE https://uhslc.soest.hawaii.edu",
        "# CONTRIBUTOR CONTACT someone@example.org",
        "# ORGINATOR Service Hydrographique et Oceanographique de la Marine",
        "# ORIGINATOR WEBSITE Unspecified",
        "# ORIGINATOR CONTACT other@example.org",
        f"# LATITUDE      {lat}",
        f"# LONGITUDE     {lon}",
        "# COORDINATE SYSTEM Unspecified",
        "# START DATE/TIME 1846/01/04 00:00:00",
        "# END DATE/TIME 2018/12/31 23:00:00",
        "# NUMBER OF YEARS 165",
        "# TIME ZONE HOURS 0",
        "# DATUM INFORMATION Chart Datum (CD)",
        "# INSTRUMENT Unspecified",
        "# PRECISION Unspecified",
        f"# NULL VALUE {null}",
        "# GAUGE TYPE Coastal",
        "# OVERALL RECORD QUALITY No obvious issues",
        "#",
        "# CREATION DATE UTC 2026/07/19",
        "#",
        "# COLUMN 3 Observed sea level (m)",
        "# 5 - missing value",
        "#",
    ]


def write_record(directory: pathlib.Path, name: str, rows: list[str], **kwargs) -> None:
    """A GESLA file named ``name`` holding ``rows`` (``date time level qc use``)."""
    lat, lon = kwargs.pop("lat", "48.38300000"), kwargs.pop("lon", "-4.49500000")
    lines = header(name, lat, lon, **kwargs) + rows
    (directory / name).write_text("\n".join(lines) + "\n")


def row(when: str, level: str, qc: int = 1, use: int = 1) -> str:
    """One data row at ``when`` (``yyyy/mm/dd hh:mm:ss``)."""
    return f"{when} {level:>8} {qc} {use}"


def metadata_line(name: str, abbreviation: str) -> str:
    """One station-table line for ``name``."""
    fields = [
        name,
        f"Site_{name}",
        "822A",
        "FRA",
        abbreviation,
        "Contributor",
        '"https://example.org"',
        "someone@example.org",
        "Originator",
        '"Unspecified"',
        "Unspecified",
        "  48.38300000",
        "  -4.49500000",
        "Unspecified",
        "1846/01/04 00:00:00",
        "2018/12/31 23:00:00",
        "165",
        "0",
        "Unspecified",
        "Unspecified",
        "Unspecified",
        "-99.9999",
        "Coastal",
        "No obvious issues",
        f"https://d2lyy96te42c83.cloudfront.net/v4-1/{name}",
    ]
    return ",".join(fields)


@pytest.fixture
def release(tmp_path):
    """Three records, in a directory, with the station table beside it.

    Two French records over 1990-1991 and a Venice record in 2016 only.
    """
    src = tmp_path / "release"
    src.mkdir()
    write_record(
        src,
        "brest-822a-fra-uhslc_rq",
        [
            row("1990/12/31 22:00:00", "1.2345"),
            row("1990/12/31 23:00:00", "-99.9999", qc=5, use=0),  # missing
            row("1991/01/01 00:00:00", "0.8000", qc=3, use=0),
        ],
    )
    write_record(
        src,
        "le_conquet-lec-fra-refmar",
        [
            row("1990/12/31 22:00:00", "-0.4500"),
            row("1990/12/31 22:30:00", "NaN", qc=5, use=0),  # missing, printed NaN
            row("1991/01/01 00:20:00", "0.5000", qc=2),
        ],
        lat="48.35900000",
        lon="-4.78100000",
        null="344.0001",  # nonsense, as in some WSV headers; -99.9999 still means missing
    )
    write_record(
        src,
        "venezia-ven-ita-cv",
        [row("2016/06/01 12:00:00", "-99.9990", qc=5, use=0), row("2016/06/01 12:05:00", "1.0100")],
        lat="45.43000000",
        lon="12.33000000",
    )
    table = [
        COLUMNS,
        metadata_line("brest-822a-fra-uhslc_rq", "UHSLC_RQ"),
        metadata_line("le_conquet-lec-fra-refmar", "REFMAR"),
        metadata_line("venezia-ven-ita-cv", "CV"),
    ]
    (tmp_path / gesla.METADATA).write_bytes("\r".join(table).encode() + b"\r")
    return src


def test_a_record_is_read_with_missing_levels_dropped():
    """NaN and -99.9999 (to three or four decimals) are missing; values stay exact."""
    text = "\n".join(
        header("x", "-34.20400000", "18.3")
        + [
            row("2001/02/03 04:05:06", "12.3456"),
            row("2001/02/03 05:05:06", "-99.9999", qc=5, use=0),
            row("2001/02/03 06:05:06", "-99.999", qc=5, use=0),
            row("2001/02/03 07:05:06", "NaN", qc=0, use=1),
            # A corrupt value as in the release, beyond float32 at four decimals.
            row("2001/02/03 08:05:06", "-106685.5161", qc=4, use=0),
        ]
    )
    head, rows = read_record(text.encode())
    assert head["latitude"] == -34.204
    assert head["time_zone_hours"] == 0
    assert head["originator"].startswith("Service Hydrographique")
    assert head["datum_information"] == "Chart Datum (CD)"
    assert head["null_value"] == "-99.9999"
    assert not any(key.endswith("contact") for key in head)
    assert (
        list(rows["time"])
        == pd.to_datetime(["2001-02-03T04:05:06", "2001-02-03T08:05:06"]).tolist()
    )
    assert rows["sea_level"].dtype == np.float64
    # Every value prints back to the four decimals it was published with.
    assert [f"{v:.4f}" for v in rows["sea_level"]] == ["12.3456", "-106685.5161"]
    assert rows["qc_flag"].tolist() == [1, 4]
    assert rows["use_flag"].tolist() == [1, 0]
    assert rows["qc_flag"].dtype == np.uint8


def test_the_station_table_is_read_despite_its_quirks(release):
    """Carriage-return line ends and the run-together last column names are handled."""
    table = read_metadata(release.parent / gesla.METADATA)
    assert list(table.columns) == ["series_id", "contributor_abbreviation", "download_link"]
    assert table["contributor_abbreviation"].tolist() == ["UHSLC_RQ", "REFMAR", "CV"]
    assert table["download_link"].iloc[0].endswith("/v4-1/brest-822a-fra-uhslc_rq")


def test_usage_follows_the_gesla_licence_table():
    """Suffixed abbreviations fall back to their provider; unlisted ones say so."""
    assert usage("UHSLC_RQ").startswith("Research and consultancy")
    assert "UHSLC" in usage("UHSLC_FD")
    assert usage("BfG").startswith("Research and consultancy")
    assert usage("CMEMS").startswith("Research; for consultancy")
    assert usage("CV").startswith("Research; for consultancy")
    assert usage("CRMS").startswith("Not in the GESLA licence table (CRMS)")


def test_years_are_written_in_time_order_with_a_day_index(local_config, release):
    """A year's rows are ordered by time then series; the series table is written once."""
    provider = GeslaProvider(source=release)
    assert provider.run_partition(pd.Timestamp("1990-01-01"))
    assert provider.run_partition(pd.Timestamp("1991-01-01"))
    assert not provider.run_partition(pd.Timestamp("1991-01-01"))  # in the ledger
    assert not provider.run_partition(pd.Timestamp("2000-01-01"))  # no record covers it
    assert provider.run_partition(pd.Timestamp("2016-01-01"))
    years = pd.to_datetime(["1990", "1991", "1992", "2000", "2016"])
    assert provider.missing_timesteps(years) == [pd.Timestamp("1992")]

    store = xr.open_zarr(provider.get_icechunk_repo().readonly_session("main").store)
    assert store.sizes["series"] == 3
    assert list(store["series_id"].values) == [
        "brest-822a-fra-uhslc_rq",
        "le_conquet-lec-fra-refmar",
        "venezia-ven-ita-cv",
    ]
    assert list(store["contributor_abbreviation"].values) == ["UHSLC_RQ", "REFMAR", "CV"]
    assert str(store["usage"].values[2]).startswith("Research; for consultancy")
    assert str(store["null_value"].values[1]) == "344.0001"
    np.testing.assert_array_equal(store["time_zone_hours"].values, [0, 0, 0])
    assert pd.Timestamp(store["first_time"].values[2]) == pd.Timestamp("2016-06-01T12:05")
    times = pd.to_datetime(store["time"].values)
    assert list(times) == list(
        pd.to_datetime(
            [
                "1990-12-31T22:00",
                "1990-12-31T22:00",
                "1991-01-01T00:00",
                "1991-01-01T00:20",
                "2016-06-01T12:05",
            ]
        )
    )
    np.testing.assert_array_equal(store["series_index"].values, [0, 1, 0, 1, 2])
    assert store["sea_level"].dtype == np.float64
    assert [f"{v:.4f}" for v in store["sea_level"].values] == [
        "1.2345",
        "-0.4500",
        "0.8000",
        "0.5000",
        "1.0100",
    ]
    np.testing.assert_array_equal(store["qc_flag"].values, [1, 1, 3, 2, 1])
    np.testing.assert_array_equal(store["use_flag"].values, [1, 1, 0, 1, 1])
    np.testing.assert_array_equal(store["day_start"].values, [0, 2, 4])
    np.testing.assert_array_equal(store["day_count"].values, [2, 2, 1])
    assert store.attrs["partitions_written"] == ["1990", "1991", "2000", "2016"]
    assert "non-commercial" in store.attrs["license"]


def test_open_gesla_reads_a_window_with_its_series(local_config, release):
    """Only the asked-for times come back, with their records' metadata; bbox filters."""
    provider = GeslaProvider(source=release)
    for year in (1990, 1991, 2016):
        provider.run_partition(pd.Timestamp(f"{year}-01-01"))
    repo = provider.get_icechunk_repo()
    ds = open_gesla("1990-12-31T23:00", "1991-01-02", repo=repo)
    assert list(ds["series_id"].values) == [
        "brest-822a-fra-uhslc_rq",
        "le_conquet-lec-fra-refmar",
    ]
    assert ds["sea_level"].values[0] == pytest.approx(0.8)
    assert ds["qc_flag"].values.tolist() == [3, 2]
    assert ds["datum_information"].values[0] == "Chart Datum (CD)"
    venice = open_gesla("1990-01-01", "2020-01-01", bbox=(10, 40, 15, 50), repo=repo)
    assert set(venice["series_id"].values) == {"venezia-ven-ita-cv"}


def test_the_release_zip_is_read_in_place(local_config, release, tmp_path):
    """The zip is read member by member, and the station table found beside it."""
    archive = tmp_path / gesla.ARCHIVE
    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as out:
        for path in sorted(release.iterdir()):
            out.write(path, arcname=path.name)
    provider = GeslaProvider(source=archive)
    assert provider.metadata == tmp_path / gesla.METADATA
    assert provider.run_partition(pd.Timestamp("1991-01-01"))
    store = xr.open_zarr(provider.get_icechunk_repo().readonly_session("main").store)
    assert store.sizes["observation"] == 2
    assert store.sizes["series"] == 3


def test_the_release_defaults_to_the_data_dir(local_config):
    """Without ``source``, the zip is looked for under data_dir; a missing one says how."""
    provider = GeslaProvider()
    assert provider.source == local_config.data_dir / "gesla" / gesla.ARCHIVE
    assert provider.metadata == local_config.data_dir / "gesla" / gesla.METADATA
    with pytest.raises(FileNotFoundError, match="on request"):
        provider.fetch(pd.Timestamp("2000-01-01"))


def test_the_dagster_asset_is_manual_and_yearly():
    """One partition per year of the release, kept off the schedules."""
    import dagster as dg

    from dags.assets import gesla as gesla_assets
    from dags.factory import SCHEDULE_TAG

    asset = gesla_assets.gesla_sea_level
    assert asset.tags_by_key[asset.key][SCHEDULE_TAG] == "manual"
    keys = gesla_assets.YEARLY_GESLA.get_partition_keys()
    assert keys[0] == str(gesla.FIRST_YEAR)
    assert keys[-1] == str(gesla.LAST_YEAR)
    dg.Definitions(assets=[asset])
