"""Offline tests for the NOAA GML aerosol store: listings and downloads are replaced by fakes."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.observations import gml_aerosol
from planetary_datasets.providers.observations.gml_aerosol import (
    GMLAerosolProvider,
    decode_flags,
    file_key,
    open_gml_aerosol,
    parse_file,
    variable_name,
)

NEPH = (
    "aerosol_light_scattering_coefficient, 1/Mm, Wavelength=550.0 nm, Statistics=arithmetic mean",
    "aerosol_light_scattering_coefficient, 1/Mm, Wavelength=550.0 nm, Statistics=percentile:15.87",
    "pressure, hPa, Location=instrument internal, Statistics=arithmetic mean, Matrix=instrument",
)
CPC = ("particle_number_concentration, 1/cm3, Statistics=arithmetic mean",)


def nasa_ames(
    year: int,
    descriptions: tuple[str, ...],
    rows: list[tuple[float, list[str], str]],
    header: dict[str, str],
    missing: str = "9999.99",
) -> bytes:
    """An EBAS NASA-Ames 1001 file like GML's: ``rows`` are (start days, values, numflag)."""
    variables = ["end_time of measurement, days from the file reference point", *descriptions]
    variables.append("numflag, no unit")
    comments = [
        "Data definition:              EBAS_1.1",
        *[f"{k + ':':<30}{v}" for k, v in header.items()],
        "starttime endtime " + " ".join(f"v{i}" for i in range(len(descriptions))) + " flag",
    ]
    lines = [
        "",  # first line filled in once the header length is known
        "Andrews, Betsy",
        "US06L, NOAA/GML",
        "Andrews, Betsy",
        "GAW-WDCA NOAA-ESRL",
        "1 1",
        f"{year} 01 01 2026 01 11",
        "0.041667",
        "days from file reference point",
        str(len(variables)),
        " ".join(["1"] * len(variables)),
        " ".join(["999.999999", *[missing] * len(descriptions), "9.999"]),
        *variables,
        "0",
        str(len(comments)),
        *comments,
    ]
    lines[0] = f"{len(lines)} 1001"
    for start, values, flag in rows:
        lines.append(f"{start:11.6f} {start + 1 / 24:11.6f} " + " ".join(values) + f" {flag}")
    return ("\n".join(lines) + "\n").encode("latin-1")


def header(code: str, name: str, lat: float, lon: float, matrix: str, instrument: str) -> dict:
    return {
        "Station code": code,
        "Station GAW-Name": name,
        "Station latitude": f"{lat}",
        "Station longitude": f"{lon}",
        "Station altitude": "11m",
        "Matrix": matrix,
        "Instrument type": instrument,
        "Instrument name": f"{instrument}_{code}",
        "Originator": '"Andrews, Betsy, ""Boulder, CO"", USA"',
    }


def test_variable_names_spell_out_wavelength_statistic_and_location():
    assert variable_name(NEPH[0]) == ("aerosol_light_scattering_coefficient_550nm", "Mm-1")
    assert variable_name(NEPH[1]) == (
        "aerosol_light_scattering_coefficient_550nm_percentile_15_87",
        "Mm-1",
    )
    assert variable_name(NEPH[2]) == ("pressure_instrument_internal", "hPa")
    assert variable_name(CPC[0]) == ("particle_number_concentration", "cm-3")
    assert variable_name("aerosol_light_scattering_coefficient, 1/Mm, Wavelength=450 nm")[0] == (
        "aerosol_light_scattering_coefficient_450nm"
    )


def test_numflags_decode_into_three_digit_codes():
    flags = decode_flags(pd.Series(["0.000000000", "0.999000000", "0.110189", "0.000", "0.1"]))
    assert flags.tolist() == [[0, 0, 0], [999, 0, 0], [110, 189, 0], [0, 0, 0], [100, 0, 0]]


def test_revision_stamp_is_not_part_of_a_files_identity():
    a = "brw/US0008R.20240101000000.20260111053601.nephelometer..pm10.1y.1h.X.lev2.nas"
    b = "brw/US0008R.20240101000000.20270101000000.nephelometer..pm10.1y.1h.X.lev2.nas"
    assert file_key(a) == file_key(b)
    assert file_key(a) != file_key(a.replace("pm10", "pm1"))


def test_parse_file_masks_missing_and_drops_empty_rows():
    raw = nasa_ames(
        1976,
        NEPH,
        [
            (0.0, ["9999.99", "9999.99", "9999.99"], "0.999000000"),
            (1 / 24, ["18.98", "16.69", "1021.2"], "0.000000000"),
            (2 / 24, ["9999.99", "15.00", "1021.3"], "0.110000000"),
        ],
        header("US0008R", "Barrow, Alaska", 71.323013, -156.611465, "aerosol", "nephelometer"),
    )
    parsed = parse_file(raw.decode("latin-1"))
    rows = parsed.rows
    assert len(rows) == 2
    assert rows["time"].tolist() == [
        pd.Timestamp("1976-01-01T01:00"),
        pd.Timestamp("1976-01-01T02:00"),
    ]
    assert rows["end_time"].iloc[0] == pd.Timestamp("1976-01-01T02:00")
    mean = rows["aerosol_light_scattering_coefficient_550nm"]
    assert mean.dtype == np.float32
    assert np.isnan(mean.iloc[1]) and f"{mean.iloc[0]:.2f}" == "18.98"
    assert rows["flag_1"].tolist() == [0, 110]
    assert parsed.attrs["pressure_instrument_internal"]["units"] == "hPa"
    record = gml_aerosol.file_record(parsed, "brw", "x.nas", 1976)
    assert record["station_name"] == "Barrow, Alaska"
    assert record["altitude"] == 11.0
    assert record["originator"] == 'Andrews, Betsy, "Boulder, CO", USA'
    assert record["data_license"] == gml_aerosol.DEFAULT_LICENSE


def test_values_float32_cannot_reprint_stay_float64():
    raw = nasa_ames(
        2000,
        CPC,
        [(0.0, ["1234567.891"], "0.000")],
        header("US1200R", "Mauna Loa", 19.5, -155.6, "aerosol", "cpc"),
        missing="9999999.999",
    )
    rows = parse_file(raw.decode("latin-1")).rows
    assert rows["particle_number_concentration"].dtype == np.float64
    assert rows["particle_number_concentration"].iloc[0] == 1234567.891


class FakeIndex:
    """A listing of ``{year: [<station>/<name>]}``, files served from ``content``."""

    def __init__(self, files: dict[int, list[str]]):
        self.listing = files

    def files(self, year: int) -> list[str]:
        return sorted(self.listing.get(year, []))

    def url(self, token: str, year: int) -> str:
        return f"https://example.invalid/{token.split('/')[0]}/{year}/{token.split('/')[1]}"


def name(code: str, year: int, revision: str, kind: str) -> str:
    return f"{code}.{year}0101000000.{revision}.{kind}.1y.1h.US06L_X.lev2.nas"


@pytest.fixture
def archive(monkeypatch):
    """BRW nephelometer and MLO CPC for 2000; the store is written into ``local_config``."""
    content: dict[str, bytes] = {}

    def add(station, code, year, revision, kind, descriptions, rows, head):
        token = f"{station}/{name(code, year, revision, kind)}"
        content[token.split("/")[1]] = nasa_ames(year, descriptions, rows, head)
        return token

    brw = header("US0008R", "Barrow", 71.3, -156.6, "pm10", "nephelometer")
    mlo = header("US1200R", "Mauna Loa", 19.5, -155.6, "aerosol", "cpc")
    tokens = {
        "brw": add(
            "brw",
            "US0008R",
            2000,
            "20200630200128",
            "nephelometer..pm10",
            NEPH,
            [
                (0.0, ["10.00", "9.50", "1000.1"], "0.000"),
                (1.0, ["11.00", "9.99", "1000.2"], "0.000"),
            ],
            brw,
        ),
        "mlo": add(
            "mlo",
            "US1200R",
            2000,
            "20200630200128",
            "cpc..aerosol",
            CPC,
            [(0.5, ["250.10"], "0.000"), (1.5, ["260.20"], "0.189")],
            mlo,
        ),
        "brw_revised": add(
            "brw",
            "US0008R",
            2000,
            "20260101000000",
            "nephelometer..pm10",
            NEPH,
            [(0.0, ["99.00", "9.50", "1000.1"], "0.000")],
            brw,
        ),
    }

    def download_many(urls, dest_dir, **kwargs):
        dest_dir = pathlib.Path(dest_dir)
        dest_dir.mkdir(parents=True, exist_ok=True)
        out = []
        for url in urls:
            path = dest_dir / url.rsplit("/", 1)[1]
            path.write_bytes(content[path.name])
            out.append(path)
        return out

    monkeypatch.setattr(gml_aerosol, "download_many", download_many)
    return tokens


def test_a_year_is_written_once_and_late_files_are_appended(local_config, archive):
    index = FakeIndex({2000: [archive["brw"]]})
    provider = GMLAerosolProvider(config=local_config, index=index)
    year = pd.Timestamp("2000-01-01")
    assert provider.missing_timesteps(pd.DatetimeIndex([year])) == [year]
    assert provider.run_partition(year)
    assert provider.missing_timesteps(pd.DatetimeIndex([year])) == []
    assert not provider.run_partition(year)

    # MLO's year is published later, alongside a regeneration of BRW's file.
    index.listing[2000] = [archive["brw_revised"], archive["mlo"]]
    assert provider.missing_timesteps(pd.DatetimeIndex([year])) == [year]
    assert provider.run_partition(year)
    assert not provider.run_partition(year)

    repo = provider.get_icechunk_repo()
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store.sizes["observation"] == 4
    assert store.sizes["file"] == 2
    assert store["station"].values.tolist() == ["brw", "mlo"]
    assert len(store.attrs["partitions_written"]) == 2
    # The regenerated BRW row (99.00) was not written.
    neph = store["aerosol_light_scattering_coefficient_550nm"].values
    assert np.nanmax(neph) == pytest.approx(11.0)
    # MLO rows have no nephelometer values; BRW rows no particle counts.
    cpc = store["particle_number_concentration"].values
    assert np.isnan(cpc[:2]).all() and np.isnan(neph[2:]).all()
    assert store["flag_1"].values.tolist() == [0, 0, 0, 189]
    assert store["day_date"].size == 4


def test_open_reads_a_window_with_station_attributes(local_config, archive):
    index = FakeIndex({2000: [archive["brw"], archive["mlo"]]})
    provider = GMLAerosolProvider(config=local_config, index=index)
    provider.run_partition(pd.Timestamp("2000-01-01"))
    repo = provider.get_icechunk_repo()

    ds = open_gml_aerosol("2000-01-01T06:00", "2000-01-02T06:00", repo=repo)
    assert list(pd.to_datetime(ds["time"].values)) == [
        pd.Timestamp("2000-01-01T12:00"),
        pd.Timestamp("2000-01-02T00:00"),
    ]
    assert ds["station"].values.tolist() == ["mlo", "brw"]
    assert ds["matrix"].values.tolist() == ["aerosol", "pm10"]

    north = open_gml_aerosol(
        "2000-01-01", "2000-01-03", bbox=(-180, 60, 0, 90), variables=[], repo=repo
    )
    assert set(north["station"].values) == {"brw"}
    assert "aerosol_light_scattering_coefficient_550nm" not in north


def test_nothing_listed_is_nothing_to_do(local_config):
    provider = GMLAerosolProvider(config=local_config, index=FakeIndex({}))
    year = pd.Timestamp("1975-01-01")
    assert provider.missing_timesteps(pd.DatetimeIndex([year])) == []
    assert provider.fetch(year) == []
