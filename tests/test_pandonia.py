"""Offline tests for the Pandonia store: the API listing and downloads are replaced by fakes.

The files are synthetic but follow the PGN L2 format: a ``Key: value`` header, dashed
lines around ``Column N:`` descriptions copied from real files, and whitespace rows.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import pandonia
from planetary_datasets.providers.observations.pandonia import (
    EMPTY_SOURCE,
    PandoniaProvider,
    column_name,
    download_url,
    open_pandonia,
    parse_l2,
    settled,
)

DASHES = "-" * 87
DIRECT_COLUMNS = [
    "UT date and time for measurement center, yyyymmddThhmmssZ (ISO 8601)",
    "Fractional days since 1-Jan-2000 UT midnight for measurement center",
    "Solar zenith angle for measurement center [deg]",
    "Calibration file version",
    "Integration time [ms]",
    "Effective position of filterwheel #1, 0=filterwheel not used, 1-9 are valid positions",
    "Estimated aerosol optical depth at center wavelength of fitting window",
    "L2 data quality flag for nitrogen dioxide, 0=assured high quality, 1=assured medium "
    "quality, 2=assured low quality, 10=not-assured high quality, 11=not-assured medium "
    "quality, 12=not-assured low quality, 20=unusable high quality, 21=unusable medium "
    "quality, 22=unusable low quality",
    "Sum over 2^i using those i, for which the corresponding L2 data quality parameter for "
    "nitrogen dioxide exceeds the DQ1 limit, 0=L2Fit data quality above 0, 1=Retrieval error",
    "Nitrogen dioxide total vertical column amount [moles per square meter], "
    "-9e99=retrieval not successful",
    "Independent uncertainty of nitrogen dioxide total vertical column amount [moles per "
    "square meter], -1=cross section is zero in this wavelength range",
]


def l2_file(
    pan: int,
    location: str,
    version: str,
    rows: list[str],
    lat: float = 38.9926,
    lon: float = -76.8396,
    columns: list[str] = DIRECT_COLUMNS,
) -> bytes:
    """A PGN L2 file."""
    header = [
        f"File name: Pandora{pan}s1_{location}_L2_{version}.txt",
        "File generation date: 20261121T050708.1Z",
        "Data description: Level 2 file (columns and more)",
        f"Data file version: {version}",
        "Data product status: Nitrogen dioxide data are official",
        "Local principal investigator: Some One",
        "Network principal investigator: Alexander Cede",
        f"DOI: 10.48596/pgn.{version}.{location}.P{pan}s1",
        "Instrument type: Pandora",
        f"Instrument number: {pan}",
        "Spectrometer number: 1",
        "Processing software version used: BlickP v1.8.104",
        f"Full location name: {location} full name",
        f"Short location name: {location}",
        "Country of location: USA",
        f"Location latitude [deg]: {lat}",
        f"Location longitude [deg]: {lon}",
        "Location altitude [m]: 90",
        "Data start time: NONE",
        "Data end time: NONE",
        "Data caveats: None",
    ]
    described = [f"Column {i}: {c}" for i, c in enumerate(columns, start=1)]
    lines = header + [DASHES] + described + [DASHES] + rows
    # The real files are Latin-1, with a degree sign in some descriptions.
    return ("\n".join(lines) + "\n").encode("latin-1")


def direct_row(stamp: str, sza: str = "45.12", column: str = "1.6140e-04", flag: int = 0):
    return f"{stamp} 9820.501584 {sza} 20 369.470 4 0.131 {flag} 0 {column} 4.8932e-07"


def name(pan: int, location: str, day: str, code: str) -> str:
    return f"Pandora{pan}s1_{location}_{day}_L2_{code}c20d20240823p1-8.txt"


class FakeIndex:
    def __init__(self, days: dict[str, list[str]]):
        self.days = days

    def files_for(self, day):
        names = self.days.get(f"{pd.Timestamp(day):%Y%m%d}", [])
        return [{"filename": n, "metadata_blickp_version": "p1-8"} for n in names] + [
            {"filename": n.replace("p1-8", "p1-9"), "metadata_blickp_version": "p1-9"}
            for n in names
        ]


@pytest.fixture
def archive(monkeypatch):
    """Day 1: Pandora2 at GreenbeltMD (NO2 and O3); day 2 adds Pandora106 at Innsbruck."""
    files = {
        name(2, "GreenbeltMD", "20240101", "rnvs3"): l2_file(
            2,
            "GreenbeltMD",
            "rnvs3p1-8",
            [
                direct_row("20240101T150000.0Z"),
                direct_row("20240101T140000.5Z", column="-9.0000e+99", flag=22),
                # A file's day is the local day: an evening in Maryland is the next UTC day.
                direct_row("20240102T002000.0Z"),
            ],
        ),
        name(2, "GreenbeltMD", "20240101", "rout2"): l2_file(
            2, "GreenbeltMD", "rout2p1-8", [direct_row("20240101T150500.0Z")]
        ),
        name(2, "GreenbeltMD", "20240102", "rnvs3"): l2_file(
            2, "GreenbeltMD", "rnvs3p1-8", [direct_row("20240102T120000.0Z")]
        ),
        name(106, "Innsbruck", "20240102", "rnvs3"): l2_file(
            106,
            "Innsbruck",
            "rnvs3p1-8",
            [direct_row("20240102T090000.0Z"), direct_row("20240102T100000.0Z", sza="33.1234567")],
            lat=47.2643,
            lon=11.3852,
        ),
    }
    served = {download_url(n): raw for n, raw in files.items()}
    monkeypatch.setattr(pandonia, "read_bytes", lambda url, **kw: served.get(url))
    days: dict[str, list[str]] = {}
    for n in files:
        days.setdefault(n.split("_")[2], []).append(n)
    return FakeIndex(days)


def test_a_day_settles_three_days_on():
    now = pd.Timestamp("2024-01-04T00:00")
    assert settled(pd.Timestamp("2024-01-01"), now=now)
    assert not settled(pd.Timestamp("2024-01-02"), now=now)


@pytest.mark.parametrize(
    ("description", "expected"),
    [
        (DIRECT_COLUMNS[7], "l2_data_quality_flag_for_nitrogen_dioxide"),
        (DIRECT_COLUMNS[8], "l2_nitrogen_dioxide_dq1_exceedance_bits"),
        (
            "Sum over 2^i using those i, for which the corresponding L1 data quality parameter "
            "exceeds the DQ2 limit (same parameters as for DQ1)",
            "l1_dq2_exceedance_bits",
        ),
        (DIRECT_COLUMNS[5], "effective_position_of_filterwheel_1"),
        (DIRECT_COLUMNS[9], "nitrogen_dioxide_total_vertical_column_amount"),
        (
            "Wavelength effective temperature [\xb0C], 999=no effective temperature given",
            "wavelength_effective_temperature",
        ),  # fmt: skip
    ],
)
def test_column_names_come_from_the_descriptions(description, expected):
    assert column_name(description) == expected


def test_a_file_parses_with_flags_as_integers_and_floats_kept_exactly():
    raw = l2_file(
        2,
        "GreenbeltMD",
        "rnvs3p1-8",
        [direct_row("20240101T150000.9Z", sza="33.1234567"), direct_row("20240101T150100Z")],
    )
    parsed = parse_l2(raw)
    rows = parsed.rows
    assert parsed.version == "rnvs3p1-8"
    assert parsed.instrument_key == "Pandora2s1_GreenbeltMD"
    assert rows["time"].tolist() == [
        pd.Timestamp("2024-01-01T15:00:00.9"),
        pd.Timestamp("2024-01-01T15:01:00"),
    ]
    assert rows["l2_data_quality_flag_for_nitrogen_dioxide"].dtype == np.int32
    assert rows["calibration_file_version"].dtype == np.int32
    # Seven significant digits, and the -9e99 code, need float64; the rest fit float32.
    assert "solar_zenith_angle_for_measurement_center" in parsed.float64
    assert "nitrogen_dioxide_total_vertical_column_amount" in parsed.float64
    assert "estimated_aerosol_optical_depth_at_center_wavelength_of_fitting_window" not in (
        parsed.float64
    )
    attrs = parsed.attrs["nitrogen_dioxide_total_vertical_column_amount"]
    assert attrs["units"] == "mol m-2"
    assert "-9e99=retrieval not successful" in attrs["long_name"]


def test_a_file_without_rows_parses_empty():
    parsed = parse_l2(l2_file(2, "GreenbeltMD", "rnvs3p1-8", []))
    assert parsed.rows.empty
    assert "nitrogen_dioxide_total_vertical_column_amount" in parsed.names


def test_a_file_without_column_descriptions_is_rejected():
    with pytest.raises(ValueError):
        parse_l2(b"File name: x\nData file version: rnvs3p1-8\n")


def test_fetch_waits_for_the_day_to_settle_and_reads_one_processor(local_config, archive):
    provider = PandoniaProvider(index=archive)
    assert provider.fetch(pd.Timestamp.now().normalize()) == []
    urls = provider.fetch(pd.Timestamp("2024-01-01"))
    assert len(urls) == 2 and all("p1-8" in u for u in urls)
    assert provider.fetch(pd.Timestamp("2024-01-05")) == [EMPTY_SOURCE]


def test_days_are_written_once_into_one_group_per_retrieval_version(local_config, archive):
    provider = PandoniaProvider(index=archive)
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    assert provider.run_partition(pd.Timestamp("2024-01-02"))
    assert not provider.run_partition(pd.Timestamp("2024-01-02"))
    # A settled day without files is recorded without rows.
    assert not provider.run_partition(pd.Timestamp("2024-01-03"))

    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"p1-8:2024-01-01", "p1-8:2024-01-02", "p1-8:2024-01-03"}
    assert multidim.ledger(repo, "rnvs3p1-8") == {"2024-01-01", "2024-01-02"}
    assert multidim.ledger(repo, "rout2p1-8") == {"2024-01-01"}
    assert provider.missing_timesteps(pd.date_range("2024-01-01", "2024-01-04")) == [
        pd.Timestamp("2024-01-04")
    ]

    store = xr.open_zarr(repo.readonly_session("main").store, group="rnvs3p1-8", consolidated=False)
    assert store.sizes["observation"] == 6
    assert store["instrument_key"].values.tolist() == [
        "Pandora2s1_GreenbeltMD",
        "Pandora106s1_Innsbruck",
    ]
    assert store["day_start"].values.tolist() == [0, 3]
    assert store["day_count"].values.tolist() == [3, 3]
    assert store["file_instrument_index"].values.tolist() == [0, 1, 0]
    # Within a day, ordered by instrument key, then time; the published -9e99 kept as is.
    first_day = store["time"].values[:3]
    assert (np.diff(first_day) > np.timedelta64(0, "ns")).all()
    assert store["nitrogen_dioxide_total_vertical_column_amount"].values[0] == -9e99
    assert store["l2_data_quality_flag_for_nitrogen_dioxide"].values[:2].tolist() == [22, 0]


def test_open_pandonia_reads_the_days_asked_for(local_config, archive):
    provider = PandoniaProvider(index=archive)
    for day in ("2024-01-01", "2024-01-02"):
        provider.run_partition(pd.Timestamp(day))
    repo = provider.get_icechunk_repo()

    # The previous file day's evening row is read too.
    ds = open_pandonia("2024-01-02", "2024-01-03", repo=repo)
    assert ds.sizes["observation"] == 4
    assert ds["time"].values[0] == np.datetime64("2024-01-02T00:20")
    assert (np.diff(ds["time"].values) >= np.timedelta64(0, "ns")).all()
    assert set(ds["location"].values) == {"GreenbeltMD", "Innsbruck"}
    assert "file_name" in ds and "solar_zenith_angle_for_measurement_center" in ds

    europe = open_pandonia(
        "2024-01-01",
        "2024-01-03",
        variables=["nitrogen_dioxide_total_vertical_column_amount"],
        bbox=(0.0, 40.0, 20.0, 55.0),
        repo=repo,
    )
    assert set(europe["instrument_key"].values) == {"Pandora106s1_Innsbruck"}
    assert "solar_zenith_angle_for_measurement_center" not in europe
    ozone = open_pandonia("2024-01-01", "2024-01-02", product="rout2p1-8", repo=repo)
    assert ozone.sizes["observation"] == 1


def test_seven_digit_values_round_trip_through_the_store(local_config, archive):
    provider = PandoniaProvider(index=archive)
    provider.run_partition(pd.Timestamp("2024-01-02"))
    ds = open_pandonia("2024-01-02", "2024-01-03", repo=provider.get_icechunk_repo())
    assert 33.1234567 in ds["solar_zenith_angle_for_measurement_center"].values.tolist()
