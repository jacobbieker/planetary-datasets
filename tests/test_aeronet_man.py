"""Offline tests for the AERONET MAN store: synthetic tarballs in the published layout."""

from __future__ import annotations

import io
import tarfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations.aeronet_man import (
    GROUPS,
    AeronetMANProvider,
    group_name,
    man_name,
    open_aeronet_man,
    parse_file,
)

AOD_HEADER = (
    "Date(dd:mm:yyyy),Time(hh:mm:ss),Air Mass,Latitude,Longitude,AOD_340nm,AOD_380nm,"
    "AOD_440nm,AOD_500nm{int},AOD_675nm,AOD_870nm,AOD_1020nm,AOD_1640nm,Water Vapor(cm),"
    "440-870nm_Angstrom_Exponent,Last_Processing_Date(dd:mm:yyyy),AERONET_Number,"
    "Microtops_Number"
)
SDA_HEADER = (
    "Date(dd:mm:yyyy),Time(hh:mm:ss),Julian_Day,Latitude,Longitude,Total_AOD_500nm(tau_a),"
    "Fine_Mode_AOD_500nm(tau_f),Coarse_Mode_AOD_500nm(tau_c),870nm_Input_AOD,"
    "500nm(int)_Input_AOD,Last_Processing_Date(dd:mm:yyyy),AERONET_Number,Microtops_Number"
)
LEVELS = {
    "10": "LEVEL 1.0 Maritime Aerosol Network (MAN) Measurements:  These data are not screened",
    "15": "LEVEL 1.5 Maritime Aerosol Network (MAN) Measurements:  These data are screened",
    "20": "LEVEL 2.0 Maritime Aerosol Network (MAN) Measurements:  Quality assured",
}


def aod_file(cruise, level, rows, interpolated=True):
    """An AOD all-points file: ``rows`` of (dd:mm:yyyy, hh:mm:ss, lat, lon, aod500)."""
    suffix = ",** interpolated 500nm channel **" if interpolated else ""
    lines = [
        f"Version 3; {LEVELS[level]}",
        f"{cruise},All Points{suffix}",
        "Due to the research and development phase characterizing AERONET-MAN; use of data "
        "requires offering co-authorship to Principal Investigators.",
        "PI=Jane Doe,Email=jane.doe@example.org",
        AOD_HEADER.format(int="(int)" if interpolated else ""),
    ]
    for date, clock, lat, lon, aod in rows:
        lines.append(
            f"{date},{clock},1.092371,{lat:.6f},{lon:.6f},-999.000000,0.812514,0.706527,"
            f"{aod:.6f},0.540220,0.450450,-999.000000,-999.000000,2.816806,0.659338,"
            "21:06:2019,679,15629"
        )
    return "\n".join(lines) + "\n"


def sda_file(cruise, level, rows):
    lines = [
        f"Version 3; LEVEL {level[0]}.{level[1]} SDA Retrievals for Maritime Aerosol Network",
        f"{cruise},All Points,** interpolated 500nm channel **",
        "Due to the research and development phase characterizing AERONET-MAN; use of data "
        "requires offering co-authorship to Principal Investigators.",
        "PI=Jane Doe,Email=jane.doe@example.org",
        SDA_HEADER,
    ]
    for date, clock, lat, lon, aod in rows:
        lines.append(
            f"{date},{clock},259.433704,{lat:.6f},{lon:.6f},{aod:.6f},0.305627,0.350732,"
            "0.450450,-999.,21:06:2019,679,15629"
        )
    return "\n".join(lines) + "\n"


def tarball(path, members):
    """Write ``{member name: text}`` as a gzipped tarball at ``path``."""
    with tarfile.open(path, "w:gz") as archive:
        for name, text in {"data_usage_policy.txt": "Notice to users", **members}.items():
            data = text.encode("latin-1")
            info = tarfile.TarInfo(name)
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
    return path


RED_SEA = [
    ("16:09:2011", "10:24:32", 21.07, 38.153, 0.656359),
    ("16:09:2011", "11:29:42", 20.87, 38.201, 0.57803),
    ("17:09:2011", "09:17:16", 17.63, 40.427, 0.475193),
]
ATLANTIC = [("02:03:2012", "14:00:00", -10.5, -25.25, 0.12)]


@pytest.fixture
def first_tarball(tmp_path):
    return tarball(
        tmp_path / "first.tar.gz",
        {
            "AOD/Aegaeo_11_0_all_points.lev15": aod_file("Aegaeo_11_0", "15", RED_SEA),
            "AOD/Aegaeo_11_0_all_points.lev20": aod_file("Aegaeo_11_0", "20", RED_SEA[:2]),
            "AOD/AEROSE_all_points.lev15": aod_file("AEROSE", "15", ATLANTIC, interpolated=False),
            "SDA/Aegaeo_11_0_all_points.ONEILL_15": sda_file("Aegaeo_11_0", "15", RED_SEA),
        },
    )


def test_groups_keep_products_averagings_and_levels_apart():
    assert len(GROUPS) == 14
    assert group_name("AOD", "all_points", "20") == "aod_level20"
    assert group_name("SDA", "series", "15") == "sda_series_level15"
    assert "aod_daily_level10" not in GROUPS


@pytest.mark.parametrize(
    "name, expected",
    [
        ("440_870nm_angstrom_exponent", "angstrom_exponent_440_870nm"),
        ("870nm_input_aerosol_optical_depth", "input_aerosol_optical_depth_870nm"),
        (
            "stdev_500nm_int_input_aerosol_optical_depth",
            "stdev_input_aerosol_optical_depth_500nm_int",
        ),
        ("2nd_order_regression_fit_error", "second_order_regression_fit_error"),
        ("water_vapor", "total_column_water_vapour"),
        ("aerosol_optical_depth_500nm", "aerosol_optical_depth_500nm"),
    ],
)
def test_names_never_start_with_a_digit(name, expected):
    assert man_name(name) == expected


def test_a_file_parses_into_rows_and_its_cruise():
    rows, attrs, cruise = parse_file(aod_file("Ak_Fedorov_19_1", "15", RED_SEA))
    assert cruise["cruise_id"] == "Ak_Fedorov_19_1"
    assert cruise["vessel"] == "Ak_Fedorov"
    assert cruise["interpolated_500nm"] == 1
    assert cruise["principal_investigators"].startswith("PI=Jane Doe")
    assert rows["microtops_number"].dtype == np.int32
    assert rows["aerosol_optical_depth_500nm_int"].tolist() == pytest.approx(
        [0.656359, 0.57803, 0.475193]
    )
    assert attrs["total_column_water_vapour"]["units"] == "kg m-2"
    assert rows["latitude"].tolist() == [21.07, 20.87, 17.63]


def test_a_refresh_fills_one_group_per_product_and_level(local_config, first_tarball):
    provider = AeronetMANProvider(source=first_tarball)
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    session = provider.get_icechunk_repo().readonly_session("main")
    level15 = xr.open_zarr(session.store, group="aod_level15", consolidated=False)
    level20 = xr.open_zarr(session.store, group="aod_level20", consolidated=False)
    sda = xr.open_zarr(session.store, group="sda_level15", consolidated=False)
    assert level15.sizes["observation"] == 4 and level15.sizes["cruise"] == 2
    assert level20.sizes["observation"] == 2
    assert sda.sizes["observation"] == 3
    # Ordered by time; each day one run of the day index.
    assert (np.diff(level15["time"].values.astype("int64")) >= 0).all()
    assert level15["day_count"].values.tolist() == [2, 1, 1]
    assert level15["day_start"].values.tolist() == [0, 2, 3]
    # The interpolated and measured 500 nm channels are kept apart.
    assert np.isnan(level15["aerosol_optical_depth_500nm"].values[:3]).all()
    assert level15["aerosol_optical_depth_500nm"].values[3] == pytest.approx(0.12)
    assert level15["interpolated_500nm"].values.tolist() == [1, 0]
    assert multidim.ledger(provider.get_icechunk_repo()) == {"2024-01-01"}
    assert multidim.ledger(provider.get_icechunk_repo(), "aod_level15") == {"2024-01-01"}


def test_running_a_refresh_again_is_a_no_op(local_config, first_tarball):
    provider = AeronetMANProvider(source=first_tarball)
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    assert not provider.run_partition(pd.Timestamp("2024-01-01"))
    # An older refresh than one already finished has nothing to add.
    assert provider.missing_timesteps(pd.DatetimeIndex(["2023-12-25", "2024-01-08"])) == [
        pd.Timestamp("2024-01-08")
    ]


def test_a_later_refresh_appends_only_what_is_new(local_config, first_tarball, tmp_path):
    AeronetMANProvider(source=first_tarball).run_partition(pd.Timestamp("2024-01-01"))
    revised = [(*RED_SEA[0][:4], 0.9)]  # a revised value of a stored row: not rewritten
    later = tarball(
        tmp_path / "later.tar.gz",
        {
            "AOD/Aegaeo_11_0_all_points.lev15": aod_file(
                "Aegaeo_11_0",
                "15",
                revised + RED_SEA[1:] + [("18:09:2011", "08:00:00", 15.0, 41.0, 0.4)],
            ),
            "AOD/Aegaeo_11_0_all_points.lev20": aod_file("Aegaeo_11_0", "20", RED_SEA),
            "AOD/AEROSE_all_points.lev15": aod_file("AEROSE", "15", ATLANTIC, interpolated=False),
            "AOD/Ronald_Brown_13_2_all_points.lev15": aod_file(
                "Ronald_Brown_13_2", "15", [("01:05:2013", "12:00:00", 30.0, -60.0, 0.2)]
            ),
            "SDA/Aegaeo_11_0_all_points.ONEILL_15": sda_file("Aegaeo_11_0", "15", RED_SEA),
        },
    )
    provider = AeronetMANProvider(source=later)
    assert provider.run_partition(pd.Timestamp("2024-01-08"))
    session = provider.get_icechunk_repo().readonly_session("main")
    level15 = xr.open_zarr(session.store, group="aod_level15", consolidated=False)
    assert level15.sizes["observation"] == 6
    assert level15["cruise_id"].values.tolist() == ["Aegaeo_11_0", "AEROSE", "Ronald_Brown_13_2"]
    assert level15["vessel"].values[2] == "Ronald_Brown"
    assert level15["aerosol_optical_depth_500nm_int"].values[0] == pytest.approx(0.656359)
    assert level15["day_start"].values.tolist() == [0, 2, 3, 4, 5]
    level20 = xr.open_zarr(session.store, group="aod_level20", consolidated=False)
    assert level20.sizes["observation"] == 3 and level20.sizes["cruise"] == 1
    # No new SDA rows: the group's ledger still records the refresh.
    assert "2024-01-08" in multidim.ledger(provider.get_icechunk_repo(), "sda_level15")


def test_open_reads_a_window_and_box_with_each_rows_cruise(local_config, first_tarball):
    provider = AeronetMANProvider(source=first_tarball)
    provider.run_partition(pd.Timestamp("2024-01-01"))
    repo = provider.get_icechunk_repo()
    out = open_aeronet_man("2011-09-16", "2011-09-17", product="aod_level15", repo=repo)
    assert out.sizes["observation"] == 2
    assert out["cruise_id"].values.tolist() == ["Aegaeo_11_0"] * 2
    boxed = open_aeronet_man(
        "2011-01-01", "2013-01-01", product="aod_level15", bbox=(-30, -20, 0, 0), repo=repo
    )
    assert boxed["cruise_id"].values.tolist() == ["AEROSE"]
    assert boxed["latitude"].values.tolist() == [-10.5]
    with pytest.raises(ValueError):
        open_aeronet_man("2011-01-01", "2012-01-01", product="aod_level99", repo=repo)


def test_a_day_still_to_come_has_nothing_to_fetch(local_config, first_tarball):
    provider = AeronetMANProvider(source=first_tarball)
    future = pd.Timestamp.now() + pd.Timedelta(3, "D")
    assert provider.fetch(future) == []
