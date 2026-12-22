"""Offline tests for the NHC aircraft reconnaissance decoders and providers."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.observations import nhc_recon as nr

SALT = b"test-salt"

HDOB = """
URNT15 KBIX 052343
AF309 WXWXA 240305223949309    HDOB 07 20240305
235930 2811N 09145W 3759 07877 0257 -282 //// 277061 061 /// /// 05
000000 2810N 09147W 7093 03047 9333 +192 +134 133083 089 080 999 00
000030 2809N 09150W 9999 ///// //// //// //// 999999 999 999 999 00
$$
;
"""

VDM = """
URNT12 KNHC 200544
VORTEX DATA MESSAGE   AL012024
A. 20/04:56:10Z
B. 21.89 deg N 095.84 deg W
C. 850 mb 1393 m
D. 995 mb
E. 210 deg 19 kt
F. NA
G. NA
H. 51 kt
I. 171 deg 15 nm 04:46:00Z
J. 189 deg 56 kt
K. 114 deg 8 nm 04:53:30Z
L. 37 kt
M. 350 deg 7 nm 05:00:30Z
N. 176 deg 55 kt
O. 039 deg 40 nm 05:09:00Z
P. 18 C / 1525 m
Q. 19 C / 1522 m
R. 12 C / NA
S. 12345 / 8
T. 0.02 / 5 nm
U. AF306 0501A NAMED    OB 15
"""

DROP = """
UZNT13 KBIX 070003
XXAA  57004 99275 70897 08179 99011 21836 03513 00093 21029 04012
92765 18458 35009 85484 14671 33005 70093 06498 30513 50577 08766
28548 40747 189// 29562 88999 66383 29566 406//
31313 09608 82353
61616 AF309 WXWXA 240306224928309    OB 03
62626 MBL WND 04010 =
XXBB  57008 99275 70897 08179 00011 21836 11975 18812 22964 20063
21212 00011 03513 11970 04510
31313 09608 82353
61616 AF309 WXWXA 240306224928309    OB 03
"""


def test_hdob_decodes_units_and_midnight_roll():
    rows = nr.decode_hdob(HDOB, SALT)
    assert len(rows) == 3
    high, low, bad = rows
    assert high["time"] == pd.Timestamp("2024-03-05 23:59:30")
    assert low["time"] == pd.Timestamp("2024-03-06 00:00:00")
    assert high["static_pressure"] == pytest.approx(37590.0)
    assert high["d_value"] == 257 and np.isnan(high["extrapolated_surface_pressure"])
    assert high["air_temperature"] == pytest.approx(273.15 - 28.2)
    assert np.isnan(high["dew_point"])
    assert low["extrapolated_surface_pressure"] == pytest.approx(93330.0)
    assert low["wind_direction"] == 133 and low["wind_speed"] == pytest.approx(83 * nr.KNOT)
    assert low["sfmr_surface_wind_peak_10s"] == pytest.approx(80 * nr.KNOT)
    assert np.isnan(low["sfmr_rain_rate"])
    assert high["meteorological_qc"] == 5
    assert np.isnan(bad["wind_speed"])
    assert np.isnan(
        nr.decode_hdob(HDOB.replace("2809N 09150W", "0000N 00000W"), SALT)[2]["latitude"]
    )


def test_hdob_hashes_identifiers():
    row = nr.decode_hdob(HDOB, SALT)[0]
    assert "AF309" not in str(row.values()) and "WXWXA" not in str(row.values())
    assert row["aircraft_hash"] and row["aircraft_hash"] != row["mission_hash"]
    assert row["aircraft_hash"] == nr.decode_hdob(HDOB, SALT)[1]["aircraft_hash"]
    assert row["aircraft_hash"] != nr.decode_hdob(HDOB, b"other")[0]["aircraft_hash"]


def test_vdm_decodes_current_layout():
    (row,) = nr.decode_vdm(VDM, pd.Timestamp("2024-06-20 05:44"), SALT)
    assert row["time"] == pd.Timestamp("2024-06-20 04:56:10")
    assert (row["latitude"], row["longitude"]) == (21.89, -95.84)
    assert row["minimum_sea_level_pressure"] == pytest.approx(99500.0)
    assert row["minimum_height"] == 1393
    assert row["dropsonde_surface_wind_speed"] == pytest.approx(19 * nr.KNOT)
    assert row["max_inbound_flight_level_wind"] == pytest.approx(56 * nr.KNOT)
    assert row["max_inbound_flight_level_bearing"] == 114
    assert row["max_inbound_flight_level_range"] == pytest.approx(8 * nr.NM)
    assert row["storm_id"] == "AL012024"
    assert row["format_2018"] and "AF306" not in str(row.values())


OLD_VDM = """
000
URNT12 KBIX 100047
VORTEX DATA MESSAGE   AL012015
A. 09/23:51:10Z
B. 33 deg 01 min N
  078 deg 13 min W
C. 850 mb 1412 m
D. 47 kt
E. 218 deg 32 nm
F. 314 deg 46 kt
G. 219 deg 33 nm
H. 1001 mb
I. 12 C / 1524 m
J. 16 C / 1525 m
K. NA / NA
L. NA
M. NA
N. 12345 / 8
O. 0.02 / 5 nm
P. AF308 0601A ANA                OB 04
CNTR DROPSONDE SFC WIND 330 / 06 KT
;
"""


def test_vdm_pre_2018_layout():
    (row,) = nr.decode_vdm(OLD_VDM, pd.Timestamp("2015-05-10 00:47"), SALT)
    assert row["time"] == pd.Timestamp("2015-05-09 23:51:10")
    assert row["latitude"] == pytest.approx(33 + 1 / 60) and row["longitude"] == pytest.approx(
        -(78 + 13 / 60)
    )
    assert row["minimum_sea_level_pressure"] == pytest.approx(100100.0)
    assert not row["format_2018"] and row["dropsonde_surface_wind_speed"] == pytest.approx(
        6 * nr.KNOT
    )
    assert row["flight_level_temperature_inside_eye"] == pytest.approx(273.15 + 16)
    assert row["aircraft_hash"] and "AF308" not in str(row.values())


def test_vdm_month_boundary():
    text = VDM.replace("20/04:56:10Z", "30/23:56:10Z")
    (row,) = nr.decode_vdm(text, pd.Timestamp("2024-07-01 00:04"), SALT)
    assert row["time"] == pd.Timestamp("2024-06-30 23:56:10")


def test_dropsonde_levels():
    rows = nr.decode_dropsondes(DROP, pd.Timestamp("2024-03-07 00:03"), SALT)
    kinds = [r["level_type"] for r in rows]
    assert kinds.count("surface") == 1 and kinds.count("standard") == 6
    assert kinds.count("significant_temperature") == 3 and kinds.count("significant_wind") == 2
    surface = rows[0]
    assert surface["time"] == pd.Timestamp("2024-03-06 23:53")  # launch before the 00 UTC hour
    assert (surface["latitude"], surface["longitude"]) == (27.5, -89.7)
    assert surface["pressure"] == pytest.approx(101100.0)
    assert surface["temperature"] == pytest.approx(273.15 + 21.8)
    assert surface["wind_direction"] == 35 and surface["wind_speed"] == pytest.approx(13 * nr.KNOT)
    std = {r["pressure"] / 100: r for r in rows if r["level_type"] == "standard"}
    assert std[1000]["height"] == 93 and std[850]["height"] == 1484
    assert std[700]["height"] == 3093 and std[500]["height"] == 5770
    assert std[500]["temperature"] == pytest.approx(273.15 - 8.7)
    assert std[500]["dew_point"] == pytest.approx(273.15 - 8.7 - 16)
    assert std[400]["wind_direction"] == 295 and std[400]["wind_speed"] == pytest.approx(
        62 * nr.KNOT
    )
    assert np.isnan(std[400]["dew_point"])
    assert len({r["sonde_id"] for r in rows}) == 1
    assert all("AF309" not in str(r.values()) for r in rows)


def test_temperature_sign_and_depression():
    t, td = nr._temp("08766")
    assert t == pytest.approx(273.15 - 8.7) and td == pytest.approx(t - 16)
    t, td = nr._temp("14605")
    assert t == pytest.approx(273.15 + 14.6) and td == pytest.approx(t - 0.5)


@pytest.mark.parametrize(
    "cls,decode_name",
    [(nr.HDOBProvider, "hdob"), (nr.VDMProvider, "vdm"), (nr.DropsondeProvider, "drop")],
)
def test_provider_roundtrip(local_config, tmp_path, monkeypatch, cls, decode_name):
    from planetary_datasets import config as config_module

    monkeypatch.setenv("AIRCRAFT_ID_SALT", "unit-test")
    config_module.reset_config_cache()

    text, stamp = {
        "hdob": (HDOB, "202403060003"),
        "vdm": (VDM, "202403060544"),
        "drop": (DROP, "202403070003"),
    }[decode_name]
    path = tmp_path / f"X-KNHC.{stamp}.txt"
    path.write_text(text)
    provider = cls()
    when = pd.Timestamp(f"{stamp[:6]}01")
    ds = provider.process([str(path)], when)
    assert ds.sizes["time"] > 0 and ds.attrs["license"].startswith("Public domain")
    assert ds["time"].to_numpy().dtype.kind == "M"


def test_dropsonde_garbled_header_is_skipped():
    garbled = DROP.replace("99275 70897", "99/// 70897")
    assert nr.decode_dropsondes(garbled, pd.Timestamp("2024-03-07 00:03"), SALT) == []


def test_hdob_lone_zero_latitude_is_blanked():
    text = HDOB.replace("2809N 09150W", "0000N 09150W")
    assert np.isnan(nr.decode_hdob(text, SALT)[2]["latitude"])
    near = HDOB.replace("2810N 09147W", "0000N 09147W")  # keeps a neighbour-consistent fix
    assert np.isnan(nr.decode_hdob(near, SALT)[1]["latitude"])


def test_vdm_placeholder_message_is_skipped():
    text = VDM.replace("21.89 deg N 095.84 deg W", "0.00 deg N 0.00 deg W")
    assert nr.decode_vdm(text, pd.Timestamp("2024-06-20 05:44"), SALT) == []


def test_process_clips_garbled_header_to_the_month(tmp_path, local_config, monkeypatch):
    from planetary_datasets import config as config_module

    monkeypatch.setenv("AIRCRAFT_ID_SALT", "unit-test")
    config_module.reset_config_cache()
    garbled = HDOB.replace("20240305", "18991230") + HDOB.replace("235930", "225930")
    path = tmp_path / "X-KNHC.202403060003.txt"
    path.write_text(garbled)
    ds = nr.HDOBProvider().process([str(path)], pd.Timestamp("2024-03-01"))
    times = pd.DatetimeIndex(ds["time"].values)
    assert times.min() >= pd.Timestamp("2024-03-01") and times.max() < pd.Timestamp("2024-04-01")
    assert ds.sizes["time"] == 3


def test_reader_filters_bad_times_and_zero_positions():
    times = pd.to_datetime(["1899-12-30", "2001-01-01", "2024-06-02", "2024-06-01", "2024-06-03"])
    ds = xr.Dataset(
        {
            "latitude": ("time", [10.0, 10.0, 0.0, 20.0, 0.0]),
            "longitude": ("time", [-50.0, -50.0, -60.0, -0.0, 0.0]),
        },
        coords={"time": times.values.astype("datetime64[ns]")},
    )
    out = nr.filter_nhc_recon(ds, "hdob")
    assert list(out["time"].values.astype("datetime64[D]").astype(str)) == [
        "2024-06-01",
        "2024-06-02",
    ]
    assert out["longitude"].isnull().values.tolist() == [True, False]
    assert out["latitude"].isnull().values.tolist() == [False, True]


def _process(tmp_path, monkeypatch, month, files):
    from planetary_datasets import config as config_module

    monkeypatch.setenv("AIRCRAFT_ID_SALT", "unit-test")
    config_module.reset_config_cache()
    paths = []
    for stamp, body in files.items():
        path = tmp_path / f"AHONT1-{'KNHC' if len(paths) == 0 else 'KBIX'}.{stamp}.txt"
        path.write_text(body)
        paths.append(str(path))
    return nr.HDOBProvider().process(paths, pd.Timestamp(month))


BOUNDARY = HDOB.replace("20240305", "20240331")


def test_boundary_observation_lands_in_exactly_one_partition(tmp_path, local_config, monkeypatch):
    files = {"202404010003": BOUNDARY}
    march = _process(tmp_path, monkeypatch, "2024-03-01", files)
    april = _process(tmp_path, monkeypatch, "2024-04-01", files)
    assert pd.DatetimeIndex(march["time"].values).tolist() == [pd.Timestamp("2024-03-31 23:59:30")]
    assert pd.DatetimeIndex(april["time"].values).tolist() == [
        pd.Timestamp("2024-04-01 00:00:00"),
        pd.Timestamp("2024-04-01 00:00:30"),
    ]


def test_duplicate_message_from_backup_centre_is_not_double_counted(
    tmp_path, local_config, monkeypatch
):
    files = {"202404010003": BOUNDARY, "202404010004": BOUNDARY}
    april = _process(tmp_path, monkeypatch, "2024-04-01", files)
    assert april.sizes["time"] == 2


def test_fetch_window_spans_month_and_year_edges(monkeypatch):
    listing = {
        2023: 'href="AHONT1-KNHC.202312312330.txt" href="AHONT1-KNHC.202312312230.txt"',
        2024: 'href="AHONT1-KNHC.202401010030.txt" href="AHONT1-KNHC.202401310030.txt"'
        ' href="AHONT1-KNHC.202402010030.txt" href="AHONT1-KNHC.202402010130.txt"',
    }

    class Response:
        def __init__(self, text):
            self.status_code, self.text = 200, text

        def raise_for_status(self):
            pass

    monkeypatch.setattr(nr, "_get", lambda url: Response(listing[int(url.split("/")[-3])]))
    jan = nr.list_window(
        "AHONT1", pd.Timestamp("2023-12-31 23:00"), pd.Timestamp("2024-02-01 01:00")
    )
    assert [n.split(".")[1] for _, n in jan] == [
        "202312312330", "202401010030", "202401310030", "202402010030",
    ]  # fmt: skip
    assert jan[0][0] == 2023 and jan[1][0] == 2024
