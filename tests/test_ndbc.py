"""Offline tests for the NDBC stores: listings and files are served by a fake."""

from __future__ import annotations

import gzip

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from loguru import logger

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import ndbc
from planetary_datasets.providers.observations.ndbc import (
    ADCP,
    CWIND,
    DART,
    EMPTY_SOURCE,
    OCEAN,
    SPECTRAL_PARTS,
    STDMET,
    NDBCAdcpProvider,
    NDBCSpectralProvider,
    NDBCStdmetProvider,
    open_ndbc,
    parse_historical_name,
    parse_monthly_name,
    parse_station_metadata,
    parse_station_table,
    positions,
    read_text,
)

STDMET_1976 = """\
YY MM DD hh WD   WSPD GST  WVHT  DPD   APD  MWD  BAR    ATMP  WTMP  DEWP  VIS
76 06 01 18 226 07.9 99.0 99.00 99.00 99.00 999 1017.9  22.6  22.2 999.0 99.0
76 06 01 21  99 07.8 99.0 99.00 99.00 99.00 999 9999.0  22.8  22.3 999.0 99.0
76 06 02 00 999 99.0 99.0 99.00 99.00 99.00 999 9999.0 999.0 999.0 999.0 99.0
"""

STDMET_1999 = """\
YYYY MM DD hh WD   WSPD GST  WVHT  DPD   APD  MWD  BAR    ATMP  WTMP  DEWP  VIS
1999 01 01 00 240  9.7 12.2  2.46  9.09  5.69 999 1017.3  15.8  21.1 999.0 99.0
1999 01 01 01 243  7.9 10.0  2.34  5.88  5.89 999 1017.6  15.6  21.1 999.0 99.0
"""


def stdmet_text(rows) -> str:
    """A 2007+ stdmet file: ``rows`` of (time, wind speed, pressure)."""
    lines = [
        "#YY  MM DD hh mm WDIR WSPD GST  WVHT   DPD   APD MWD   PRES  ATMP  WTMP  DEWP  VIS  TIDE",
        "#yr  mo dy hr mn degT m/s  m/s     m   sec   sec degT   hPa  degC  degC  degC  nmi    ft",
    ]
    for stamp, wspd, pres in rows:
        t = pd.Timestamp(stamp)
        lines.append(
            f"{t:%Y %m %d %H %M} 272 {wspd:4.1f}  8.0 99.00 99.00 99.00 999 {pres:6.1f}  17.8"
            "  21.7  10.2 99.0 99.00 "
        )
    return "\n".join(lines) + "\n"


def test_two_digit_years_aliases_and_missing_codes():
    frame = read_text(STDMET_1976.encode(), STDMET)
    assert frame["time"].tolist() == [
        pd.Timestamp("1976-06-01 18:00"),
        pd.Timestamp("1976-06-01 21:00"),
    ]  # the all-missing row is dropped
    # 99 is a real wind direction; 999 is missing.
    assert frame["wind_direction"].tolist() == [226.0, 99.0]
    assert frame["sea_level_pressure"].tolist()[0] == pytest.approx(1017.9, abs=1e-4)
    assert np.isnan(frame["sea_level_pressure"].iloc[1])
    assert frame["wind_gust"].isna().all()
    assert frame["water_level"].isna().all()  # no TIDE column before 2000


def test_four_digit_years_without_minutes():
    frame = read_text(STDMET_1999.encode(), STDMET)
    assert frame["time"].iloc[1] == pd.Timestamp("1999-01-01 01:00")
    assert frame["wind_speed"].dtype == np.float32
    assert frame["wind_speed"].tolist() == [np.float32(9.7), np.float32(7.9)]


def test_units_line_and_realtime_mm():
    text = stdmet_text([("2024-01-01 00:00", 6.0, 1019.8)])
    text += (
        "2024 01 01 00 10  MM  5.3  7.7    MM    MM    MM  MM 1019.7    MM    MM    MM   MM    MM\n"
    )
    frame = read_text(text.encode(), STDMET)
    assert len(frame) == 2
    assert np.isnan(frame["wind_direction"].iloc[1])
    assert frame["wind_speed"].iloc[1] == np.float32(5.3)


def test_repeated_times_keep_the_first():
    text = stdmet_text([("2024-01-01 00:00", 6.0, 1019.8), ("2024-01-01 00:00", 7.0, 1019.0)])
    frame = read_text(text.encode(), STDMET)
    assert frame["wind_speed"].tolist() == [6.0]


def test_cwind_older_names():
    text = (
        "YY MM DD hh mm    DIR    SPD    GDR    GSP    GMN\n"
        "90  1 24 15  0    197   10.3    999   99.0     99\n"
        "90  1 24 16  0    194   11.0    200   14.1     35\n"
    )
    frame = read_text(text.encode(), CWIND)
    assert frame["time"].iloc[0] == pd.Timestamp("1990-01-24 15:00")
    assert frame["wind_speed"].tolist() == [np.float32(10.3), np.float32(11.0)]
    assert np.isnan(frame["gust_minute"].iloc[0]) and frame["gust_minute"].iloc[1] == 35


def test_ocean_rows_need_a_depth():
    text = (
        "#YY  MM DD hh mm   DEPTH  OTMP   COND   SAL   O2% O2PPM  CLCON  TURB    PH    EH\n"
        "#yr  mo dy hr mn       m  degC  mS/cm   psu     %   ppm   ug/l   FTU     -    mv\n"
        "2016 03 23 21 00     1.0  9.80 999.00  9.10 999.0 11.30   3.10     2 99.00 99.00\n"
        "2016 03 23 21 00    10.0  8.80 999.00  9.30 999.0 99.00 999.00    99 99.00 99.00\n"
        "2016 03 23 22 00   999.0  9.60 999.00  9.20 999.0 11.00   3.00     2 99.00 99.00\n"
    )
    frame = read_text(text.encode(), OCEAN)
    assert frame["depth"].tolist() == [1.0, 10.0]
    assert frame["water_temperature"].tolist() == [np.float32(9.8), np.float32(8.8)]
    assert np.isnan(frame["turbidity"].iloc[1])


def test_adcp_bins_become_rows():
    header = "YYYY MM DD hh mm " + " ".join(
        f"DEP{b:02d} DIR{b:02d} SPD{b:02d}" for b in range(1, 21)
    )
    text = (
        header + "\n"
        "2005 09 01 00 00     4    69   9.9     5    63   5.9     6   999 999.0\n"
        "2005 09 01 01 00     4    62  34.6\n"
    )
    frame = read_text(text.encode(), ADCP)
    assert frame[["bin", "depth"]].values.tolist() == [[1, 4], [2, 5], [1, 4]]
    assert frame["current_speed"].tolist() == [
        np.float32(9.9),
        np.float32(5.9),
        np.float32(34.6),
    ]


def test_adcp_header_much_wider_than_the_rows():
    """A 20-bin header over one-bin rows (adcp/44014a2007 and others on pbox).

    pandas' C parser failed with "Buffer overflow caught" on these.
    """
    header = "#YY  MM DD hh mm " + " ".join(
        f"DEP{b:02d} DIR{b:02d} SPD{b:02d}" for b in range(1, 21)
    )
    units = "#yr  mo dy hr mn" + "     m  degT  cm/s" * 20
    rows = [
        f"2007 03 {1 + i // 24:02d} {i % 24:02d} 00     4 {(i * 37) % 360:5d} {(i * 7) % 60:5.1f}"
        for i in range(300)
    ]
    frame = read_text("\n".join([header, units, *rows]).encode(), ADCP)
    assert len(frame) == 300 and set(frame["bin"]) == {1}
    assert frame["current_direction"].iloc[1] == 37
    assert frame["current_speed"].iloc[1] == np.float32(7.0)


def test_adcp_files_without_a_header():
    """2008 historical and some monthly ADCP files start with data, no header line.

    The first row was taken for names: "Duplicate names are not allowed" when two of its
    values were equal, or KeyError 'YY' otherwise.
    """
    text = (
        "2008 06 02 11 00     1.0     0   0.0     5.0     0   0.0\n"
        "2008 06 10 05 00     1.0    60  33.0     5.0    50  56.0     9.0    70  45.0\n"
        "2008 06 10 06 00     1.0    65  30.0\n"
    )
    frame = read_text(text.encode(), ADCP)
    assert frame["time"].iloc[0] == pd.Timestamp("2008-06-02 11:00")
    assert frame[["bin", "depth"]].values.tolist() == [
        [1, 1],
        [2, 5],
        [1, 1],
        [2, 5],
        [3, 9],
        [1, 1],
    ]
    assert frame["current_speed"].iloc[4] == np.float32(45.0)
    # Without a minute column: 4 + 3n fields.
    frame = read_text(b"2008 06 10 05     1.0    60  33.0     5.0    50  56.0\n", ADCP)
    assert frame["time"].tolist() == [pd.Timestamp("2008-06-10 05:00")] * 2


def test_other_files_without_a_header_are_skipped_with_a_warning():
    """historical/swdir2/46084i2020 has no header: its frequencies are unknown."""
    swdir2 = SPECTRAL_PARTS["swdir2"]
    headerless = b"2020 01 01 00 00     55    224    101\n"
    with pytest.raises(ndbc.MissingHeader):
        read_text(headerless, swdir2)
    messages = []
    handler = logger.add(lambda m: messages.append(str(m)), level="WARNING")
    try:
        frame = ndbc.read_station_files(swdir2, "46084", [headerless], ["46084i2020.txt"])
    finally:
        logger.remove(handler)
    assert frame.empty and "station_id" in frame
    assert any("46084i2020.txt" in m and "no header" in m for m in messages)
    # The station's other file of the period is still read.
    good = SWDEN.encode()
    frame = ndbc.read_station_files(
        SPECTRAL_PARTS["swden"], "46084", [headerless, good], ["a", "b"]
    )
    assert len(frame) == len(read_text(good, SPECTRAL_PARTS["swden"]))


def test_dart_keeps_measurement_type_and_drops_missing_heights():
    text = (
        "#YY  MM DD hh mm ss T   HEIGHT\n"
        "#yr  mo dy hr mn  s -        m\n"
        "2011 01 01 00 00 00 1 9999.000\n"
        "2011 01 01 00 15 00 1 5526.917\n"
        "2011 01 01 00 15 15 3 5526.920\n"
    )
    frame = read_text(text.encode(), DART)
    assert frame["time"].tolist() == [
        pd.Timestamp("2011-01-01 00:15"),
        pd.Timestamp("2011-01-01 00:15:15"),
    ]
    assert frame["measurement_type"].tolist() == [1, 3]
    assert frame["measurement_type"].dtype == np.int8
    # float32 keeps the published millimetres.
    assert round(float(frame["water_column_height"].iloc[0]), 3) == 5526.917


SWDEN = (
    "#YY  MM DD hh mm  .0200  .0325  .0375\n"
    "2024 01 01 00 10   0.00   0.15 999.00\n"
    "2024 01 01 00 40   0.01   0.16   0.20\n"
)
SWDIR = "#YY  MM DD hh mm  .0200  .0325  .0375\n2024 01 01 00 10    343    313    999\n"


def test_spectral_columns_become_frequencies():
    frame = read_text(SWDEN.encode(), SPECTRAL_PARTS["swden"])
    assert frame["frequency"].tolist() == pytest.approx([0.02, 0.0325, 0.02, 0.0325, 0.0375])
    assert len(frame) == 5  # the 999.00 density is dropped


def test_historical_and_monthly_names():
    assert parse_historical_name(STDMET, "41002h2024.txt.gz") == ("41002", 2024)
    assert parse_historical_name(STDMET, "ohbc1h2010.txt.gz") == ("OHBC1", 2010)
    assert parse_historical_name(SPECTRAL_PARTS["swden"], "51028wb2004.txt.gz") == (
        "51028",
        2004,
    )
    assert parse_historical_name(STDMET, "41002o2024.txt.gz") is None
    assert parse_monthly_name("4100212026.txt.gz", 2026, 1) == "41002"
    assert parse_monthly_name("41066b2024.txt.gz", 2024, 11) == "41066"
    assert parse_monthly_name("4100212026.txt.gz", 2026, 2) is None
    assert parse_monthly_name("41002.txt", 2026, 10) is None


METADATA = b"""<?xml version="1.0" encoding="UTF-8"?>
<stations created="2026-12-04T06:00:01Z">
 <station id="41002" name="SOUTH HATTERAS" owner="NDBC" pgm="NDBC Meteorological/Ocean"
   type="buoy">
  <history start="2024-01-15" stop="" lat="31.759" lng="-74.936" elev="0" met="y" hull=""
    anemom_height="4.1"/>
  <history start="2020-01-01" stop="2024-01-15" lat="31.743" lng="-74.955" elev="0" met="y"
    hull="" anemom_height="5.0"/>
 </station>
 <station id="sbio1" name="South Bass Island" owner="NDBC" pgm="NDBC" type="fixed">
  <history start="2000-01-01" stop="" lat="41.63" lng="-82.84" elev="177" met="y" hull=""
    anemom_height="10"/>
 </station>
</stations>
"""

STATION_TABLE = b"""\
# STATION_ID | OWNER | TTYPE | HULL | NAME | PAYLOAD | LOCATION | TIMEZONE | FORECAST | NOTE
#
41002|NDBC|Buoy||Somewhere else||1.000 N 1.000 W (x)|E| |
41006|NDBC|Buoy||OLD BUOY||29.300 N 77.400 W (29&#176;18'0" N 77&#176;24'0" W)|E| |
"""


def test_station_metadata_and_positions():
    stations, deploy = parse_station_metadata(METADATA)
    assert stations["station_id"].tolist() == ["41002", "SBIO1"]
    assert stations["anemometer_height"].tolist() == [4.1, 10.0]
    times = pd.DatetimeIndex(
        ["2019-06-01", "2024-01-14 23:00", "2024-01-15 00:10", "2024-02-01", "2024-02-01"]
    ).to_numpy()
    ids = np.array(["41002", "41002", "41002", "SBIO1", "ZZZZZ"])
    lat, lon = positions(ids, times, deploy)
    assert lat[:4].tolist() == [31.743, 31.743, 31.759, 41.63]
    assert np.isnan(lat[4]) and lon[3] == -82.84


def test_station_table_fills_stations_the_metadata_lacks():
    stations, deploy = ndbc.combine_metadata(
        parse_station_metadata(METADATA), parse_station_table(STATION_TABLE)
    )
    assert stations["station_id"].tolist() == ["41002", "SBIO1", "41006"]
    lat, lon = positions(np.array(["41006", "41002"]), np.array(
        ["1990-01-01", "2024-03-01"], dtype="datetime64[ns]"), deploy)  # fmt: skip
    assert lat.tolist() == [29.3, 31.759] and lon[0] == -77.4


def listing(names) -> bytes:
    rows = "".join(f'<tr><td><a href="{n}">{n}</a></td></tr>' for n in names)
    return f'<html><a href="?C=N;O=D">Name</a><a href="/data/">Parent</a>{rows}</html>'.encode()


@pytest.fixture
def server(monkeypatch):
    """A fake www.ndbc.noaa.gov: stdmet 2023-2024 yearly, 2026 January monthly."""
    base = ndbc.BASE_URL
    station_41002 = stdmet_text(
        [
            ("2024-01-14 23:00", 6.0, 1019.8),
            ("2024-01-15 01:00", 6.5, 1019.0),
            ("2024-02-01 00:00", 7.0, 1018.0),
        ]
    )
    # A second file for the year, with one time of its own and one repeated.
    station_41002b = stdmet_text([("2024-01-20 00:00", 8.0, 1010.0), ("2024-01-15 01:00", 1, 1)])
    station_sbio1 = stdmet_text([("2024-01-14 22:00", 3.0, 1021.0), ("2023-12-31 23:00", 9, 9)])
    files = {
        f"{base}/historical/stdmet/": listing(
            ["41002h2024.txt.gz", "41002hb2024.txt.gz", "sbio1h2024.txt.gz", "41002h2023.txt.gz"]
        ),
        f"{base}/historical/stdmet/41002h2024.txt.gz": gzip.compress(station_41002.encode()),
        f"{base}/historical/stdmet/41002hb2024.txt.gz": gzip.compress(station_41002b.encode()),
        f"{base}/historical/stdmet/sbio1h2024.txt.gz": gzip.compress(station_sbio1.encode()),
        f"{base}/historical/stdmet/41002h2023.txt.gz": gzip.compress(
            stdmet_text([("2023-03-01", 1.0, 1000.0)]).encode()
        ),
        f"{base}/stdmet/Jan/": listing(["4100212026.txt.gz", "4100212025.txt.gz"]),
        f"{base}/stdmet/Jan/4100212026.txt.gz": gzip.compress(
            stdmet_text([("2026-01-05", 5.0, 1015.0)]).encode()
        ),
        f"{base}/stdmet/Feb/": listing(["41002.txt"]),
        ndbc.METADATA_URL: METADATA,
        ndbc.STATION_TABLE_URL: STATION_TABLE,
    }
    requested = []

    def fake_get(url):
        requested.append(url)
        return files.get(url)

    monkeypatch.setattr(ndbc, "_get", fake_get)
    monkeypatch.setattr(ndbc, "_CACHE", {})
    return requested


def test_a_month_is_read_from_the_year_cache(local_config, server):
    provider = NDBCStdmetProvider()
    assert provider.name == "ndbc_stdmet"
    assert provider.store_prefix == "bkr/obs/ndbc_stdmet.icechunk"
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    assert not provider.run_partition(pd.Timestamp("2024-01-01"))
    assert provider.run_partition(pd.Timestamp("2024-02-01"))
    # The year's files were downloaded once for both months.
    assert server.count(f"{ndbc.BASE_URL}/historical/stdmet/41002h2024.txt.gz") == 1

    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2024-01", "2024-02"}
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store.sizes == {"observation": 5, "station": 2, "day": 4}
    assert store["station_id"].values.tolist() == ["SBIO1", "41002"]
    assert store["time"].values.tolist() == [
        pd.Timestamp(t).value
        for t in [
            "2024-01-14 22:00",
            "2024-01-14 23:00",
            "2024-01-15 01:00",
            "2024-01-20 00:00",
            "2024-02-01 00:00",
        ]
    ]
    # The repeated time keeps the first file's value; 2023's row in 2024's file is not
    # written.
    assert store["wind_speed"].values.tolist() == [3.0, 6.0, 6.5, 8.0, 7.0]
    # Positions follow the deployment that covered each day.
    assert store["latitude"].values.tolist() == [41.63, 31.743, 31.759, 31.759, 31.759]
    assert store["day_start"].values.tolist() == [0, 2, 3, 4]
    assert store["day_count"].values.tolist() == [2, 1, 1, 1]
    assert store["wind_speed"].attrs["units"] == "m s-1"
    assert "public domain" in store.attrs["license"].lower()


def test_a_year_without_files_is_empty_and_later_months_wait(local_config, server):
    provider = NDBCStdmetProvider()
    assert provider.fetch(pd.Timestamp("2022-05-01")) == [f"stdmet={EMPTY_SOURCE}"]
    # 2026 is after the last published year: February has only its in-progress file.
    assert provider.fetch(pd.Timestamp("2026-02-01")) == []
    assert not provider.run_partition(pd.Timestamp("2022-05-01"))
    assert multidim.ledger(provider.get_icechunk_repo()) == set()
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    assert not provider.run_partition(pd.Timestamp("2022-05-01"))
    assert "2022-05" in multidim.ledger(provider.get_icechunk_repo())


def test_a_month_after_the_last_year_is_read_from_its_monthly_files(local_config, server):
    provider = NDBCStdmetProvider()
    assert provider.run_partition(pd.Timestamp("2026-01-01"))
    out = open_ndbc("stdmet", "2026-01-01", "2026-02-01")
    assert out["station_id"].values.tolist() == ["41002"]
    assert out["wind_speed"].values.tolist() == [5.0]


def test_open_ndbc_selects_by_time_box_and_station(local_config, server):
    provider = NDBCStdmetProvider()
    provider.run_partition(pd.Timestamp("2024-01-01"))
    provider.run_partition(pd.Timestamp("2024-02-01"))
    out = open_ndbc("stdmet", "2024-01-14 23:00", "2024-01-31")
    assert out["wind_speed"].values.tolist() == [6.0, 6.5, 8.0]
    assert out["name"].values.tolist()[0] == "SOUTH HATTERAS"
    out = open_ndbc("stdmet", "2024-01-01", "2024-03-01", bbox=(-90, 40, -80, 45))
    assert out["station_id"].values.tolist() == ["SBIO1"]
    out = open_ndbc("stdmet", "2024-01-01", "2024-03-01", stations="41002")
    assert out.sizes["observation"] == 4


def test_spectral_files_are_merged(local_config, monkeypatch):
    base = ndbc.BASE_URL
    files = {ndbc.METADATA_URL: METADATA, ndbc.STATION_TABLE_URL: STATION_TABLE}
    for name, component in SPECTRAL_PARTS.items():
        letter = component.letter
        files[f"{base}/historical/{name}/"] = listing([f"41002{letter}2024.txt.gz"])
        text = {"swden": SWDEN, "swdir": SWDIR}.get(name, SWDIR.replace("343", " 55"))
        files[f"{base}/historical/{name}/41002{letter}2024.txt.gz"] = gzip.compress(text.encode())
    monkeypatch.setattr(ndbc, "_get", files.get)
    monkeypatch.setattr(ndbc, "_CACHE", {})
    provider = NDBCSpectralProvider()
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    out = open_ndbc("spectral", "2024-01-01", "2024-02-01")
    frame = out[["time", "frequency", "spectral_density", "mean_wave_direction", "r1"]]
    frame = frame.to_dataframe().reset_index(drop=True)
    assert len(frame) == 5  # the union of both files' (time, frequency) rows
    first = frame.iloc[0]
    assert first["frequency"] == np.float32(0.02)
    assert first["spectral_density"] == 0 and first["mean_wave_direction"] == 343
    assert first["r1"] == 55
    # 00:10 at .0375 is missing in both files, so it has no row; 00:40 has no directions.
    late = frame[frame["time"] == pd.Timestamp("2024-01-01 00:40")]
    assert late["mean_wave_direction"].isna().all() and len(late) == 3


def test_adcp_provider_writes_bins(local_config, monkeypatch):
    base = ndbc.BASE_URL
    header = "YYYY MM DD hh mm " + " ".join(
        f"DEP{b:02d} DIR{b:02d} SPD{b:02d}" for b in range(1, 21)
    )
    text = header + "\n2005 09 01 00 00     4    69   9.9     5    63   5.9\n"
    files = {
        ndbc.METADATA_URL: METADATA,
        ndbc.STATION_TABLE_URL: STATION_TABLE,
        f"{base}/historical/adcp/": listing(["41002a2005.txt.gz"]),
        f"{base}/historical/adcp/41002a2005.txt.gz": gzip.compress(text.encode()),
    }
    monkeypatch.setattr(ndbc, "_get", files.get)
    monkeypatch.setattr(ndbc, "_CACHE", {})
    assert NDBCAdcpProvider().run_partition(pd.Timestamp("2005-09-01"))
    out = open_ndbc("adcp", "2005-09-01", "2005-10-01")
    assert out["bin"].values.tolist() == [1, 2]
    assert out["depth"].values.tolist() == [4, 5]


def test_a_later_station_with_a_longer_id_is_appended(local_config, server, monkeypatch):
    base = ndbc.BASE_URL
    served = ndbc._get
    extra = {
        f"{base}/historical/stdmet/": listing(["41002h2024.txt.gz", "1801583h2024.txt.gz"]),
        f"{base}/historical/stdmet/1801583h2024.txt.gz": gzip.compress(
            stdmet_text([("2024-02-02 00:00", 2.0, 1012.0)]).encode()
        ),
    }
    monkeypatch.setattr(ndbc, "_get", lambda url: extra.get(url) or served(url))
    provider = NDBCStdmetProvider()
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    assert provider.run_partition(pd.Timestamp("2024-02-01"))
    out = open_ndbc("stdmet", "2024-02-01", "2024-03-01")
    assert out["station_id"].values.tolist() == ["41002", "1801583"]
    # Listed in neither metadata source: kept, without a position.
    assert np.isnan(out["latitude"].values[1])


def test_a_year_cache_is_removed_once_every_month_is_written(local_config, server):
    provider = NDBCStdmetProvider()
    cache = provider.cache_path(STDMET, 2024)
    for month in pd.date_range("2024-01-01", "2024-11-01", freq="MS"):
        provider.run_partition(month)
    assert cache.exists()
    provider.run_partition(pd.Timestamp("2024-12-01"))
    assert not cache.exists()
    assert len(multidim.ledger(provider.get_icechunk_repo())) == 12


def test_every_kind_has_a_provider_and_first_month():
    assert set(ndbc.PROVIDERS) == set(ndbc.KINDS) == set(ndbc.FIRST_MONTH)
    for kind, cls in ndbc.PROVIDERS.items():
        assert cls.kind == kind and cls.store_prefix == f"bkr/obs/ndbc_{kind}.icechunk"


def test_spectral_continuation_has_its_own_store():
    cls = ndbc.NDBCSpectral2021Provider
    assert cls.kind == "spectral" and cls.name == "ndbc_spectral_2021"
    assert cls.store_prefix == "bkr/obs/ndbc_spectral_2021.icechunk"
    assert cls.store_prefix != ndbc.NDBCSpectralProvider.store_prefix
    assert ndbc.NDBCSpectralProvider.name == "ndbc_spectral"
    assert ndbc.SPECTRAL_CONTINUATION_START == "2021-01-01"


def test_spectral_continuation_writes_its_own_store(local_config, monkeypatch):
    base = ndbc.BASE_URL
    files = {ndbc.METADATA_URL: METADATA, ndbc.STATION_TABLE_URL: STATION_TABLE}
    for name, component in SPECTRAL_PARTS.items():
        letter = component.letter
        files[f"{base}/historical/{name}/"] = listing([f"41002{letter}2024.txt.gz"])
        text = {"swden": SWDEN, "swdir": SWDIR}.get(name, SWDIR.replace("343", " 55"))
        files[f"{base}/historical/{name}/41002{letter}2024.txt.gz"] = gzip.compress(text.encode())
    monkeypatch.setattr(ndbc, "_get", files.get)
    monkeypatch.setattr(ndbc, "_CACHE", {})
    provider = ndbc.NDBCSpectral2021Provider()
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    out = open_ndbc("spectral", "2024-01-01", "2024-02-01", repo=provider.get_icechunk_repo())
    assert out.sizes["observation"] == 5
