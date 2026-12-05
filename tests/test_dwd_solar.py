"""Offline tests for the DWD 10-minute solar store: opendata.dwd.de is faked."""

from __future__ import annotations

import io
import pathlib
import zipfile

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import dwd_solar
from planetary_datasets.providers.observations.dwd_solar import (
    BASE_URL,
    EMPTY_SOURCE,
    NOW,
    RECENT,
    STATIONS_URL,
    DWDSolarProvider,
    open_dwd_solar,
    parse_historical_listing,
    parse_latest_listing,
    parse_product,
    parse_station_table,
    settled,
)

#: "now" in these tests: yesterday (2026-12-03) has settled, recent/ has not caught up.
NOW_TIME = pd.Timestamp("2026-12-04T08:00")

STATIONS = (
    "Stations_id von_datum bis_datum Stationshoehe geoBreite geoLaenge Stationsname "
    "Bundesland Abgabe\n"
    "----------- --------- --------- ------------- --------- --------- "
    "----------------------------------------- ---------- ------\n"
    "00003 19930428 20120403            202     50.7827    6.0941 Aachen"
    "                                   Nordrhein-Westfalen                      Frei   \n"
    "00183 19911101 20261204             42     54.6791   13.4344 Arkona"
    "                                   Mecklenburg-Vorpommern                   Frei   \n"
    "00232 19961107 20261204            462     48.4253   10.9417 Gro\xdfenkneten Nord"
    "                       Bayern                                   Frei   \n"
).encode("latin-1")


def product(station: int, first: str, last: str, qn: int = 3) -> str:
    """A produkt_zehn_min_sd table of every 10 minutes from ``first`` to ``last``."""
    lines = ["STATIONS_ID;MESS_DATUM;  QN;DS_10;GS_10;SD_10;LS_10;eor"]
    for i, stamp in enumerate(pd.date_range(first, last, freq="10min")):
        ds = "-999" if i % 6 == 5 else f"{i % 40 / 10:5.1f}"
        lines.append(
            f"{station:11d};{stamp:%Y%m%d%H%M};{qn:5d};{ds:>6};{i % 70 / 10:6.1f};"
            f"{0.167:8.3f};{20.3:6.1f};eor"
        )
    return "\r\n".join(lines) + "\r\n"


def zipped(name: str, text: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(name, text)
    return buffer.getvalue()


def listing(names: dict[str, str]) -> bytes:
    rows = "".join(
        f'<a href="{n}">{n}</a>                 {stamp}              1234\n'
        for n, stamp in names.items()
    )
    return f"<html><body><pre>{rows}</pre></body></html>".encode()


HIST = "10minutenwerte_SOLAR_00003_19991229_20000102_hist.zip"
RECENT_ZIP = "10minutenwerte_SOLAR_00183_akt.zip"
NOW_ZIP = "10minutenwerte_SOLAR_00232_now.zip"


@pytest.fixture
def opendata(monkeypatch):
    """A historical zip over the 2000 time change, a recent zip and a now zip."""
    files = {
        f"{BASE_URL}historical/": listing({HIST: "01-Apr-2026 09:49:00"}),
        f"{BASE_URL}recent/": listing({RECENT_ZIP: "04-Dec-2026 01:15:00"}),
        f"{BASE_URL}now/": listing({NOW_ZIP: "04-Dec-2026 07:15:00"}),
        f"{BASE_URL}historical/{HIST}": zipped(
            "produkt_zehn_min_sd_19991229_20000102_00003.txt",
            product(3, "1999-12-29T00:00", "2000-01-02T23:50"),
        ),
        f"{BASE_URL}recent/{RECENT_ZIP}": zipped(
            "produkt_zehn_min_sd_20250701_20261203_00183.txt",
            product(183, "2026-11-01T00:00", "2026-12-03T23:50", qn=1),
        ),
        f"{BASE_URL}now/{NOW_ZIP}": zipped(
            "produkt_zehn_now_sd_20261203_20261204_00232.txt",
            product(232, "2026-12-03T00:00", "2026-12-04T07:00", qn=2),
        ),
        STATIONS_URL: STATIONS,
    }
    reads: list[str] = []

    def fake_read(url, **kwargs):
        reads.append(url)
        return files.get(url)

    def fake_download(url, dest, **kwargs):
        reads.append(url)
        if url not in files:
            return None
        dest = pathlib.Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(files[url])
        return dest

    monkeypatch.setattr(dwd_solar, "read_bytes", fake_read)
    monkeypatch.setattr(dwd_solar, "download_one", fake_download)
    monkeypatch.setattr(dwd_solar, "utc_now", lambda: NOW_TIME)
    return reads


def test_a_day_settles_six_hours_after_it_ends():
    assert settled(pd.Timestamp("2026-12-03"), now=pd.Timestamp("2026-12-04T06:00"))
    assert not settled(pd.Timestamp("2026-12-03"), now=pd.Timestamp("2026-12-04T05:59"))


def test_rows_before_2000_are_moved_from_mez_to_utc():
    rows = parse_product(product(3, "1999-12-31T23:50", "2000-01-01T00:10").encode())
    assert list(rows["time"]) == [
        pd.Timestamp("1999-12-31T22:50"),
        pd.Timestamp("2000-01-01T00:00"),
        pd.Timestamp("2000-01-01T00:10"),
    ]
    assert rows["qn"].dtype == np.uint8 and rows["station_id"].iloc[0] == 3


def test_missing_values_are_nan_and_values_kept_as_published():
    rows = parse_product(product(44, "2020-01-01T00:00", "2020-01-01T01:00").encode())
    assert np.isnan(rows["diffuse_radiation"].iloc[5])
    assert rows["global_radiation"].iloc[3] == np.float32(0.3)
    assert rows["sunshine_duration"].iloc[0] == np.float32(0.167)
    assert rows["longwave_radiation"].dtype == np.float32


def test_listings():
    hist = parse_historical_listing(listing({HIST: "01-Apr-2026 09:49:00"}).decode())
    assert [(z.station_id, z.begin, z.end) for z in hist] == [
        (3, pd.Timestamp("1999-12-29"), pd.Timestamp("2000-01-02"))
    ]
    assert hist[0].touches(pd.Timestamp("2000-01-02"))
    assert not hist[0].touches(pd.Timestamp("2000-01-03"))
    latest = parse_latest_listing(listing({RECENT_ZIP: "04-Dec-2026 01:15:00"}).decode())
    assert latest == {183: (RECENT_ZIP, "202612040115")}


def test_station_table_reads_latin1_names_with_spaces():
    table = parse_station_table(STATIONS.decode("latin-1"))
    assert table.loc[232, "name"] == "Gro\xdfenkneten Nord"
    assert table.loc[232, "state"] == "Bayern"
    assert table.loc[183, "latitude"] == 54.6791 and table.loc[183, "elevation"] == 42


def test_historical_days_on_either_side_of_the_time_change(local_config, opendata):
    provider = DWDSolarProvider(config=local_config)
    assert provider.run_partition(pd.Timestamp("1999-12-31"))
    assert provider.run_partition(pd.Timestamp("2000-01-01"))
    assert not provider.run_partition(pd.Timestamp("2000-01-01"))
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"1999-12-31", "2000-01-01"}

    ds = open_dwd_solar("1999-12-31", "2000-01-02", repo=repo)
    times = pd.DatetimeIndex(ds["time"].values)
    # MEZ 01:00-23:50 on the 31st, then UTC from 2000: the hour 23:00-23:50 UTC is absent.
    assert times[0] == pd.Timestamp("1999-12-31T00:00")
    assert (times < "2000-01-01").sum() == 138
    assert (times >= "2000-01-01").sum() == 144
    assert set(ds["source"].values) == {0}
    assert set(ds["name"].values) == {"Aachen"}
    # The zip was parsed once and cached for both days.
    assert opendata.count(f"{BASE_URL}historical/{HIST}") == 1


def test_yesterday_comes_from_recent_and_now(local_config, opendata):
    provider = DWDSolarProvider(config=local_config)
    assert provider.run_partition(pd.Timestamp("2026-12-03"))
    ds = open_dwd_solar("2026-12-03", "2026-12-04", repo=provider.get_icechunk_repo())
    by_station = {
        int(s): set(ds["source"].values[ds["station_id"].values == s])
        for s in np.unique(ds["station_id"].values)
    }
    assert by_station == {183: {RECENT}, 232: {NOW}}
    assert ds.sizes["observation"] == 2 * 144
    assert set(ds["qn"].values[ds["station_id"].values == 183]) == {1}

    only = open_dwd_solar(
        "2026-12-03", "2026-12-04", bbox=(10, 48, 11, 49), repo=provider.get_icechunk_repo()
    )
    assert set(only["station_id"].values) == {232}


def test_a_day_no_source_covers_is_recorded_empty(local_config, opendata):
    provider = DWDSolarProvider(config=local_config)
    provider.run_partition(pd.Timestamp("2000-01-01"))
    assert provider.fetch(pd.Timestamp("2010-06-01")) == [EMPTY_SOURCE]
    assert not provider.run_partition(pd.Timestamp("2010-06-01"))
    assert "2010-06-01" in multidim.ledger(provider.get_icechunk_repo())


def test_an_unsettled_day_is_left_for_later(local_config, opendata):
    assert DWDSolarProvider(config=local_config).fetch(pd.Timestamp("2026-12-04")) == []


def test_the_asset_loads():
    import dagster as dg

    from dags.assets import dwd_cdc

    assets = dg.load_assets_from_modules([dwd_cdc])
    assert {key.path[-1] for asset in assets for key in asset.keys} == {"dwd_solar_10min"}
    dg.Definitions(assets=assets)
