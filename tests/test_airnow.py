"""Offline tests for the AirNow store: the archive files are synthetic."""

from __future__ import annotations

import os

import numpy as np
import pandas as pd
import pytest

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import airnow
from planetary_datasets.providers.observations.airnow import (
    AirNowProvider,
    day_url,
    open_airnow,
    parse_daily,
    parse_hourly,
    parse_sites,
    settled,
)

DAY = pd.Timestamp("2024-07-01")
V2_HEADER = (
    "StationID|AQSID|FullAQSID|Parameter|MonitorType|SiteCode|SiteName|Status|AgencyID|"
    "AgencyName|EPARegion|Latitude|Longitude|Elevation|GMTOffset|CountryFIPS|CBSA_ID|"
    "CBSA_Name|StateAQSCode|StateAbbreviation|CountyAQSCode|CountyName"
)


def v2_row(aqsid, parameter, lat, lon, offset="-8.00", agency="Bay Area AQMD"):
    return (
        f"{aqsid}|{aqsid}|840{aqsid}|{parameter}|Permanent|0001|Site|Active|CA1|{agency}|R9|"
        f"{lat}|{lon}|10.0|{offset}|US|||06|CA|041|MARIN"
    )


def hourly_file(hour: int, rows: list[str]) -> bytes:
    return "\n".join(f"07/01/24|{hour:02d}:00|{row}" for row in rows).encode()


HOURLY = {
    0: hourly_file(
        0,
        [
            "060410001|San Rafael|-8|OZONE|PPB|22|Bay Area AQMD",
            "060410001|San Rafael|-8|PM2.5|UG/M3|5.5|Bay Area AQMD",
            "000010102|St. John's|-3.5|OZONE|PPB|30|Newfoundland DEC",
            "999999999|Nowhere|-5|NO2|PPB|1.25|Unknown agency",
        ],
    ),
    1: hourly_file(
        1,
        [
            "060410001|San Rafael|-8|OZONE|PPB|20|Bay Area AQMD",
            "060410001|San Rafael|-8|PM2.5|UG/M3|bad|Bay Area AQMD",
        ],
    ),
}
DAILY_V2 = (
    "07/01/24|060410001|San Rafael|OZONE-8HR|PPB|31|8|Bay Area AQMD|29|0|37.9722|"
    "-122.5189|840060410001\n"
    "07/01/24|000010102|St. John's|OZONE-1HR|PPB|38|1|Newfoundland DEC|-999|-999|"
    "47.56|-52.71|124000010102\n"
).encode()
DAY_SITES = "\n".join([V2_HEADER, v2_row("060410001", "O3", "37.9722", "-122.5189"),
                       v2_row("060410001", "PM2.5", "37.9722", "-122.5189")])  # fmt: skip
CATALOGUE_SITES = "\n".join([V2_HEADER, v2_row("000010102", "O3", "47.56", "-52.71", "-3.50")])


@pytest.fixture
def archive(monkeypatch):
    """One day with two hourly files, a V2 site list and a v2 daily file."""
    blobs = {
        day_url(DAY, "Monitoring_Site_Locations_V2.dat"): DAY_SITES.encode(),
        day_url(DAY, "daily_data_v2.dat"): DAILY_V2,
        f"{airnow.BASE_URL}/today/Monitoring_Site_Locations_V2.dat": CATALOGUE_SITES.encode(),
    }
    for hour, raw in HOURLY.items():
        blobs[day_url(DAY, f"HourlyData_{DAY:%Y%m%d}{hour:02d}.dat")] = raw
    reads = []

    def fake_read(url, **kw):
        reads.append(url)
        return blobs.get(url)

    monkeypatch.setattr(airnow, "read_bytes", fake_read)
    return reads


def test_a_day_settles_two_days_after_it_ends():
    assert not settled(DAY, now=pd.Timestamp("2024-07-04 01:00"))
    assert settled(DAY, now=pd.Timestamp("2024-07-04 02:00"))


def test_hourly_rows_are_utc_and_exact():
    rows = parse_hourly(HOURLY[1])
    # The unreadable PM2.5 value is dropped.
    assert list(rows["parameter"]) == ["OZONE"]
    assert rows["time"].iloc[0] == pd.Timestamp("2024-07-01 01:00")
    rows = parse_hourly(HOURLY[0])
    assert rows["value"].tolist() == [22.0, 5.5, 30.0, 1.25]
    assert rows["gmt_offset_hours"].tolist() == [-8.0, -8.0, -3.5, -5.0]
    assert parse_hourly(b"").empty


def test_daily_v1_has_no_aqi_or_position():
    rows = parse_daily(b"01/01/14|000010102|St. John's|OZONE-8HR|PPB|35|8|Newfoundland DEC\n")
    assert rows["date_local"].iloc[0] == pd.Timestamp("2014-01-01")
    assert rows["averaging_period_hours"].iloc[0] == 8
    assert np.isnan(rows["aqi"].iloc[0])
    assert rows["aqi_category"].iloc[0] == -1
    assert np.isnan(rows["latitude"].iloc[0])


def test_the_three_site_list_formats_place_a_site():
    legacy = parse_sites(
        b"000010102, 47, 33, 36, 052, 42, 41,'ST. JOHNS              ',CN1\n",
        "active-sites.dat",
    )
    assert legacy.loc["000010102", "latitude"] == pytest.approx(47.56)
    # Degrees west, published without a sign.
    assert legacy.loc["000010102", "longitude"] == pytest.approx(-(52 + 42 / 60 + 41 / 3600))
    v1 = parse_sites(
        b"080310002|SO2|0002|Denver - CAMP|Active|CO1|Colorado DPHE|R8|39.751099|"
        b"-104.987198|1601.300|-7.00|US|||19740| Denver, CO |08|CO|08031|DENVER||\n",
        "monitoring_site_locations.dat",
    )
    assert v1.loc["080310002", ["latitude", "elevation", "gmt_offset_hours"]].tolist() == [
        39.751099,
        1601.3,
        -7.0,
    ]
    assert v1.loc["080310002", "state"] == "CO"
    v2 = parse_sites(
        "\n".join([V2_HEADER, v2_row("070000000000", "PM2.5", "0.000000", "0.000000")]).encode(),
        "Monitoring_Site_Locations_V2.dat",
    )
    # (0, 0) is the lists' "unknown".
    assert np.isnan(v2.loc["070000000000", "latitude"])


def test_an_unsettled_day_is_not_fetched(local_config, archive):
    assert AirNowProvider().fetch(pd.Timestamp.now().normalize()) == []


def test_a_day_is_written_to_both_groups_once(local_config, archive):
    provider = AirNowProvider()
    assert provider.run_partition(DAY)
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo, "hourly") == {"2024-07-01"}
    assert multidim.ledger(repo, "daily") == {"2024-07-01"}
    assert provider.missing_timesteps(pd.DatetimeIndex([DAY])) == []
    reads = len(archive)
    assert not provider.run_partition(DAY)
    assert len(archive) == reads

    hourly = open_airnow("2024-07-01", "2024-07-02", repo=repo)
    assert hourly.sizes["observation"] == 5
    assert (np.diff(hourly["time"].values) >= np.timedelta64(0, "ns")).all()
    by_site = {
        str(a): (str(s), float(lat) if np.isfinite(lat) else None)
        for a, s, lat in zip(
            hourly["aqsid"].values, hourly["location_source"].values, hourly["latitude"].values
        )
    }
    assert by_site["060410001"] == ("Monitoring_Site_Locations_V2.dat", 37.9722)
    assert by_site["000010102"] == ("catalogue:Monitoring_Site_Locations_V2.dat", 47.56)
    assert by_site["999999999"] == ("", None)
    ozone = open_airnow("2024-07-01", "2024-07-02", parameter="OZONE", repo=repo)
    assert ozone["value"].values.tolist() == [22.0, 30.0, 20.0]
    west = open_airnow("2024-07-01", "2024-07-02", bbox=(-130, 30, -100, 50), repo=repo)
    assert set(west["aqsid"].values) == {"060410001"}

    daily = open_airnow("2024-06-30", "2024-07-03", group="daily", repo=repo)
    rows = {str(a): i for i, a in enumerate(daily["aqsid"].values)}
    rafael = daily.isel(observation=rows["060410001"])
    # Local midnight of a UTC-8 site, from its hourly offset, is 08Z.
    assert rafael["time"].values == np.datetime64("2024-07-01T08:00", "ns")
    assert str(rafael["gmt_offset_source"].values) == "hourly"
    assert float(rafael["aqi"]) == 29.0
    assert int(rafael["aqi_category"]) == 0
    assert str(rafael["location_source"].values) == "daily"
    johns = daily.isel(observation=rows["000010102"])
    assert np.isnan(float(johns["aqi"]))
    assert int(johns["aqi_category"]) == -1
    assert johns["time"].values == np.datetime64("2024-07-01T03:30", "ns")


def test_a_day_missing_from_the_archive_is_recorded_empty(local_config, archive):
    provider = AirNowProvider()
    assert provider.run_partition(DAY)
    gap = DAY + pd.Timedelta(1, "D")
    assert not provider.run_partition(gap)
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo, "hourly") == {"2024-07-01", "2024-07-02"}
    assert multidim.ledger(repo, "daily") == {"2024-07-01", "2024-07-02"}
    assert open_airnow("2024-07-02", "2024-07-03", repo=repo).sizes["observation"] == 0


@pytest.mark.integration
@pytest.mark.skipif(
    not os.environ.get("RUN_INTEGRATION"),
    reason="reads files.airnowtech.org; set RUN_INTEGRATION=1",
)
def test_a_live_day_parses(local_config):
    provider = AirNowProvider()
    day = pd.Timestamp("2026-12-01")
    ds = provider.process(provider.fetch(day), day)
    assert ds.sizes["hourly"] > 100_000
    assert ds.sizes["daily"] > 1_000
    assert np.isfinite(ds["hourly__latitude"].values).mean() > 0.95
