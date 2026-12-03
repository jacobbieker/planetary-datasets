"""Offline tests for the OpenAQ store: the archive listing and reads are replaced by fakes."""

from __future__ import annotations

import gzip

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import openaq
from planetary_datasets.providers.observations.openaq import (
    EMPTY_SOURCE,
    OpenAQProvider,
    conversion,
    file_uri,
    keys_by_day,
    open_openaq,
    parse_csv,
    rows_to_columns,
    settled,
    to_canonical_units,
    utc_offset_minutes,
)

HEADER = "location_id,sensors_id,location,datetime,lat,lon,parameter,units,value"


def csv_file(location: int, day: str, sensors: dict[int, tuple[str, str]], offset="-07:00"):
    """A gzipped archive file: every sensor hourly through the local day."""
    lines = [HEADER]
    for hour in range(24):
        stamp = f"{day}T{hour:02d}:00:00{offset}"
        for sensor, (param, units) in sensors.items():
            value = 0.030100000000000002 if param == "o3" else float(hour + sensor % 7)
            lines.append(
                f'{location},{sensor},"Site {location}",{stamp},34.0522,-118.2437,'
                f"{param},{units},{value}"
            )
    return gzip.compress(("\n".join(lines) + "\n").encode())


class FakeIndex:
    def __init__(self, days: dict[str, list[int]]):
        self.days = days

    def locations_for(self, day):
        return self.days.get(f"{pd.Timestamp(day):%Y-%m-%d}", [])


@pytest.fixture
def archive(monkeypatch):
    """Two locations; location 2 starts on the second day with a new sensor."""
    files = {
        file_uri(1, pd.Timestamp("2024-01-01")): csv_file(
            1, "2024-01-01", {11: ("pm25", "µg/m³"), 12: ("o3", "ppm")}
        ),
        file_uri(1, pd.Timestamp("2024-01-02")): csv_file(
            1, "2024-01-02", {11: ("pm25", "µg/m³"), 12: ("o3", "ppm")}
        ),
        file_uri(2, pd.Timestamp("2024-01-02")): csv_file(
            2, "2024-01-02", {21: ("no2", "ppb")}, offset="+05:30"
        ),
    }
    monkeypatch.setattr(openaq, "read_bytes", lambda uri, **kw: files.get(uri))
    return FakeIndex({"2024-01-01": [1], "2024-01-02": [1, 2]})


def test_a_day_settles_five_days_on():
    now = pd.Timestamp("2024-01-06T00:00")
    assert settled(pd.Timestamp("2024-01-01"), now=now)
    assert not settled(pd.Timestamp("2024-01-02"), now=now)


def test_keys_are_grouped_by_file_day():
    keys = [
        "openaq-data-archive/records/csv.gz/locationid=7/year=2024/month=01/location-7-20240101.csv.gz",
        "openaq-data-archive/records/csv.gz/locationid=3/year=2024/month=01/location-3-20240101.csv.gz",
        "openaq-data-archive/records/csv.gz/locationid=3/year=2024/month=01/location-3-20240102.csv.gz",
        "openaq-data-archive/records/csv.gz/locationid=3/year=2024/month=01/",
    ]
    assert keys_by_day(keys) == {"2024-01-01": [3, 7], "2024-01-02": [3]}


def test_offsets_and_utc_times_are_read():
    stamps = pd.Series(["2024-01-01T05:00:00-07:00", "2024-01-01T05:00:00+05:30",
                        "2024-01-01T05:00:00Z", "2024-01-01T05:00:00+00:00"])  # fmt: skip
    assert utc_offset_minutes(stamps).tolist() == [-420, 330, 0, 0]
    rows = rows_to_columns(
        pd.DataFrame(
            {
                "location_id": ["1"] * 4,
                "sensors_id": ["2"] * 4,
                "location": ["a"] * 4,
                "datetime": stamps,
                "lat": ["1"] * 4,
                "lon": ["2"] * 4,
                "parameter": ["pm25"] * 4,
                "units": ["µg/m³"] * 4,
                "value": ["1.5", "", "x", "-3"],
            }
        )
    )
    assert rows["time"].tolist() == [pd.Timestamp("2024-01-01T12:00"),
                                     pd.Timestamp("2023-12-31T23:30"),
                                     pd.Timestamp("2024-01-01T05:00"),
                                     pd.Timestamp("2024-01-01T05:00")]  # fmt: skip
    np.testing.assert_array_equal(rows["value"].to_numpy(), [1.5, np.nan, np.nan, -3.0])


def test_a_duplicated_column_takes_its_nonempty_copy():
    text = (
        "location_id,sensors_id,location,datetime,lat,lat,lon,lon,parameter,units,value\n"
        '5,6,"x, y",2016-03-01T00:00:00+00:00,,12.5,,-3.25,pm10,µg/m³,"40"\n'
    )
    frame = parse_csv(gzip.compress(text.encode()))
    assert frame.loc[0, "lat"] == "12.5"
    assert frame.loc[0, "lon"] == "-3.25"
    assert frame.loc[0, "location"] == "x, y"
    assert frame.loc[0, "value"] == "40"


def test_an_unsettled_day_is_not_fetched(archive):
    provider = OpenAQProvider(index=archive)
    assert provider.fetch(pd.Timestamp.now().normalize()) == []


def test_a_settled_day_without_files_is_empty(archive):
    provider = OpenAQProvider(index=archive)
    assert provider.fetch(pd.Timestamp("2024-02-01")) == [EMPTY_SOURCE]


def test_days_are_written_with_sensors_and_index(local_config, archive):
    provider = OpenAQProvider(index=archive)
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    assert provider.run_partition(pd.Timestamp("2024-01-02"))
    assert not provider.run_partition(pd.Timestamp("2024-01-02"))
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2024-01-01", "2024-01-02"}

    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store.sizes == {"observation": 24 * 5, "sensor": 3, "day": 2}
    assert store["sensor_id"].values.tolist() == [11, 12, 21]
    assert store["parameter"].values.tolist() == ["pm25", "o3", "no2"]
    assert store["units"].values.tolist() == ["µg/m³", "µg/m³", "µg/m³"]
    assert store["source_units"].values.tolist() == ["µg/m³", "ppm", "ppb"]
    assert store["day_start"].values.tolist() == [0, 48]
    assert store["day_count"].values.tolist() == [48, 72]
    o3 = store["value"].values[store["sensor_index"].values == 1]
    np.testing.assert_allclose(o3, 0.030100000000000002 * 1000 * 47.997 / 24.45)
    pm25 = store["value"].values[store["sensor_index"].values == 0]
    assert pm25[:3].tolist() == [4.0, 5.0, 6.0]  # in the stored unit: kept as published
    first = store["time"].values[0]
    assert first == np.datetime64("2024-01-01T07:00", "ns")
    assert store["utc_offset_minutes"].values[0] == -420


def test_an_empty_day_is_recorded_once_the_store_exists(local_config, archive):
    provider = OpenAQProvider(index=archive)
    assert not provider.run_partition(pd.Timestamp("2023-12-31"))
    assert multidim.ledger(provider.get_icechunk_repo()) == set()
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    assert not provider.run_partition(pd.Timestamp("2024-01-05"))
    assert multidim.ledger(provider.get_icechunk_repo()) == {"2024-01-01", "2024-01-05"}


def test_open_openaq_selects_by_time_parameter_and_box(local_config, archive):
    provider = OpenAQProvider(index=archive)
    for day in ("2024-01-01", "2024-01-02"):
        provider.run_partition(pd.Timestamp(day))
    repo = provider.get_icechunk_repo()
    got = open_openaq("2024-01-02T00:00", "2024-01-02T06:00", parameter="no2", repo=repo)
    # Location 2 is at +05:30: UTC 00:30 to 05:30 are its local 06:00 to 11:00.
    assert got.sizes["observation"] == 6
    assert set(got["parameter"].values) == {"no2"}
    assert (got["location_id"].values == 2).all()
    assert np.all(np.diff(got["time"].values) > np.timedelta64(0, "ns"))
    boxed = open_openaq("2024-01-01", "2024-01-03", bbox=(0.0, 0.0, 10.0, 10.0), repo=repo)
    assert boxed.sizes["observation"] == 0


def test_measurand_is_read_as_parameter():
    text = (
        "location_id,sensors_id,location,datetime,lat,lon,measurand,units,value\n"
        "5,6,x,2022-04-30T00:00:00+00:00,1,2,pm25,µg/m³,3\n"
    )
    assert parse_csv(gzip.compress(text.encode())).loc[0, "parameter"] == "pm25"


@pytest.mark.parametrize(
    "parameter, units, value, expected, unit",
    [
        ("temperature", "f", 212.0, 100.0, "°C"),
        ("temperature", "c", 21.5, 21.5, "°C"),
        ("pressure", "mb", 1013.0, 1013.0, "hPa"),
        ("pressure", "pa", 101300.0, 1013.0, "hPa"),
        ("pm25", "μg/m³", 12.0, 12.0, "µg/m³"),
        ("no2", "ppb", 24.45, 46.0055, "µg/m³"),
        ("co", "ppm", 1.0, 1000 * 28.010 / 24.45, "µg/m³"),
        ("wind_speed", "km/h", 36.0, 10.0, "m/s"),
        ("co2", "ppb", 420_000.0, 420.0, "ppm"),
    ],
)
def test_values_are_converted_to_their_parameters_unit(parameter, units, value, expected, unit):
    rows = pd.DataFrame({"parameter": [parameter], "units": [units], "value": [value]})
    out = to_canonical_units(rows)
    assert out["units"].tolist() == [unit]
    assert out["source_units"].tolist() == [units]
    np.testing.assert_allclose(out["value"], [expected])


def test_an_unknown_unit_is_kept_as_published():
    assert conversion("pm25", "ppm") is None
    assert conversion("voc", "iaq") is None
    rows = pd.DataFrame({"parameter": ["voc"], "units": ["iaq"], "value": [0.1]})
    out = to_canonical_units(rows)
    assert out["units"].tolist() == ["iaq"]
    assert out["value"].tolist() == [0.1]


def test_a_query_from_mid_day_reads_the_previous_local_day(local_config, archive):
    provider = OpenAQProvider(index=archive)
    for day in ("2024-01-01", "2024-01-02"):
        provider.run_partition(pd.Timestamp(day))
    # Location 1 is at -07:00: its 2024-01-01 file runs to UTC 06:00 on the 2nd.
    got = open_openaq(
        "2024-01-02T03:00", "2024-01-02T06:00", parameter="pm25", repo=provider.get_icechunk_repo()
    )
    assert got["time"].values.tolist() == [
        pd.Timestamp(f"2024-01-02T0{h}:00").value for h in (3, 4, 5)
    ]


def test_a_file_unparseable_twice_is_skipped(local_config, archive, monkeypatch):
    calls = []
    good = openaq.read_bytes

    def flaky(uri, **kw):
        calls.append(uri)
        return b"\x1f\x8b truncated" if "location-2-" in uri else good(uri, **kw)

    monkeypatch.setattr(openaq, "read_bytes", flaky)
    provider = OpenAQProvider(index=archive)
    assert provider.run_partition(pd.Timestamp("2024-01-02"))
    assert sum("location-2-" in c for c in calls) == 2
    store = xr.open_zarr(provider.get_icechunk_repo().readonly_session("main").store)
    assert store["location_id"].values.tolist() == [1, 1]


def test_a_file_parsed_on_the_second_read_is_kept(local_config, archive, monkeypatch):
    good = openaq.read_bytes
    seen = set()

    def once_bad(uri, **kw):
        if "location-2-" in uri and uri not in seen:
            seen.add(uri)
            return b"\x1f\x8b truncated"
        return good(uri, **kw)

    monkeypatch.setattr(openaq, "read_bytes", once_bad)
    provider = OpenAQProvider(index=archive)
    assert provider.run_partition(pd.Timestamp("2024-01-02"))
    store = xr.open_zarr(provider.get_icechunk_repo().readonly_session("main").store)
    assert sorted(set(store["location_id"].values.tolist())) == [1, 2]


def test_a_transient_read_failure_fails_the_day(local_config, archive, monkeypatch):
    def down(uri, **kw):
        raise TimeoutError("S3 timed out")

    monkeypatch.setattr(openaq, "read_bytes", down)
    provider = OpenAQProvider(index=archive)
    with pytest.raises(TimeoutError):
        provider.run_partition(pd.Timestamp("2024-01-02"))
    assert multidim.ledger(provider.get_icechunk_repo()) == set()
