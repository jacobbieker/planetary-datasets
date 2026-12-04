"""Offline tests for the UHSLC store: synthetic RQDS files and ERDDAP responses."""

from __future__ import annotations

import pathlib

import netCDF4
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import uhslc
from planetary_datasets.providers.observations.uhslc import (
    UHSLCFastDeliveryProvider,
    UHSLCResearchQualityProvider,
    days_to_times,
    fast_records,
    fast_rows,
    open_uhslc,
    read_file_window,
    settled,
)


def _chars(nc, name, text, dim):
    nc.createDimension(dim, len(text))
    var = nc.createVariable(name, "S1", ("record_id", dim))
    var[0, :] = np.array(list(text), dtype="S1")


def write_record(path, record_id, uhslc_id, version, start, freq, values, lon=158.2):
    """A record file in the RQDS layout: times in days since 1800, int16 with -32767 fill."""
    times = pd.date_range(start, periods=len(values), freq=freq)
    days = (times - pd.Timestamp("1800-01-01")) / pd.Timedelta(1, "D")
    with netCDF4.Dataset(path, "w") as nc:
        nc.createDimension("record_id", 1)
        nc.createDimension("time", len(values))
        nc.createVariable("record_id", "i2", ("record_id",))[:] = record_id
        nc.createVariable("time", "f8", ("time",))[:] = days.to_numpy()
        sea = nc.createVariable("sea_level", "i2", ("record_id", "time"), fill_value=-32767)
        sea.set_auto_mask(False)
        sea[0, :] = np.asarray(values, dtype="int16")
        quality = nc.createVariable("quality", "i2", ("record_id", "time"), fill_value=-32767)
        quality[0, :] = np.full(len(values), 4, dtype="int16")
        nc.createVariable("lat", "f4", ("record_id",))[:] = 6.98
        nc.createVariable("lon", "f4", ("record_id",))[:] = lon
        nc.createVariable("uhslc_id", "i2", ("record_id",))[:] = uhslc_id
        nc.createVariable("gloss_id", "f4", ("record_id",))[:] = 115
        nc.createVariable("station_country_code", "f4", ("record_id",))[:] = 583
        _chars(nc, "station_name", "Pohnpei", "n_name")
        _chars(nc, "station_country", "Micronesia", "n_country")
        _chars(nc, "version", version, "n_version")
        _chars(nc, "ssc_id", "deke", "n_ssc")
        _chars(nc, "reference_datum", "station zero", "n_datum")
    return path


@pytest.fixture
def rqds_cache(local_config):
    """A downloaded RQDS: two hourly records (one over 0/360) and one daily."""
    root = local_config.data_dir / "uhslc" / "rqds"
    hourly, daily = root / "hourly", root / "daily"
    hourly.mkdir(parents=True)
    daily.mkdir(parents=True)
    # 1999-12-31T22 .. 2000-01-01T03, with one fill value.
    write_record(hourly / "h001a.nc", 11, 1, "A", "1999-12-31T22:00", "h",
                 [100, 101, -32767, 103, 104, 105])  # fmt: skip
    write_record(hourly / "h002a.nc", 21, 2, "A", "2000-01-01T00:00", "h", [200, 201],
                 lon=270.0)  # fmt: skip
    write_record(daily / "d001a.nc", 11, 1, "A", "1999-12-31T12:00", "D", [500, 501])
    # The index marks a finished download, so nothing is fetched.
    uhslc.build_index(hourly)
    uhslc.build_index(daily)
    return root


def test_the_rqds_listing_is_downloaded_once(local_config, monkeypatch, tmp_path):
    source = tmp_path / "src"
    source.mkdir()
    write_record(source / "h001a.nc", 11, 1, "A", "2000-01-01", "h", [1, 2])
    listing = b'<a href="../">../</a><a href="h001a.nc">h001a.nc</a>'
    monkeypatch.setattr(uhslc, "read_bytes", lambda url, **kw: listing)
    fetched = []

    def fake_many(urls, dest, **kwargs):
        fetched.extend(urls)
        out = []
        pathlib.Path(dest).mkdir(parents=True, exist_ok=True)
        for url in urls:
            target = pathlib.Path(dest) / url.rsplit("/", 1)[1]
            target.write_bytes((source / "h001a.nc").read_bytes())
            out.append(target)
        return out

    monkeypatch.setattr(uhslc, "download_many", fake_many)
    provider = UHSLCResearchQualityProvider()
    first = provider.fetch(pd.Timestamp("2000-01-01"))
    provider.fetch(pd.Timestamp("2000-01-01"))
    assert len(fetched) == 2  # one file per cadence, once
    assert (pathlib.Path(first[0]) / "index.json").exists()


def test_days_since_1800_round_to_the_second():
    days = np.array([63662.25, 63662.29166667])
    assert days_to_times(days).tolist() == [
        pd.Timestamp("1974-04-21T06:00").value,
        pd.Timestamp("1974-04-21T07:00").value,
    ]


def test_a_file_window_drops_fill_values(rqds_cache):
    rows = read_file_window(
        rqds_cache / "hourly" / "h001a.nc", pd.Timestamp("2000-01-01"), pd.Timestamp("2001-01-01")
    )
    assert rows["sea_level"].tolist() == [103, 104, 105]
    assert rows["time"].iloc[0] == pd.Timestamp("2000-01-01T01:00")


def test_years_of_the_rqds_are_written_to_both_groups(rqds_cache):
    provider = UHSLCResearchQualityProvider()
    assert provider.run_partition(pd.Timestamp("1999-01-01"))
    assert provider.run_partition(pd.Timestamp("2000-01-01"))
    assert not provider.run_partition(pd.Timestamp("2000-01-01"))
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo, "hourly_rqds") == {"1999", "2000"}
    session = repo.readonly_session("main")
    hourly = xr.open_zarr(session.store, group="hourly_rqds", consolidated=False)
    assert hourly.sizes == {"observation": 7, "record": 2, "day": 2}
    assert hourly["record_id"].values.tolist() == [11, 21]
    assert hourly["longitude"].values.tolist()[1] == -90.0
    assert hourly["version"].values.tolist() == ["A", "A"]
    assert hourly["station_name"].values.tolist() == ["Pohnpei", "Pohnpei"]
    # 2000: ordered by time, then record.
    assert hourly["sea_level"].values.tolist() == [100, 101, 200, 103, 201, 104, 105]
    assert hourly["day_start"].values.tolist() == [0, 2]
    assert "Caldwell" in hourly.attrs["license"]
    daily = xr.open_zarr(session.store, group="daily_rqds", consolidated=False)
    assert daily["sea_level"].values.tolist() == [500, 501]
    assert daily["time"].values[1] == np.datetime64("2000-01-01T12:00", "ns")


def test_a_year_without_rows_is_recorded_once_the_group_exists(rqds_cache):
    provider = UHSLCResearchQualityProvider()
    assert not provider.run_partition(pd.Timestamp("1990-01-01"))
    assert multidim.ledger(provider.get_icechunk_repo(), "hourly_rqds") == set()
    provider.run_partition(pd.Timestamp("2000-01-01"))
    assert not provider.run_partition(pd.Timestamp("1990-01-01"))
    assert "1990" in multidim.ledger(provider.get_icechunk_repo(), "hourly_rqds")


ROWS_CSV = """time,record_id,sea_level,quality,last_rq_date
UTC,,millimeters,,UTC
2026-09-01T00:00:00Z,10,201,3,2021-12-31T23:00:00Z
2026-09-01T00:00:00Z,30,3101,3,2026-09-01T00:00:00Z
2026-09-01T01:00:00Z,30,3102,3,2026-09-01T00:00:00Z
2026-09-01T01:00:00Z,10,NaN,NaN,2021-12-31T23:00:00Z
2026-09-01T02:00:00Z,1180,7,4,
"""
RECORDS_CSV = """record_id,uhslc_id,station_name,station_country,station_country_code,gloss_id,ssc_id,reference_datum,latitude,longitude,last_rq_date
,,,,,,,,degrees_north,degrees_east,UTC
10,1,Pohnpei,"Micronesia, Federated States of",583,115,deke,station zero,6.9783,158.1967,2021-12-31T23:00:00Z
30,3,Baltra,Ecuador,218,169,balt,station zero,-0.43656,269.7145,2026-09-01T00:00:00Z
1180,118,Somewhere,Nowhere,,NaN,x,station zero,1.0,1.0,
"""  # noqa: E501


def test_only_fd_rows_after_the_rq_end_are_kept():
    rows = fast_rows(ROWS_CSV.encode())
    assert rows["record_id"].tolist() == [10, 30, 1180]
    assert rows["sea_level"].tolist() == [201, 3102, 7]
    records = fast_records(RECORDS_CSV.encode())
    assert records["longitude"].tolist()[1] == pytest.approx(-90.2855)
    assert records["gloss_id"].tolist() == [115, 169, 0]
    assert pd.isna(records["last_rq_date"].iloc[2])


def test_a_month_settles_two_whole_months_on():
    assert settled(pd.Timestamp("2026-09-01"), now=pd.Timestamp("2026-12-01"))
    assert not settled(pd.Timestamp("2026-09-01"), now=pd.Timestamp("2026-11-30T23:00"))
    assert settled(pd.Timestamp("2026-12-01"), now=pd.Timestamp("2027-03-01"))


@pytest.fixture
def erddap(monkeypatch):
    def fake(url, **kwargs):
        if "time%3E=2026-09-01" in url:
            return ROWS_CSV.encode()
        if "distinct" in url:
            return RECORDS_CSV.encode()
        return None  # ERDDAP answers 404 when no rows match

    monkeypatch.setattr(uhslc, "read_bytes", fake)


def test_fast_months_are_written_and_read_with_rq(rqds_cache, erddap):
    fast = UHSLCFastDeliveryProvider()
    assert fast.fetch(pd.Timestamp.now()) == []
    assert fast.run_partition(pd.Timestamp("2026-09-01"))
    assert not fast.run_partition(pd.Timestamp("2026-09-01"))
    assert not fast.run_partition(pd.Timestamp("2026-08-01"))  # no rows: recorded
    repo = fast.get_icechunk_repo()
    assert multidim.ledger(repo, "hourly_fast") == {"2026-08", "2026-09"}
    assert multidim.ledger(repo, "daily_fast") == {"2026-08", "2026-09"}
    UHSLCResearchQualityProvider().run_partition(pd.Timestamp("2000-01-01"))

    got = open_uhslc("2026-09-01", "2026-09-02", repo=repo)
    assert got["sea_level"].values.tolist() == [201, 3102, 7]
    assert got["fast_delivery"].values.all()
    both = open_uhslc("2000-01-01", "2026-10-01", bbox=(150, 0, 180, 10), repo=repo)
    assert set(both["record_id"].values.tolist()) == {10, 11}
    assert both["fast_delivery"].values.tolist() == [False, False, False, True]
