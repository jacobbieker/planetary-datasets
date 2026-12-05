"""Offline tests for the GTSPP real-time store, on synthetic weekly tarballs."""

from __future__ import annotations

import pathlib
import shutil
import tarfile

import netCDF4
import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.observations import gtspp
from planetary_datasets.providers.observations.gtspp import (
    GTSPPRealtimeProvider,
    open_gtspp,
    parse_listing,
    read_profile,
    settled,
    tarball_name,
    week_start,
)


def _chars(nc, name, dims, text):
    var = nc.createVariable(name, "S1", dims)
    width = nc.dimensions[dims[-1]].size
    var[:] = netCDF4.stringtochar(np.array([text.ljust(width)], dtype=f"S{width}"))[0]


def station_file(path: pathlib.Path, station: int, when: str, lat: float, lon: float,
                 z, temp, salt=None, z_units="decibars"):  # fmt: skip
    """A GTSPP station file with the real format's dimensions and variables."""
    path.parent.mkdir(parents=True, exist_ok=True)
    days = (pd.Timestamp(when) - pd.Timestamp("1900-01-01")) / pd.Timedelta(1, "D")
    with netCDF4.Dataset(path, "w", format="NETCDF3_CLASSIC") as nc:
        for name, size in (("string2", 2), ("string4", 4), ("string8", 8), ("string10", 10)):
            nc.createDimension(name, size)
        nc.createDimension("time", 1)
        nc.createDimension("z", len(z))
        nc.createDimension("latitude", 1)
        nc.createDimension("longitude", 1)
        profs = ["TEMP"] + (["PSAL"] if salt is not None else [])
        nc.createDimension("num_prof", len(profs))
        nc.createDimension("num_surf", 2)
        nc.createDimension("num_hist", 1)
        nc.createVariable("gtspp_station_id", "i4")[:] = station
        nc.createVariable("best_quality_flag", "i4")[:] = 1
        t = nc.createVariable("time", "f8", ("time",))
        t.units = "days since 1900-01-01 00:00:00"
        t[:] = days
        nc.createVariable("time_quality_flag", "i4", fill_value=-9999)[:] = 1
        nc.createVariable("latitude", "f4", ("latitude",))[:] = lat
        nc.createVariable("longitude", "f4", ("longitude",))[:] = lon
        nc.createVariable("position_quality_flag", "i4", fill_value=-9999)[:] = 1
        _chars(nc, "data_type", ("string2",), "B3")
        _chars(nc, "cruise_id", ("string10",), "6990689")
        _chars(nc, "format_version", ("string8",), "GTSPP4.0")
        nc.createVariable("no_prof", "i2")[:] = len(profs)
        ptype = nc.createVariable("prof_type", "S1", ("num_prof", "string4"))
        ptype[:] = netCDF4.stringtochar(np.array(profs, dtype="S4"))
        zv = nc.createVariable("z", "f4", ("z",), fill_value=np.float32(99999.0))
        zv.units = z_units
        zv.standard_name = "sea_water_pressure" if z_units == "decibars" else "depth"
        zv[:] = z
        nc.createVariable("z_variable_quality_flag", "i4", ("z",), fill_value=-9999)[:] = 1
        dims4 = ("time", "z", "latitude", "longitude")
        tv = nc.createVariable("temperature", "f4", dims4, fill_value=np.float32(99999.0))
        tv[:] = np.asarray(temp, dtype="f4").reshape(1, -1, 1, 1)
        nc.createVariable("temperature_quality_flag", "i4", ("z",), fill_value=-9999)[:] = 2
        if salt is not None:
            sv = nc.createVariable("salinity", "f4", dims4, fill_value=np.float32(99999.0))
            sv[:] = np.asarray(salt, dtype="f4").reshape(1, -1, 1, 1)
            nc.createVariable("salinity_quality_flag", "i4", ("z",), fill_value=-9999)[:] = 1
        pc = nc.createVariable("surfacecodes_pcode", "S1", ("num_surf", "string4"))
        pc[:] = netCDF4.stringtochar(np.array(["PLAT", "WMO$"], dtype="S4"))
        pv = nc.createVariable("surfacecodes_cparm", "S1", ("num_surf", "string10"))
        pv[:] = netCDF4.stringtochar(np.array(["99PF", "3902843"], dtype="S10"))
        for name, width, text in (("hist_identcode", "string2", "ME"),
                                  ("hist_prccode", "string4", "JVFM"),
                                  ("hist_prcdate", "string8", "20261028")):  # fmt: skip
            var = nc.createVariable(name, "S1", ("num_hist", width))
            size = nc.dimensions[width].size
            var[:] = netCDF4.stringtochar(np.array([text], dtype=f"S{size}"))


def week_tarball(root: pathlib.Path, start: str, stations: list[dict]) -> pathlib.Path:
    """A weekly tarball of station files laid out as ``<basin>/YYYY/MM/``."""
    work = root / f"work-{start}"
    for s in stations:
        when = pd.Timestamp(s["when"])
        name = f"{s.get('basin', 'atlantic')}/{when:%Y/%m}/gtspp_{s['station']}_b3_101.nc"
        args = {k: v for k, v in s.items() if k != "basin"}
        station_file(work / name, **args)
    path = root / tarball_name(pd.Timestamp(start))
    with tarfile.open(path, "w:gz") as tar:
        for basin in sorted(p.name for p in work.iterdir()):
            tar.add(work / basin, arcname=basin)
    return path


WEEK1 = [
    dict(station=11, when="2026-10-27T06:00", lat=10.0, lon=-30.0, z=[0, 10, 20],
         temp=[25.0, 24.5, 24.0], salt=[35.1, 35.2, 35.3]),
    dict(station=12, when="2026-10-25T01:30", lat=-40.0, lon=150.0, z=[5, 15],
         temp=[12.0, 11.5], basin="pacific", z_units="meters"),
    dict(station=13, when="2026-10-31T23:00", lat=0.5, lon=60.0, z=[1],
         temp=[28.0], salt=[34.0], basin="indian"),
]  # fmt: skip
WEEK2 = [
    dict(station=21, when="2026-11-02T12:00", lat=20.0, lon=-60.0, z=[0, 50],
         temp=[27.0, 20.0], salt=[36.0, 36.1]),
]  # fmt: skip


@pytest.fixture
def archive(tmp_path, monkeypatch):
    """Two published weeks, served from a local directory."""
    files = {
        p.name: p
        for p in (
            week_tarball(tmp_path / "src", "2026-10-25", WEEK1),
            week_tarball(tmp_path / "src", "2026-11-01", WEEK2),
        )
    }
    listing = "".join(f'<a href="{n}">{n}</a>' for n in sorted(files)).encode()
    monkeypatch.setattr(gtspp, "read_bytes", lambda url, **kw: listing)

    def fake_download(url, dest, **kw):
        dest = pathlib.Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(files[url.rsplit("/", 1)[-1]], dest)
        return dest

    monkeypatch.setattr(gtspp, "download_one", fake_download)
    return files


def test_weeks_run_sunday_to_saturday():
    assert week_start(pd.Timestamp("2026-10-25")) == pd.Timestamp("2026-10-25")
    assert week_start(pd.Timestamp("2026-10-31T23:00")) == pd.Timestamp("2026-10-25")
    assert tarball_name(pd.Timestamp("2026-10-25")) == "gtspp4_rt_nc_20261025-20261031.tgz"
    assert settled(pd.Timestamp("2026-10-25"), now=pd.Timestamp("2026-11-06"))
    assert not settled(pd.Timestamp("2026-10-25"), now=pd.Timestamp("2026-11-05T23:00"))


def test_listing_finds_the_tarballs():
    html = '<a href="gtspp4_rt_nc_20261101-20261107.tgz">x</a> <a href="?C=N">'
    assert parse_listing(html) == ["gtspp4_rt_nc_20261101-20261107.tgz"]


def test_read_profile_keeps_flags_codes_and_history(tmp_path):
    path = tmp_path / "atlantic/2026/10/gtspp_11_b3_101.nc"
    station_file(path, **WEEK1[0])
    fields, levels = read_profile(path, "atlantic/2026/10/gtspp_11_b3_101.nc")
    assert fields["time"] == np.datetime64("2026-10-27T06:00", "ns")
    assert fields["gtspp_station_id"] == 11 and fields["data_type"] == "B3"
    assert fields["basin"] == "atlantic" and fields["prof_type"] == "TEMP,PSAL"
    assert fields["surface_codes"] == "PLAT=99PF;WMO$=3902843"
    assert fields["history"] == "ME|JVFM|20261028"
    assert fields["z_units"] == "decibars"
    np.testing.assert_array_equal(levels["temperature"], np.float32([25.0, 24.5, 24.0]))
    np.testing.assert_array_equal(levels["temperature_quality_flag"], [2, 2, 2])


def test_a_week_is_written_once_ordered_by_time(local_config, archive):
    provider = GTSPPRealtimeProvider()
    it = pd.Timestamp("2026-10-25")
    assert provider.run_partition(it)
    assert not provider.run_partition(it)
    out = open_gtspp("2026-10-25", "2026-11-01", repo=provider.get_icechunk_repo())
    np.testing.assert_array_equal(out["gtspp_station_id"].values, [12, 11, 13])
    np.testing.assert_array_equal(out["profile_level_count"].values, [2, 3, 1])
    np.testing.assert_array_equal(out["profile_level_start"].values, [0, 2, 5])
    np.testing.assert_array_equal(out["z_units"].values, ["meters", "decibars", "decibars"])
    # The pacific profile has no salinity: NaN values and a fill flag.
    assert np.isnan(out["salinity"].values[:2]).all()
    np.testing.assert_allclose(out["salinity"].values[2:5], [35.1, 35.2, 35.3], rtol=1e-6)
    np.testing.assert_allclose(out["temperature"].values, [12, 11.5, 25, 24.5, 24, 28])
    assert out.attrs["license"].startswith("Public domain")


def test_a_second_week_appends_after_the_first(local_config, archive):
    provider = GTSPPRealtimeProvider()
    provider.run_partition(pd.Timestamp("2026-10-25"))
    provider.run_partition(pd.Timestamp("2026-11-03"))  # any day of the week
    repo = provider.get_icechunk_repo()
    second = open_gtspp("2026-11-01", "2026-11-08", repo=repo)
    np.testing.assert_array_equal(second["gtspp_station_id"].values, [21])
    np.testing.assert_allclose(second["temperature"].values, [27.0, 20.0])
    np.testing.assert_array_equal(second["profile_level_start"].values, [0])
    both = open_gtspp("2026-10-27", "2026-11-03", bbox=(-70, 0, 0, 30), repo=repo)
    np.testing.assert_array_equal(both["gtspp_station_id"].values, [11, 21])
    np.testing.assert_allclose(both["z"].values, [0, 10, 20, 0, 50])
    assert sorted(provider.missing_timesteps(pd.DatetimeIndex(["2026-10-25", "2026-11-08"]))) == [
        pd.Timestamp("2026-11-08")
    ]


def test_weeks_not_due_aged_out_or_missing(local_config, archive, monkeypatch):
    provider = GTSPPRealtimeProvider()
    monkeypatch.setattr(
        gtspp, "settled", lambda start, now=None: start < pd.Timestamp("2026-11-15")
    )
    assert provider.fetch(pd.Timestamp("2026-11-15")) == []  # not due
    assert provider.fetch(pd.Timestamp("2026-05-03")) == []  # older than the oldest listed
    with pytest.raises(FileNotFoundError, match="not published"):
        provider.fetch(pd.Timestamp("2026-11-08"))
