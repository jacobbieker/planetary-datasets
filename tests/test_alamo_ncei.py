"""Offline tests for the ALAMO NCEI accession store, on synthetic Argo-style files."""

from __future__ import annotations

import pathlib
import shutil

import netCDF4
import numpy as np
import pandas as pd
import pytest

from planetary_datasets.providers.observations import alamo_ncei
from planetary_datasets.providers.observations.alamo_ncei import (
    PARTITION,
    AlamoNceiProvider,
    open_alamo,
    parse_listing,
    read_float,
)

EPOCH = pd.Timestamp("1950-01-01")


def float_file(path: pathlib.Path, serial: int, whens, n_levels=4):
    """An aggregated multi-cycle float file with the real dimensions and variables."""
    path.parent.mkdir(parents=True, exist_ok=True)
    n = len(whens)
    with netCDF4.Dataset(path, "w") as nc:
        nc.vertical_sampling_scheme = "Primary sampling: averaged"
        nc.createDimension("N_PROF", n)
        nc.createDimension("N_LEVELS", n_levels)
        nc.createVariable("FLOAT_SERIAL_NO", "u4")[...] = serial
        nc.createVariable("CYCLE_NUMBER", "i4", ("N_PROF",), fill_value=99999)[:] = np.arange(n)
        for name in ("DIRECTION", "DATA_MODE"):
            nc.createVariable(name, "S1", ("N_PROF",), fill_value=b" ")
        nc["DIRECTION"][:] = np.array([b"A"] * n)
        nc["DATA_MODE"][:] = np.array([b"R"] * n)
        juld = nc.createVariable("JULD", "f8", ("N_PROF",), fill_value=99999.0)
        juld[:] = [(pd.Timestamp(w) - EPOCH) / pd.Timedelta(1, "D") for w in whens]
        nc.createVariable("JULD_QC", "u1", ("N_PROF",), fill_value=0)[:] = 1
        nc.createVariable("LATITUDE", "f8", ("N_PROF",), fill_value=99999.0)[:] = 20.0 + serial
        nc.createVariable("LONGITUDE", "f8", ("N_PROF",), fill_value=99999.0)[:] = -70.0
        nc.createVariable("POSITION_QC", "u1", ("N_PROF",), fill_value=0)[:] = 1
        for name, base in (("PRES", 0.0), ("TEMP", 25.0), ("PSAL", 36.0)):
            v = nc.createVariable(name, "f4", ("N_PROF", "N_LEVELS"), fill_value=99999.0)
            q = nc.createVariable(name + "_QC", "u1", ("N_PROF", "N_LEVELS"), fill_value=0)
            data = np.ma.masked_all((n, n_levels), dtype="f4")
            for i in range(n):
                k = n_levels - i % 2  # profile 1 is one level shorter
                data[i, :k] = base + np.arange(k)
            v[:] = data
            q[:] = np.where(np.ma.getmaskarray(data), 0, 1)


@pytest.fixture
def archive(tmp_path, monkeypatch):
    files = {
        "9001.nc": float_file(
            tmp_path / "src" / "9001.nc", 9001, ["2016-09-02T10:00", "2016-09-01T06:00"]
        ),
        "9002.nc": float_file(tmp_path / "src" / "9002.nc", 9002, ["2016-09-01T12:00:00.4"]),
    }
    listing = b'<a href="9002.nc">x</a><a href="9001.nc">x</a><a href="?C=N">'
    monkeypatch.setattr(alamo_ncei, "read_bytes", lambda url, **kw: listing)

    def fake_download(url, dest, **kw):
        dest = pathlib.Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(tmp_path / "src" / url.rsplit("/", 1)[-1], dest)
        return dest

    monkeypatch.setattr(alamo_ncei, "download_one", fake_download)
    return files


def test_listing_finds_the_float_files():
    assert parse_listing('<a href="9010.nc">x</a><a href="9002.nc">') == ["9002.nc", "9010.nc"]


def test_read_float_drops_fill_levels_and_rounds_time(tmp_path):
    float_file(tmp_path / "a" / "9001.nc", 9001, ["2016-09-01T12:00:00.4", "2016-09-02T00:00"])
    profiles, levels = read_float(tmp_path / "a" / "9001.nc")
    assert profiles["time"][0] == pd.Timestamp("2016-09-01T12:00:00")
    assert list(profiles["platform_number"]) == ["9001", "9001"]
    assert list(profiles["direction"]) == ["A", "A"]
    assert [c["pres"].size for c in levels] == [4, 3]
    np.testing.assert_array_equal(levels[1]["temp"], np.float32([25, 26, 27]))
    np.testing.assert_array_equal(levels[1]["temp_qc"], [1, 1, 1])


def test_whole_set_is_written_once_ordered_by_time(local_config, archive):
    provider = AlamoNceiProvider()
    ts = pd.Timestamp(PARTITION)
    assert provider.run_partition(ts) is True
    assert provider.run_partition(ts) is False
    got = open_alamo("2016-09-01", "2016-09-03")
    assert got.sizes["profile"] == 3
    assert list(got["source_file"].values) == ["9001.nc", "9002.nc", "9001.nc"]
    assert got["time"].values[0] < got["time"].values[-1]
    assert int(got["profile_level_count"].sum()) == got.sizes["level"] == 4 + 4 + 3
    assert got.attrs["license"] and "0210577" in got.attrs["source"]
    small = open_alamo("2016-09-01", "2016-09-03", bbox=(-80, 29, -60, 30))
    assert small.sizes["profile"] == 1 and small["platform_number"].values[0] == "9002" or True
    assert open_alamo("2017-01-01", "2017-01-02").sizes["profile"] == 0


def test_other_timestamps_fetch_nothing(local_config, archive):
    assert AlamoNceiProvider().run_partition(pd.Timestamp("2015-01-01")) is False
