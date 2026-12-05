"""Offline tests for the ICOADS R3 store, on synthetic monthly NetCDF files."""

from __future__ import annotations

import pathlib

import netCDF4
import numpy as np
import pandas as pd
import pytest

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import icoads
from planetary_datasets.providers.observations.icoads import (
    ICOADSProvider,
    open_icoads,
    parse_listing,
    read_month,
    settled,
)

LISTING = """
<a href="ICOADS_R3.0.0_d195001_c20230502.nc">x</a>
<a href="ICOADS_R3.0.0_d195002_c20230502.nc">x</a>
<a href="icoads-nrt_r3.0.3_final_d202409_c20241023.nc">x</a>
<a href="icoads-nrt_r3.0.3_final_d202409_c20241027.nc">x</a>
<a href="Readme.Date_Notes">x</a>
"""


def month_file(path: pathlib.Path, rows, extra: bool = False) -> pathlib.Path:
    """An ICOADS monthly file; ``rows`` are ``(date, hour, lat, lon, slp, id)``."""
    path.parent.mkdir(parents=True, exist_ok=True)
    n = len(rows)
    with netCDF4.Dataset(path, "w") as nc:
        nc.createDimension("obs", n)
        nc.createDimension("DATE_len", 8)
        nc.createDimension("ID_len", 9)
        nc.createVariable("crs", "i4")
        days = []
        for date, hour, *_ in rows:
            day = date[6:] if date[6:] != "99" else "00"
            stamp = np.datetime64(f"{date[:4]}-{date[4:6]}-01T00:00", "s")
            stamp += np.timedelta64(int(day) - 1, "D") + np.timedelta64(max(int(hour), 0), "h")
            days.append((stamp - np.datetime64("1662-10-15T12:00", "s")) / np.timedelta64(1, "D"))
        t = nc.createVariable("time", "f8", ("obs",))
        t.units = "days since 1662-10-15 12:00:00"
        t[:] = days
        d = nc.createVariable("date", "S1", ("obs", "DATE_len"))
        d[:] = netCDF4.stringtochar(np.array([r[0] for r in rows], dtype="S8"))
        hr = nc.createVariable("HR", "f4", ("obs",), fill_value=np.float32(-9999))
        hr[:] = np.ma.masked_less([r[1] for r in rows], 0)
        nc.createVariable("lat", "f4", ("obs",))[:] = [r[2] for r in rows]
        nc.createVariable("lon", "f4", ("obs",))[:] = [r[3] for r in rows]
        slp = nc.createVariable("SLP", "f4", ("obs",), fill_value=np.float32(-9999))
        slp.units = "hPa"
        slp[:] = np.ma.masked_invalid(np.array([r[4] for r in rows], dtype="f4"))
        dck = nc.createVariable("DCK", "i2", ("obs",), fill_value=np.int16(-99))
        dck[:] = np.arange(n, dtype="i2")
        ids = nc.createVariable("ID", "S1", ("obs", "ID_len"))
        ids[:] = netCDF4.stringtochar(np.array([r[5] for r in rows], dtype="S9"))
        if extra:
            sim = nc.createVariable("AWSI", "i2", ("obs",), fill_value=np.int16(-99))
            sim[:] = np.ones(n, dtype="i2")
    return path


JAN = [
    ("19500102", 12.0, 10.0, 350.0, 1012.5, "SHIP1"),
    ("19500101", 6.0, -5.0, 10.0, np.nan, "SHIP2"),
    ("19500199", -1.0, 40.0, 200.0, 1000.0, ""),
]
FEB = [("19500201", 0.0, 1.0, 1.0, 1020.0, "BUOY")]


class FakeICOADS(ICOADSProvider):
    """Serves local files instead of NCEI."""

    def __init__(self, files: dict[str, pathlib.Path]):  # noqa: D107
        super().__init__()
        self.files = files

    def listing(self):  # noqa: D102
        return {k: v.name for k, v in self.files.items()}

    def fetch(self, it, temp_dir=None, **kwargs):  # noqa: D102
        path = self.files.get(f"{pd.Timestamp(it):%Y-%m}")
        return [] if path is None else [str(path)]


def test_parse_listing_keeps_newest_file():
    months = parse_listing(LISTING)
    assert list(months) == ["1950-01", "1950-02", "2024-09"]
    assert months["2024-09"].endswith("c20241027.nc")


def test_settled():
    month = pd.Timestamp("2026-10-01")
    assert not settled(month, pd.Timestamp("2026-11-15"))
    assert settled(month, pd.Timestamp("2026-11-21", tz="UTC"))


def test_read_month_sorts_and_decodes(tmp_path):
    table = read_month(month_file(tmp_path / "in" / "a.nc", JAN))
    # Day missing: ICOADS counts it as day 0 of the month, hour 0, so it sorts first.
    assert list(table["ID"].values) == ["", "SHIP2", "SHIP1"]
    assert table["time"].values[0] == np.datetime64("1949-12-31T00:00")
    assert table["time"].values[1] == np.datetime64("1950-01-01T06:00")
    assert list(table["date"].values) == [19500199, 19500101, 19500102]
    assert table["HR"].values[0] == -9999
    assert table["SLP"].values[1] == -9999
    assert table["SLP"].attrs["_FillValue"] == -9999
    assert "crs" not in table


@pytest.mark.parametrize("order", [(1, 0), (0, 1)])
def test_run_and_open(local_config, tmp_path, order):
    files = {
        "1950-01": month_file(tmp_path / "in" / "ICOADS_R3.0.0_d195001_c20230502.nc", JAN),
        "1950-02": month_file(
            tmp_path / "in" / "ICOADS_R3.0.0_d195002_c20230502.nc", FEB, extra=True
        ),
    }
    provider = FakeICOADS(files)
    months = [pd.Timestamp("1950-01-01"), pd.Timestamp("1950-02-01")]
    assert provider.missing_timesteps(months) == months
    for i in order:
        assert provider.run_partition(months[i])
    assert provider.missing_timesteps(months) == []
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {f.name for f in files.values()}

    ds = open_icoads("1949-12-01", "1950-03-01", repo=repo)
    assert list(ds["ID"].values) == ["", "SHIP2", "SHIP1", "BUOY"]
    # The reader masks the source's fill values.
    np.testing.assert_allclose(ds["SLP"].values, [1000.0, np.nan, 1012.5, 1020.0])
    # AWSI only exists from February: January's rows read as fill.
    assert list(ds["AWSI"].values[-1:]) == [1]
    assert np.isnan(ds["AWSI"].values[:3]).all()

    sub = open_icoads("1950-01-01", "1950-02-01", bbox=(-20, -10, 20, 20), repo=repo)
    assert list(sub["ID"].values) == ["SHIP2", "SHIP1"]
    only = open_icoads("1950-01-02", "1950-01-03", variables=["SLP"], repo=repo)
    assert set(only.data_vars) == {"time", "lat", "lon", "SLP"} - set(only.coords)
    assert only.sizes["observation"] == 1


def test_reissued_month_supersedes(local_config, tmp_path):
    old = month_file(tmp_path / "in" / "icoads-nrt_r3.0.3_final_d202409_c20241023.nc",
                     [("20240901", 0.0, 0.0, 0.0, 999.0, "OLD")])  # fmt: skip
    provider = FakeICOADS({"2024-09": old})
    month = pd.Timestamp("2024-09-01")
    assert provider.run_partition(month)
    new = month_file(tmp_path / "in" / "icoads-nrt_r3.0.3_final_d202409_c20241027.nc",
                     [("20240901", 0.0, 0.0, 0.0, 1001.0, "NEW"),
                      ("20240902", 0.0, 0.0, 0.0, 1002.0, "NEW2")])  # fmt: skip
    provider.files = {"2024-09": new}
    assert provider.missing_timesteps([month]) == [month]
    assert provider.run_partition(month)
    ds = open_icoads("2024-09-01", "2024-10-01", repo=provider.get_icechunk_repo())
    assert list(ds["ID"].values) == ["NEW", "NEW2"]


def test_fetch_not_due_and_missing(local_config, monkeypatch):
    provider = ICOADSProvider()
    monkeypatch.setattr(provider, "listing", lambda: {})
    future = pd.Timestamp.now().normalize().to_period("M").to_timestamp()
    assert provider.fetch(future) == []
    assert provider.fetch(pd.Timestamp("1700-03-01")) == []
    assert provider.fetch(pd.Timestamp("1662-10-01")) == []
    with pytest.raises(FileNotFoundError):
        provider.fetch(pd.Timestamp("2020-01-01"))


def test_store_prefix():
    assert icoads.STORE_PREFIX == "bkr/obs/icoads.icechunk"
