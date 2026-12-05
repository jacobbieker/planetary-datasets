"""Offline tests for the OceanSITES store: the GDAC index and downloads are faked.

The synthetic files follow layouts seen on the GDAC: variables on
(TIME, DEPTH, LATITUDE, LONGITUDE) with size-one positions (TAO, IMOS), one vertical axis
per variable (PAPA's DEPTH_TEMP, DEPTH_PSAL), HEIGHT above the surface (TAO met), a
single-cast bottle file on DEPTH alone (BATS), per-value data modes (``_DM``) and fills.
"""

from __future__ import annotations

import os
import pathlib
import shutil

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import oceansites
from planetary_datasets.providers.observations.oceansites import (
    BASE_URL,
    FIRST_YEAR,
    FLAG_FILL,
    OceanSITESProvider,
    file_year,
    open_oceansites,
    parse_index,
    read_file,
    settled,
    wanted,
)

EPOCH = pd.Timestamp("1950-01-01")
TIME_ATTRS = {"units": "days since 1950-01-01T00:00:00Z", "axis": "T"}


def days(*stamps: str) -> np.ndarray:
    return np.array([(pd.Timestamp(s) - EPOCH) / pd.Timedelta(1, "D") for s in stamps])


def _write(ds: xr.Dataset, path: pathlib.Path) -> pathlib.Path:
    encoding = {n: {"_FillValue": v.attrs.pop("_FillValue", None)} for n, v in ds.variables.items()}
    ds.to_netcdf(path, encoding=encoding, format="NETCDF4")
    return path


def mooring(path, stamps, temps, site="T0N110W", mode="D") -> pathlib.Path:
    """Two depths, size-one LATITUDE/LONGITUDE dims, a _DM code and a variable on time only."""
    n = len(stamps)
    fill = np.float32(1e35)
    grid = np.where(np.isnan(temps), fill, temps).astype("float32")[:, :, None, None]
    dims4 = ("TIME", "DEPTH", "LATITUDE", "LONGITUDE")
    variables = {
        "TIME": ("TIME", days(*stamps), TIME_ATTRS),
        "DEPTH": ("DEPTH", np.array([1.0, 10.0], "float32"), {"positive": "down"}),
        "LATITUDE": ("LATITUDE", np.array([0.0], "float32")),
        "LONGITUDE": ("LONGITUDE", np.array([-110.0], "float32")),
        "TEMP": (dims4, grid, {"_FillValue": fill, "units": "degree_Celsius"}),
        "TEMP_QC": (dims4, np.ones(grid.shape, "int8"), {"_FillValue": np.int8(-128)}),
        "TEMP_DM": (("TIME", "DEPTH"), np.full((n, 2), b"D", dtype="S1")),
        "BATV": ("TIME", np.linspace(12.0, 11.5, n).astype("float32"), {"units": "V"}),
    }
    attrs = {
        "site_code": site,
        "platform_code": site,
        "wmo_platform_code": "32323",
        "data_mode": mode,
        "license": "Follows CLIVAR standards",
        "principal_investigator": "Someone",
    }
    return _write(xr.Dataset(variables, attrs=attrs), path)


def papa(path, stamps) -> pathlib.Path:
    """Per-variable depth axes at the same 1 m, and air temperature on HEIGHT (up)."""
    n = len(stamps)
    variables = {
        "TIME": ("TIME", days(*stamps), TIME_ATTRS),
        "DEPTH_TEMP": ("DEPTH_TEMP", np.array([1.0], "float32")),
        "DEPTH_PSAL": ("DEPTH_PSAL", np.array([1.0], "float32")),
        "HEIGHT": ("HEIGHT", np.array([3.0], "float32"), {"positive": "up"}),
        "LATITUDE": ("LATITUDE", np.array([50.1], "float32")),
        "LONGITUDE": ("LONGITUDE", np.array([-144.8], "float32")),
        "TEMP": (("TIME", "DEPTH_TEMP"), np.full((n, 1), 9.5, "float32")),
        "PSAL": (("TIME", "DEPTH_PSAL"), np.full((n, 1), 32.75, "float32")),
        "AIRT": (("TIME", "HEIGHT"), np.full((n, 1), 8.25, "float32")),
    }
    return _write(xr.Dataset(variables, attrs={"site_code": "PAPA", "data_mode": "D"}), path)


def bottle(path, stamp) -> pathlib.Path:
    """One cast: TIME of one, values on DEPTH only, float64."""
    variables = {
        "TIME": ("TIME", days(stamp), TIME_ATTRS),
        "DEPTH": ("DEPTH", np.array([1.7, 20.5, 40.2], "float32")),
        "LATITUDE": ("LATITUDE", np.array([31.89], "float32")),
        "LONGITUDE": ("LONGITUDE", np.array([-64.24], "float32")),
        "ALK": ("DEPTH", np.array([2380.5, -999.0, 2390.25]), {"_FillValue": -999.0}),
        "ALK_QC": ("DEPTH", np.array([1, 9, 1], "int8")),
    }
    return _write(xr.Dataset(variables, attrs={"site_code": "BATS", "data_mode": "D"}), path)


# --- the file reader --------------------------------------------------------------------


def test_read_mooring(tmp_path):
    path = mooring(tmp_path / "OS_T0N110W_X_D_TEMP.nc", ["2010-01-01", "2010-01-01T01"],
                   np.array([[20.5, 19.0], [np.nan, 18.5]]))  # fmt: skip
    columns, record = read_file(path, name="T0N110W/OS_T0N110W_X_D_TEMP.nc")
    # Per time: depth 1, depth 10, and BATV at NaN depth (the file has two depths); the
    # second time measured nothing at 1 m, so that row is dropped.
    order = np.lexsort((np.nan_to_num(columns["depth"], nan=-1), columns["time"]))
    temp = columns["TEMP"][order]
    np.testing.assert_array_equal(columns["depth"][order], [np.nan, 1.0, 10.0, np.nan, 10.0])
    np.testing.assert_array_equal(temp, np.array([np.nan, 20.5, 19.0, np.nan, 18.5], "float32"))
    np.testing.assert_array_equal(columns["TEMP_DM"][order][1], ord("D"))
    assert columns["TEMP_QC"][order][0] == FLAG_FILL
    np.testing.assert_array_equal(columns["latitude"], 0.0)
    assert record["file_name"] == "T0N110W/OS_T0N110W_X_D_TEMP.nc"
    assert record["wmo_platform_code"] == "32323"
    assert '"TEMP": "degree_Celsius"' in record["units"]


def test_read_merges_variable_depth_axes_and_heights(tmp_path):
    columns, _ = read_file(papa(tmp_path / "OS_PAPA_D_SALT.nc", ["2008-06-11T08", "2008-06-11T09"]))
    assert len(columns["time"]) == 4  # (t, 1 m) with TEMP and PSAL, (t, -3 m) with AIRT
    at_1m = columns["depth"] == 1.0
    np.testing.assert_array_equal(columns["TEMP"][at_1m], np.float32(9.5))
    np.testing.assert_array_equal(columns["PSAL"][at_1m], np.float32(32.75))
    np.testing.assert_array_equal(columns["AIRT"][columns["depth"] == -3.0], np.float32(8.25))


def test_read_bottle_cast(tmp_path):
    columns, _ = read_file(bottle(tmp_path / "OS_BATS_D_BTL.nc", "1990-01-31T12:13"))
    np.testing.assert_array_equal(columns["depth"], np.array([1.7, 40.2], "float32"))  # one empty
    np.testing.assert_array_equal(columns["ALK"], [2380.5, 2390.25])
    assert columns["time"][0] == np.datetime64("1990-01-31T12:13", "ns")


def test_index_years_and_selection():
    text = (
        "#header\n"
        "DATA/NTAS/OS_NTAS_2001_D_M.nc,x,2001-03-01T00:00:00Z,2002-01-01T00:00:00Z,"
        "1,1,1,1,0,0,P1Y,123,a,b,D,TEMP\n"
        "DATA/LOCO/OS_LMC4_200503_ADCP_top.nc,x,0105-03-09T10:00:00Z,0106-03-23Z,"
        "1,1,1,1,0,0,P1Y,456,a,b,D,UCUR\n"
        "broken line\n"
        "DATA_GRIDDED/X/OS_X_GRD.nc,x,2010-01-01Z,2011-01-01Z,1,1,1,1,0,0,P1Y,1,a,b,D,T\n"
    )
    index = parse_index(text)
    assert list(index["file"]) == [
        "DATA/NTAS/OS_NTAS_2001_D_M.nc",
        "DATA/LOCO/OS_LMC4_200503_ADCP_top.nc",
    ]
    assert list(index["site"]) == ["NTAS", "LOCO"]
    assert file_year(index["file"][0], index["start"][0]) == 2001
    assert file_year(index["file"][1], index["start"][1]) == 2005  # from the name
    assert file_year("DATA/X/OS_X_D_M.nc", "") == FIRST_YEAR
    assert not wanted("DATA/ALOHA/OS_ACO_20231128-00-08_D_ADP5-4726m.nc")
    assert not wanted("DATA/ALOHA/OS_ACO_20110613-08-16_P_CTD3-4726m.nc")
    assert wanted("DATA/ALOHA/OS_ACO_20110613_D_CTD23-4726m.nc")
    assert settled(2024, now=pd.Timestamp("2025-02-01"))
    assert not settled(2024, now=pd.Timestamp("2025-01-15"))


# --- the provider, against a local store --------------------------------------------------


@pytest.fixture
def gdac(tmp_path, monkeypatch):
    """A fake GDAC: an index of files under ``DATA/`` served from ``tmp_path/gdac``."""
    root = tmp_path / "gdac"
    root.mkdir()
    entries: list[str] = []
    downloads: list[str] = []

    def add(relative: str, start: str, make) -> None:
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        make(path)
        entries.append(f"{relative},x,{start},{start},0,0,0,0,0,0,P1D,1,a,b,D,TEMP")

    def read_bytes(url, **kwargs):
        return ("#index\n" + "\n".join(entries) + "\n").encode()

    def download(url, temp_dir):
        downloads.append(url)
        dest = pathlib.Path(temp_dir) / url.rsplit("/", 1)[-1]
        shutil.copy(root / url.removeprefix(BASE_URL + "/"), dest)
        return dest

    monkeypatch.setattr(oceansites, "read_bytes", read_bytes)
    monkeypatch.setattr(oceansites, "_download", download)
    add.downloads = downloads
    return add


def _populate(gdac):
    first = np.array([[20.5, 19.0], [21.0, 18.5]])
    gdac("DATA/T0N110W/OS_T0N110W_A_D_TEMP.nc", "2010-01-01T00:00:00Z",
         lambda p: mooring(p, ["2010-01-01", "2010-01-01T01"], first))  # fmt: skip
    gdac("DATA/T0N110W/OS_T0N110W_B_R_TEMP.nc", "2010-06-01T00:00:00Z",
         lambda p: mooring(p, ["2010-06-01"], np.array([[22.0, 20.0]]), mode="R"))  # fmt: skip
    gdac("DATA/PAPA/OS_PAPA_2010_D_SALT.nc", "2010-03-01T00:00:00Z",
         lambda p: papa(p, ["2010-03-01T08"]))  # fmt: skip
    gdac("DATA/BATS/OS_BATS_2011_D_BTL.nc", "2011-01-31T00:00:00Z",
         lambda p: bottle(p, "2011-01-31T12:13"))  # fmt: skip
    gdac("DATA/ALOHA/OS_ACO_20100101-00-08_D_ADP5-4726m.nc", "2010-01-01T00:00:00Z",
         lambda p: p.write_bytes(b"not read"))  # fmt: skip


def test_year_partition_writes_sites_and_is_idempotent(local_config, gdac):
    _populate(gdac)
    provider = OceanSITESProvider()
    assert provider.run_partition(pd.Timestamp("2010-01-01"))
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2010"}
    assert multidim.ledger(repo, "T0N110W") == {"2010#0"}
    assert not any("ADP5" in u or "BATS" in u for u in gdac.downloads)

    out = open_oceansites("2010-01-01", "2011-01-01", repo=repo)
    assert sorted(out) == ["PAPA", "T0N110W"]
    tao = out["T0N110W"]
    temps = tao["TEMP"].values[~np.isnan(tao["TEMP"].values)]
    np.testing.assert_array_equal(np.sort(temps), [18.5, 19.0, 20.0, 20.5, 21.0, 22.0])
    assert set(tao["data_mode"].values) == {"D", "R"}
    assert tao["file_name"].values[0] == "T0N110W/OS_T0N110W_A_D_TEMP.nc"
    store = xr.open_zarr(repo.readonly_session("main").store, group="T0N110W", consolidated=False)
    assert store.sizes["file"] == 2
    assert "license" in store.attrs
    one_hour = open_oceansites("2010-01-01T01:00", "2010-01-01T02:00", site="T0N110W", repo=repo)
    assert one_hour["T0N110W"].sizes["observation"] == 3  # two depths and BATV

    gdac.downloads.clear()
    assert not provider.run_partition(pd.Timestamp("2010-01-01"))
    assert gdac.downloads == []

    assert provider.run_partition(pd.Timestamp("2011-01-01"))
    bats = open_oceansites("2011-01-01", "2012-01-01", site="BATS", repo=repo)["BATS"]
    np.testing.assert_array_equal(bats["ALK"].values, [2380.5, 2390.25])
    assert multidim.ledger(repo) == {"2010", "2011"}


def test_interrupted_year_resumes_by_batch(local_config, gdac, monkeypatch):
    _populate(gdac)
    provider = OceanSITESProvider()
    provider.batch_files = 1
    real = oceansites.read_file
    calls = {"n": 0}

    def flaky(path, name=None):
        if "_B_R_" in str(path) and calls["n"] == 0:
            calls["n"] += 1
            raise RuntimeError("connection dropped")
        return real(path, name=name)

    monkeypatch.setattr(oceansites, "read_file", flaky)
    with pytest.raises(RuntimeError):
        provider.run_partition(pd.Timestamp("2010-01-01"))
    repo = provider.get_icechunk_repo()
    assert "2010" not in multidim.ledger(repo)
    assert provider.run_partition(pd.Timestamp("2010-01-01"))
    tao = open_oceansites("2010-01-01", "2011-01-01", site="T0N110W", repo=repo)["T0N110W"]
    assert tao.sizes["observation"] == 9  # 2 times x 3 + 1 time x 3, nothing twice
    assert multidim.ledger(repo, "T0N110W") == {"2010#0", "2010#1"}


def test_unsettled_year_does_nothing(local_config, gdac):
    provider = OceanSITESProvider()
    this_year = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize().replace(month=1, day=1)
    assert provider.fetch(this_year) == []
    assert not provider.run_partition(this_year)


@pytest.mark.integration
@pytest.mark.skipif(not os.environ.get("RUN_INTEGRATION"), reason="reads the GDAC")
def test_real_index_and_file(tmp_path):
    """The real index parses, and one small real file reads into rows."""
    provider = OceanSITESProvider()
    index = provider.index()
    assert len(index) > 50_000
    small = index[index["file"].str.contains("_BTL") & (index["size"] < 50_000)].iloc[0]
    path = oceansites._download(f"{BASE_URL}/{small['file']}", tmp_path)
    columns, record = read_file(path, name=small["file"].removeprefix("DATA/"))
    assert len(columns["time"]) > 0
    assert record["file_name"].startswith(small["site"])


def test_a_time_past_the_datetime64_range_after_the_epoch_is_dropped():
    """Within range as an offset but not once the epoch is added: NaT, not an overflow."""
    days = 9.1999e15 / 86400e3
    variable = xr.Variable(("TIME",), [1.0, days], attrs={"units": "days since 2000-01-01"})
    times = oceansites._times(variable)
    assert times[0] == np.datetime64("2000-01-02", "ns")
    assert np.isnat(times[1])


def test_times_out_of_the_datetime64_range_are_dropped_without_a_cast():
    """FRAM F10-11 has TIME back to year 18 (days since 1950): NaT, not an overflow.

    The earlier bound was in microseconds, so such a time reached the ms -> ns cast, whose
    OverflowError segfaults numpy 2.5.3.
    """
    attrs = {"units": "days since 1950-01-01T00:00:00Z", "_FillValue": 99999.0}
    days = [-705570.5416666666, 22825.416666666628, 99999.0, np.nan, -100000.0, 113000.0]
    times = oceansites._times(xr.Variable(("TIME",), days, attrs=attrs))
    epoch = np.datetime64("1950-01-01", "D")
    assert np.isnat(times[0])
    assert times[1] == np.datetime64("2012-06-29T10:00", "ns")
    assert np.isnat(times[2]) and np.isnat(times[3]) and np.isnat(times[4])
    assert times[5] == (epoch + np.timedelta64(113000, "D")).astype("datetime64[ns]")
    assert times.dtype == np.dtype("datetime64[ns]")
