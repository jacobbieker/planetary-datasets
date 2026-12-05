"""Offline tests for the GTMBA store: listings and files are served by fakes."""

from __future__ import annotations

import os
import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import gtmba
from planetary_datasets.providers.observations.gtmba import (
    GTMBAProvider,
    combine,
    open_gtmba,
    parse_long_name,
    parse_tao_name,
    read_file,
    select_files,
)

EPOCH = pd.Timestamp("1950-01-01")


def days(times) -> np.ndarray:
    """Times as days since 1950, as the files store them."""
    return ((pd.DatetimeIndex(times) - EPOCH) / pd.Timedelta(days=1)).to_numpy("float64")


def pmel_file(path: pathlib.Path, times, temp, qc, dm, wspd) -> None:
    """A format 1.2 (PIRATA/RAMA/TRITON) file: TEMP at two depths and WSPD at 4 m."""
    shape = (len(times), 2, 1, 1)
    fill = np.float32(1e35)
    ds = xr.Dataset(
        {
            "TEMP": (("TIME", "DEPTH", "LATITUDE", "LONGITUDE"), np.reshape(temp, shape)),
            "TEMP_QC": (("TIME", "DEPTH", "LATITUDE", "LONGITUDE"), np.reshape(qc, shape)),
            "TEMP_DM": (("TIME", "DEPTH", "LATITUDE", "LONGITUDE"), np.reshape(dm, shape)),
            "WSPD": (
                ("TIME", "HEIGHTWIND", "LATITUDE", "LONGITUDE"),
                np.reshape(wspd, (len(times), 1, 1, 1)),
            ),
        },
        coords={
            "TIME": ("TIME", days(times), {"units": "days since 1950-01-01T00:00:00Z"}),
            "DEPTH": ("DEPTH", np.array([1.0, 20.0], "float32"), {"positive": "down"}),
            "HEIGHTWIND": ("HEIGHTWIND", np.array([4.0], "float32"), {"positive": "up"}),
            "LATITUDE": ("LATITUDE", np.array([2.0], "float32")),
            "LONGITUDE": ("LONGITUDE", np.array([-10.0], "float32")),
        },
        attrs={"format_version": "1.2", "data_mode": "D"},
    )
    ds["TEMP"].attrs.update(
        units="degree_Celsius", long_name="sea temperature", _FillValue=fill,
        ancillary_variables="TEMP_QC TEMP_DM",
    )  # fmt: skip
    ds["TEMP_QC"].attrs["_FillValue"] = np.int8(-128)
    ds["WSPD"].attrs.update(units="meters/second", _FillValue=fill)
    for name in ds.data_vars:
        ds[name].encoding["_FillValue"] = ds[name].attrs.pop("_FillValue", None)
    ds.to_netcdf(path)


def tao_file(path: pathlib.Path, times, values, qc, name="TEMP", dm=b"D") -> None:
    """A format 1.3 (TAO) file: one variable at one depth."""
    ds = xr.Dataset(
        {
            name: (("TIME", "DEPTH"), np.reshape(np.float32(values), (-1, 1))),
            f"{name}_QC": (("TIME", "DEPTH"), np.reshape(np.int8(qc), (-1, 1))),
            f"{name}_DM": (("TIME", "DEPTH"), np.full((len(times), 1), dm, "S1")),
        },
        coords={
            "TIME": ("TIME", days(times), {"units": "days since 1950-01-01T00:00:00Z"}),
            "DEPTH": ("DEPTH", np.array([1.0], "float32"), {"positive": "down"}),
            "LATITUDE": ("LATITUDE", np.array([0.0], "float32")),
            "LONGITUDE": ("LONGITUDE", np.array([-140.0], "float32")),
        },
        attrs={"format_version": "1.3", "data_mode": dm.decode()},
    )
    ds[name].attrs.update(units="degree_Celsius", ancillary_variables=f"{name}_QC {name}_DM")
    ds[name].encoding["_FillValue"] = np.float32(-999)
    ds[f"{name}_QC"].encoding["_FillValue"] = np.int8(-1)
    ds.to_netcdf(path)


def test_file_names():
    """TAO and long-series file names give site, mode, product and resolution."""
    tao = parse_tao_name("OS_T0N140W_DM370A-20200321_D_CURR_hourly.nc")
    assert (tao.site, tao.deployment, tao.mode, tao.product, tao.minutes) == (
        "0n140w", "DM370A", "D", "CURR", 60,
    )  # fmt: skip
    assert tao.start == pd.Timestamp("2020-03-21")
    assert tao.url.endswith("/DATA/T0N140W/OS_T0N140W_DM370A-20200321_D_CURR_hourly.nc")
    assert parse_tao_name("OS_T0N140W_CA020-20160228_D_ADCP.nc").minutes == 0
    long = parse_long_name("RAMA", "OS_1.5s90e_200110_M_TVSM_hr.nc")
    assert (long.site, long.mode, long.product, long.minutes) == ("1.5s90e", "M", "TVSM", 60)
    assert long.start == pd.Timestamp("2001-10-01") and long.rank == 2
    assert parse_long_name("PIRATA", "OS_0n23w_199903_D_SW_LW_2m.nc").product == "SW_LW"
    assert parse_tao_name("index.html") is None


def test_select_files():
    """Delayed-mode first, finest resolution, recent deployments, no daily files."""
    names = [
        "OS_T0N140W_DM1A-20200101_D_TEMP_10min.nc",
        "OS_T0N140W_DM1A-20200101_R_TEMP_10min.nc",  # D exists: not read
        "OS_T0N140W_DM1A-20200101_R_RAIN_10min.nc",  # no D: read
        "OS_T0N140W_DM1A-20200101_D_CURR_20min.nc",
        "OS_T0N140W_DM1A-20200101_D_CURR_hourly.nc",  # coarser: not read
        "OS_T0N140W_DM1A-20200101_D_MET_10min.nc",  # repeats AIRT/RH/WIND
        "OS_T0N140W_DM1A-20200101_R_POS.nc",
        "OS_T0N140W_DM0A-20150101_D_TEMP_10min.nc",  # outside the window
        "OS_T0N140W_DM2A-20210101_D_TEMP_10min.nc",  # begins after the month
    ]
    files = [parse_tao_name(n) for n in names]
    files += [
        parse_long_name("PIRATA", n)
        for n in (
            "OS_2n10w_199911_D_TM_10m.nc",
            "OS_2n10w_199911_M_TVSM_hr.nc",
            "OS_2n10w_199911_M_TVSM_dy.nc",
        )
    ]  # fmt: skip
    chosen = [f.name for f in select_files(files, pd.Timestamp("2020-06-01"))]
    assert chosen == [
        "OS_2n10w_199911_D_TM_10m.nc",
        "OS_T0N140W_DM1A-20200101_D_TEMP_10min.nc",
        "OS_T0N140W_DM1A-20200101_D_CURR_20min.nc",
        "OS_T0N140W_DM1A-20200101_R_RAIN_10min.nc",
        "OS_2n10w_199911_M_TVSM_hr.nc",
    ]


def test_read_file_masks_fills_and_keeps_flags(tmp_path):
    """Fills are dropped; flags, modes and heights are kept per value."""
    times = pd.date_range("2005-01-31 23:50", periods=3, freq="10min")
    path = tmp_path / "OS_2n10w_199911_D_TM_10m.nc"
    temp = np.array([[25.5, 1e35], [25.25, 20.0], [25.0, 19.5]], "float32")
    qc = np.array([[1, -128], [1, 4], [2, 1]], "int8")
    dm = np.array([[b"D", b" "], [b"D", b"D"], [b"D", b"R"]], "S1")
    pmel_file(path, times, temp, qc, dm, np.float32([5.0, 1e35, 6.0]))
    rows, meta, info = read_file(path, pd.Timestamp("2005-02-01"), pd.Timestamp("2005-03-01"))
    assert info == {"latitude": 2.0, "longitude": -10.0, "format_version": "1.2"}
    assert meta["TEMP"]["units"] == "degree_Celsius"
    temp_rows = rows[rows["variable"] == "TEMP"]
    assert temp_rows["time"].tolist() == [times[1], times[1], times[2], times[2]]
    assert temp_rows["depth"].tolist() == [1.0, 20.0, 1.0, 20.0]
    assert temp_rows["value"].tolist() == [25.25, 20.0, 25.0, 19.5]
    assert temp_rows["qc"].tolist() == [1, 4, 2, 1]
    assert temp_rows["data_mode"].tolist() == [2, 2, 2, 0]
    wind = rows[rows["variable"] == "WSPD"]
    # The height is a negative depth; no QC variable gives -1; the fill is dropped.
    assert wind["depth"].tolist() == [-4.0] and wind["value"].tolist() == [6.0]
    assert wind["qc"].tolist() == [-1] and wind["data_mode"].tolist() == [2]


def test_combine_switches_once_to_lower_priority_data():
    """Lower-priority rows only extend a series past its better rows."""
    t = pd.date_range("2020-01-01", periods=6, freq="h")
    rows = pd.DataFrame(
        {
            "time": [t[0], t[1], t[2], t[1], t[2], t[3], t[4], t[0]],
            "site": "0n140w",
            "variable_key": ["TEMP|C"] * 7 + ["RAIN|mm"],
            "depth": np.float32([1, 1, 1, 1, 1, 1, 1, np.nan]),
            "value": np.float32([10, 11, 12, 99, 99, 13, 14, 0.5]),
            "rank": np.int8([0, 0, 0, 1, 1, 1, 1, 1]),
            "minutes": np.int16(10),
        }
    )
    out = combine(rows)
    # Rank 1 adds only rows after rank 0's last time for the same series; a series
    # with no rank 0 rows is kept whole.
    assert out["value"].tolist() == [0.5, 10, 11, 12, 13, 14]
    assert np.isnan(out["depth"].iloc[0])


@pytest.fixture
def server(monkeypatch, tmp_path):
    """A fake NDBC mirror of two sites.

    One TAO site has delayed and real-time deployments, one PIRATA site a delayed-mode
    record and a mixed-mode tail.
    """
    remote = tmp_path / "remote"
    remote.mkdir()
    tao_file(
        remote / "OS_T0N140W_DM1A-20200101_D_TEMP_10min.nc",
        ["2020-01-31 23:50", "2020-02-10 00:00", "2020-02-10 00:10"],
        [27.0, 27.5, -999.0],
        [1, 2, 9],
    )
    tao_file(
        remote / "OS_T0N140W_DM2A-20200215_R_TEMP_10min.nc",
        ["2020-02-10 00:10", "2020-02-20 00:00"],
        [26.0, 26.5],
        [0, 0],
        dm=b"R",
    )
    times = pd.DatetimeIndex(["2020-02-01 00:00", "2020-02-01 00:10"])
    pmel_file(
        remote / "OS_2n10w_199911_D_TM_10m.nc",
        times,
        np.float32([[28.0, 21.0], [28.1, 21.1]]),
        np.int8([[1, 1], [1, 1]]),
        np.array([[b"D", b"D"], [b"D", b"D"]], "S1"),
        np.float32([5.0, 5.5]),
    )
    pmel_file(
        remote / "OS_2n10w_199911_M_TVSM_hr.nc",
        pd.DatetimeIndex(["2020-02-01 00:00", "2020-02-03 00:00"]),
        np.float32([[99.0, 99.0], [28.3, 21.3]]),
        np.int8([[1, 1], [0, 0]]),
        np.array([[b"D", b"D"], [b"R", b"R"]], "S1"),
        np.float32([99.0, 6.5]),
    )
    files = [parse_tao_name(p.name) for p in remote.glob("OS_T*.nc")]
    files += [parse_long_name("PIRATA", p.name) for p in remote.glob("OS_2n10w*.nc")]
    by_url = {f.url: remote / f.name for f in files}
    downloads = []

    def fake_download(url, dest):
        downloads.append(url)
        dest = pathlib.Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(by_url[url].read_bytes())
        return dest

    monkeypatch.setattr(gtmba, "tao_files", lambda: [f for f in files if f.array == "TAO"])
    monkeypatch.setattr(gtmba, "long_files", lambda: [f for f in files if f.array != "TAO"])
    monkeypatch.setattr(gtmba, "_download", fake_download)
    return downloads


def server_files():
    """Every file the fake mirror lists."""
    return [*gtmba.tao_files(), *gtmba.long_files()]


def test_a_month_is_combined_and_written(local_config, server):
    """A month of both arrays is combined, written once and read back."""
    provider = GTMBAProvider()
    assert provider.store_prefix == "bkr/obs/gtmba.icechunk"
    assert provider.run_partition(pd.Timestamp("2020-02-01"))
    assert not provider.run_partition(pd.Timestamp("2020-02-01"))
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2020-02"}
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store.sizes["site"] == 2 and store.sizes["day"] == 4
    assert sorted(store["site_code"].values.tolist()) == ["0n140w", "2n10w"]
    assert "CLIVAR" in store.attrs["license"]

    out = open_gtmba("2020-02-01", "2020-03-01", repo=repo).to_dataframe()
    temp = out[(out["variable_name"] == "TEMP") & (out["site_code"] == "0n140w")]
    # The delayed-mode file's missing value is dropped; the real-time deployment takes
    # over only after the delayed-mode record's last value.
    assert temp["value"].tolist() == [27.5, 26.0, 26.5]
    assert temp["qc"].tolist() == [2, 0, 0] and temp["data_mode"].tolist() == [2, 0, 0]
    assert temp["file_name"].tolist()[1] == "OS_T0N140W_DM2A-20200215_R_TEMP_10min.nc"
    pirata = out[(out["site_code"] == "2n10w") & (out["variable_name"] == "TEMP")]
    # The mixed-mode hourly file adds only its tail after the delayed-mode record.
    assert pirata["value"].tolist() == pytest.approx([28.0, 21.0, 28.1, 21.1, 28.3, 21.3])
    assert pirata["depth"].tolist() == [1, 20, 1, 20, 1, 20]
    assert pirata["file_name"].tolist()[-1] == "OS_2n10w_199911_M_TVSM_hr.nc"
    assert pirata["array"].tolist()[0] == "PIRATA"
    wind = out[out["variable_name"] == "WSPD"]
    assert wind["value"].tolist() == [5.0, 5.5, 6.5] and set(wind["depth"]) == {-4.0}

    only = open_gtmba(
        "2020-02-10", "2020-02-11", sites="0N140W", variables="TEMP", repo=repo
    ).to_dataframe()
    assert only["value"].tolist() == [27.5, 26.0]
    boxed = open_gtmba("2020-02-01", "2020-03-01", bbox=(-20, 0, 0, 5), repo=repo)
    assert set(boxed["site_code"].values.tolist()) == {"2n10w"}


def test_cached_files_are_reused_once_settled(local_config, server):
    """A copy downloaded after the month settled is reused."""
    provider = GTMBAProvider()
    provider.fetch(pd.Timestamp("2020-02-01"))
    first = len(server)
    assert first == 4
    provider.fetch(pd.Timestamp("2020-02-01"))
    assert len(server) == first
    # A copy from before a month ended cannot hold all of it: downloaded again.
    old = pd.Timestamp("2020-02-15").timestamp()
    for path in (local_config.data_dir / "gtmba").rglob("*.nc"):
        os.utime(path, (old, old))
    provider.fetch(pd.Timestamp("2020-02-01"))
    assert len(server) == 2 * first


def test_empty_months_and_old_deployments(local_config, server):
    """Empty months are ledgered; old TAO deployments leave the cache."""
    provider = GTMBAProvider()
    assert provider.fetch(pd.Timestamp("1990-01-01")) == []
    assert provider.run_partition(pd.Timestamp("2020-02-01"))
    # A month after every file's data: recorded as empty once the store exists.
    assert not provider.run_partition(pd.Timestamp("2021-01-01"))
    assert "2021-01" in multidim.ledger(provider.get_icechunk_repo())
    tao = local_config.data_dir / "gtmba" / "TAO"
    assert len(list(tao.rglob("*.nc"))) == 2
    # TAO files of deployments too old for a month are not read and leave the cache; the
    # long series stay.
    assert [f.array for f in select_files(server_files(), pd.Timestamp("2025-01-01"))] == [
        "PIRATA", "PIRATA",
    ]  # fmt: skip
    provider.fetch(pd.Timestamp("2025-01-01"))
    assert not list(tao.rglob("*.nc"))
    assert len(list((local_config.data_dir / "gtmba" / "PIRATA").rglob("*.nc"))) == 2


def test_an_empty_upstream_file_fails_the_month_and_is_not_cached(
    local_config, server, monkeypatch
):
    """NDBC served a 0 byte long-series file while regenerating it (pbox, 2026-12-05).

    The month fails with a clear error, the empty file is not kept, and a cached empty
    copy is downloaded again rather than reused.
    """
    provider = GTMBAProvider()
    remote = next(f for f in gtmba.long_files() if f.name == "OS_2n10w_199911_D_TM_10m.nc")
    cached = provider.cache_path(remote)
    real_download = gtmba._download

    def empty_download(url, dest):
        dest = real_download(url, dest)
        if url == remote.url:
            dest.write_bytes(b"")
        return dest

    with monkeypatch.context() as m:
        m.setattr(gtmba, "_download", empty_download)
        with pytest.raises(gtmba.SourceFileUnavailable, match="0 bytes"):
            provider.fetch(pd.Timestamp("2020-02-01"))
    assert not cached.exists()

    # A settled but empty cached copy is replaced, not reused.
    cached.write_bytes(b"")
    before = len(server)
    paths = provider.fetch(pd.Timestamp("2020-02-01"))
    assert str(cached) in paths and cached.stat().st_size > 0
    assert server[before:].count(remote.url) == 1
    assert provider.run_partition(pd.Timestamp("2020-02-01"))
