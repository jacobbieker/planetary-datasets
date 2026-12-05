"""Offline tests for the Copernicus Marine In Situ store: the mirror is replaced by fakes.

The synthetic files follow the Copernicus In Situ TAC NetCDF layout seen on the mirror: a
``TIME`` dimension in days since 1950, an optional ``DEPTH`` dimension, positions either
scalar (moorings, tide gauges) or per time (drifters, profiles), float fills of
9.96921e36, int8 ``_QC`` flags filled with -127 and one-character ``DIRECTION``.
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
from planetary_datasets.providers.observations import cmems_insitu
from planetary_datasets.providers.observations.cmems_insitu import (
    BASE_URL,
    FLAG_FILL,
    CMEMSInsituDailyProvider,
    CMEMSInsituMonthlyProvider,
    open_cmems_insitu,
    parse_listing,
    read_file,
    settled,
    wanted,
)

FILL = np.float32(9.96921e36)
EPOCH = pd.Timestamp("1950-01-01")


def days_since(*stamps: str) -> np.ndarray:
    return np.array([(pd.Timestamp(s) - EPOCH) / pd.Timedelta(1, "D") for s in stamps])


def _time(stamps) -> dict:
    return {
        "TIME": (
            "TIME",
            days_since(*stamps),
            {"units": "days since 1950-01-01T00:00:00Z", "axis": "T"},
        ),
        "TIME_QC": ("TIME", np.ones(len(stamps), "int8"), {"_FillValue": np.int8(-127)}),
    }


def _float(dims, values) -> tuple:
    values = np.asarray(values, dtype="float32")
    values = np.where(np.isnan(values), FILL, values)
    return dims, values, {"_FillValue": FILL}


def _qc(dims, values) -> tuple:
    return dims, np.asarray(values, dtype="int8"), {"_FillValue": np.int8(-127)}


def _write(ds: xr.Dataset, path: pathlib.Path) -> pathlib.Path:
    encoding = {}
    for name, variable in ds.variables.items():
        fill = variable.attrs.pop("_FillValue", None)
        encoding[name] = {"_FillValue": fill}
    ds.to_netcdf(path, encoding=encoding, format="NETCDF4")
    return path


def mooring(path, stamps, temps, qcs, code="ARGO", extra=None) -> pathlib.Path:
    """A two-level mooring: scalar position, DEPH on DEPTH."""
    variables = {
        **_time(stamps),
        "LATITUDE": ((), np.float32(66.1), {"units": "degree_north"}),
        "LONGITUDE": ((), np.float32(-18.5), {"units": "degree_east"}),
        "DEPH": _float(("DEPTH",), [0.0, 10.0]),
        "TEMP": _float(("TIME", "DEPTH"), temps),
        "TEMP_QC": _qc(("TIME", "DEPTH"), qcs),
        "STATION": (("STRLEN",), np.array(list(code), dtype="S1")),
    }
    variables.update(extra or {})
    attrs = {
        "platform_code": code,
        "wmo_platform_code": "6401234",
        "platform_name": f"{code} buoy",
        "institution": "Somewhere Marine Institute",
        "institution_edmo_code": "4766",
        "source": "mooring",
        "source_platform_category_code": "48",
        "data_mode": "R",
    }
    return _write(xr.Dataset(variables, attrs=attrs), path)


def drifter(path, stamps, pressures) -> pathlib.Path:
    """A surface drifter: position per time, one level, DC_REFERENCE strings."""
    n = len(stamps)
    variables = {
        **_time(stamps),
        "LATITUDE": ("TIME", np.linspace(49.0, 49.2, n).astype("float32")),
        "LONGITUDE": ("TIME", np.linspace(-30.0, -29.8, n).astype("float32")),
        "POSITION_QC": _qc("TIME", np.ones(n)),
        "DEPH": _float(("DEPTH",), [0.0]),
        "ATMS": _float(("TIME", "DEPTH"), np.asarray(pressures)[:, None]),
        "ATMS_QC": _qc(("TIME", "DEPTH"), np.ones((n, 1))),
        "DC_REFERENCE": (("TIME", "STRING32"), np.full((n, 32), b"x", dtype="S1")),
    }
    attrs = {"platform_code": "1101570", "wmo_platform_code": "1101570", "source": "drifter"}
    return _write(xr.Dataset(variables, attrs=attrs), path)


def profile(path, stamp) -> pathlib.Path:
    """One Argo profile of four levels, the last with nothing measured."""
    variables = {
        **_time([stamp]),
        "LATITUDE": ("TIME", np.array([9.7], "float32")),
        "LONGITUDE": ("TIME", np.array([-40.25], "float32")),
        "POSITION_QC": _qc("TIME", [1]),
        "DIRECTION": ("TIME", np.array([b"A"], dtype="S1")),
        "PRES": _float(("TIME", "DEPTH"), [[2.3, 10.0, 20.0, 30.0]]),
        "TEMP": _float(("TIME", "DEPTH"), [[28.125, 27.5, 26.0, np.nan]]),
        "TEMP_QC": _qc(("TIME", "DEPTH"), [[1, 1, 4, -127]]),
        "TEMP_ADJUSTED": _float(("TIME", "DEPTH"), [[28.1, np.nan, np.nan, np.nan]]),
        "PSAL": _float(("TIME", "DEPTH"), [[35.25, 35.5, np.nan, np.nan]]),
    }
    attrs = {"platform_code": "1901615", "wmo_platform_code": "1901615", "data_mode": "M"}
    return _write(xr.Dataset(variables, attrs=attrs), path)


def tide_gauge(path, stamps, levels) -> pathlib.Path:
    """A tide gauge with no DEPTH dimension at all."""
    variables = {
        **_time(stamps),
        "LATITUDE": ((), np.float32(56.15)),
        "LONGITUDE": ((), np.float32(10.22)),
        "DEPH": _float((), 0.0),
        "SLEV": _float("TIME", levels),
        "SLEV_QC": _qc("TIME", np.ones(len(stamps))),
    }
    return _write(xr.Dataset(variables, attrs={"platform_code": "Aarhus"}), path)


# --- the file reader --------------------------------------------------------------------


def test_read_mooring_drops_empty_rows_and_keeps_flags(tmp_path):
    path = mooring(
        tmp_path / "AR_TS_MO_AEdey_20240101.nc",
        ["2024-01-01T00:00", "2024-01-01T00:10", "2024-01-01T00:20"],
        [[1.5, 2.25], [np.nan, np.nan], [1.75, np.nan]],
        [[1, 1], [-127, -127], [3, -127]],
    )
    columns, platform = read_file(path)
    assert len(columns["time"]) == 3  # (t0, both levels), (t2, level 0)
    np.testing.assert_array_equal(columns["TEMP"], np.array([1.5, 2.25, 1.75], "float32"))
    np.testing.assert_array_equal(columns["TEMP_QC"], [1, 1, 3])
    np.testing.assert_array_equal(columns["DEPH"], [0.0, 10.0, 0.0])
    np.testing.assert_array_equal(columns["depth_level"], [0, 1, 0])
    np.testing.assert_array_equal(columns["latitude"], np.float32(66.1))
    assert columns["time"][2] == np.datetime64("2024-01-01T00:20", "ns")
    assert "STATION" not in columns
    assert platform["platform_id"] == "AR_TS_MO_AEdey"
    assert platform["region"] == "AR" and platform["data_type"] == "MO"
    assert platform["wmo_platform_code"] == "6401234"
    assert platform["institution_edmo_code"] == "4766"


def test_read_profile_keeps_adjusted_and_direction(tmp_path):
    path = profile(tmp_path / "GL_PR_PF_1901615_20240101.nc", "2024-01-01T21:05:43")
    columns, platform = read_file(path)
    assert len(columns["time"]) == 3  # the fourth level measured nothing
    assert np.isnan(columns["TEMP_ADJUSTED"][1])
    np.testing.assert_array_equal(columns["TEMP_QC"], [1, 1, 4])
    np.testing.assert_array_equal(columns["DIRECTION"], [ord("A")] * 3)
    np.testing.assert_array_equal(columns["PRES"], np.array([2.3, 10.0, 20.0], "float32"))
    assert columns["time"][0] == np.datetime64("2024-01-01T21:05:43", "ns")
    assert platform["feature_type"] == "PR"


def test_read_tide_gauge_without_depth_and_drifter_strings(tmp_path):
    columns, _ = read_file(
        tide_gauge(
            tmp_path / "BO_TS_TG_Aarhus_20240101.nc", ["2024-01-01", "2024-01-01T01"], [0.5, np.nan]
        )
    )
    np.testing.assert_array_equal(columns["SLEV"], np.array([0.5], "float32"))
    np.testing.assert_array_equal(columns["depth_level"], [0])
    columns, _ = read_file(
        drifter(
            tmp_path / "GL_TS_DB_1101570_20240101.nc",
            ["2024-01-01", "2024-01-01T01"],
            [1013.5, 1012.0],
        )
    )
    assert "DC_REFERENCE" not in columns
    np.testing.assert_array_equal(columns["POSITION_QC"], [1, 1])
    assert columns["latitude"][1] == np.float32(49.2)


def test_file_selection_and_listing():
    assert wanted("GL_TS_MO_41001_20240101.nc")
    assert wanted("GL_PR_PF_1901615_202401.nc")
    assert wanted("IR_PR_AD_Deenish_Island_Buoy_20240101.nc")
    assert not wanted("GL_WS_MO_45194_202401.nc")
    assert not wanted("GL_RV_HF_ABCD_20240101.nc")
    assert not wanted("GL_TV_HF_ABCD_20240101.nc")
    assert not wanted("index_latest.txt")
    html = (
        '<a href="?C=N;O=D">Name</a><a href="/glo_multiparameter_nrt/">Parent</a>'
        '<a href="MO/">MO/</a><a href="GL_TS_MO_1_202401.nc">x</a>'
    )
    assert parse_listing(html) == ["MO/", "GL_TS_MO_1_202401.nc"]


def test_settled():
    now = pd.Timestamp("2024-01-20T12:00")
    assert settled(pd.Timestamp("2024-01-10"), now=now)
    assert not settled(pd.Timestamp("2024-01-11"), now=now)


# --- the providers, against a local store ------------------------------------------------


@pytest.fixture
def mirror(tmp_path, monkeypatch):
    """A fake mirror: ``{directory url: {name: local file}}``, served by list_dir/_download."""
    tree: dict[str, dict[str, pathlib.Path]] = {}
    downloads: list[str] = []

    def list_dir(url):
        url = url.rstrip("/")
        if url == f"{BASE_URL}/monthly":
            types = sorted({u.split("/")[-2] for u in tree if u.startswith(url + "/")})
            return [t + "/" for t in types] + ["HF/"]
        if url not in tree:
            return None
        return list(tree[url])

    def download(url, temp_dir):
        downloads.append(url)
        directory, name = url.rsplit("/", 1)
        dest = pathlib.Path(temp_dir) / name
        shutil.copy(tree[directory][name], dest)
        return dest

    monkeypatch.setattr(cmems_insitu, "list_dir", list_dir)
    monkeypatch.setattr(cmems_insitu, "_download", download)
    files = tmp_path / "mirror"
    files.mkdir()

    def add(directory: str, path: pathlib.Path) -> None:
        tree.setdefault(f"{BASE_URL}/{directory}", {})[path.name] = path

    add.files = files
    add.downloads = downloads
    return add


def _day_files(mirror, day: str, temp=20.0):
    stamp = pd.Timestamp(day)
    ymd = f"{stamp:%Y%m%d}"
    directory = f"latest/{ymd}"
    times = [f"{day}T00:00", f"{day}T12:00"]
    mirror(
        directory,
        mooring(
            mirror.files / f"AR_TS_MO_AEdey_{ymd}.nc",
            times,
            [[temp, temp - 1], [temp + 1, np.nan]],
            [[1, 1], [1, -127]],
        ),
    )
    mirror(directory, drifter(mirror.files / f"GL_TS_DB_1101570_{ymd}.nc", times, [1013.5, 1012.0]))
    mirror(directory, profile(mirror.files / f"GL_PR_PF_1901615_{ymd}.nc", f"{day}T21:05"))
    # Skipped: wave spectra and HF radar.
    (mirror.files / f"GL_WS_MO_45194_{ymd}.nc").write_bytes(b"not netcdf")
    mirror(directory, mirror.files / f"GL_WS_MO_45194_{ymd}.nc")


def test_daily_partition_writes_groups_and_is_idempotent(local_config, mirror):
    _day_files(mirror, "2024-01-01")
    provider = CMEMSInsituDailyProvider()
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    repo = provider.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2024-01-01"}
    assert multidim.ledger(repo, "MO") == {"2024-01-01#0"}
    assert not any("WS_MO" in u for u in mirror.downloads)

    out = open_cmems_insitu("2024-01-01", "2024-01-02", repo=repo)
    assert sorted(out) == ["DB", "MO", "PF"]
    mo = out["MO"]
    assert mo.sizes["observation"] == 3
    np.testing.assert_array_equal(mo["TEMP"].values, [20.0, 19.0, 21.0])
    assert set(mo["platform_code"].values) == {"ARGO"}
    assert mo["wmo_platform_code"].values[0] == "6401234"
    pf = out["PF"]
    assert pf.sizes["observation"] == 3
    np.testing.assert_array_equal(pf["TEMP_QC"].values, [1, 1, 4])
    assert np.isnan(pf["PSAL"].values[2])
    assert (
        "license"
        in xr.open_zarr(repo.readonly_session("main").store, group="MO", consolidated=False).attrs
    )

    mirror.downloads.clear()
    assert not provider.run_partition(pd.Timestamp("2024-01-01"))
    assert mirror.downloads == []


def test_second_day_adds_platforms_and_variables(local_config, mirror):
    _day_files(mirror, "2024-01-01")
    _day_files(mirror, "2024-01-02", temp=10.0)
    extra = {"CNDC": _float(("TIME", "DEPTH"), [[3.5, 3.25], [np.nan, np.nan]])}
    mirror(
        "latest/20240102",
        mooring(
            mirror.files / "NO_TS_MO_Other_20240102.nc",
            ["2024-01-02T06:00", "2024-01-02T07:00"],
            [[5.0, 4.0], [np.nan, np.nan]],
            [[1, 1], [-127, -127]],
            code="OTHER",
            extra=extra,
        ),
    )
    provider = CMEMSInsituDailyProvider()
    provider.run_range(pd.date_range("2024-01-01", "2024-01-02", freq="D"))
    repo = provider.get_icechunk_repo()
    mo = open_cmems_insitu("2024-01-01", "2024-01-03", data_type="MO", repo=repo)["MO"]
    assert sorted(set(mo["platform_id"].values)) == ["AR_TS_MO_AEdey", "NO_TS_MO_Other"]
    store = xr.open_zarr(repo.readonly_session("main").store, group="MO", consolidated=False)
    assert store.sizes["platform"] == 2
    # CNDC is new on the second day: earlier rows read as missing.
    other = mo["platform_id"].values == "NO_TS_MO_Other"
    np.testing.assert_array_equal(mo["CNDC"].values[other], [3.5, 3.25])
    assert np.isnan(mo["CNDC"].values[~other]).all()
    assert store.sizes["day"] == 2
    one_day = open_cmems_insitu("2024-01-02", "2024-01-02T12:00", data_type="MO", repo=repo)
    assert one_day["MO"].sizes["observation"] == 4  # 00:00 of AEdey, 06:00 of Other


def test_monthly_skips_days_written_daily_and_daily_skips_written_months(local_config, mirror):
    _day_files(mirror, "2024-01-01")
    daily = CMEMSInsituDailyProvider()
    assert daily.run_partition(pd.Timestamp("2024-01-01"))
    # The month's file holds 2024-01-01 again and 2024-01-15, which only it has.
    mirror(
        "monthly/MO/202401",
        mooring(
            mirror.files / "AR_TS_MO_AEdey_202401.nc",
            ["2024-01-01T00:00", "2024-01-01T12:00", "2024-01-15T00:00"],
            [[20.0, 19.0], [21.0, np.nan], [7.0, 6.0]],
            [[1, 1], [1, -127], [1, 1]],
        ),
    )
    monthly = CMEMSInsituMonthlyProvider()
    assert monthly.run_partition(pd.Timestamp("2024-01-01"))
    repo = monthly.get_icechunk_repo()
    assert multidim.ledger(repo) == {"2024-01-01", "2024-01"}
    mo = open_cmems_insitu("2024-01-01", "2024-02-01", data_type="MO", repo=repo)["MO"]
    np.testing.assert_array_equal(mo["TEMP"].values, [20.0, 19.0, 21.0, 7.0, 6.0])
    # Days of a month already copied from monthly/ are recorded but not written.
    _day_files(mirror, "2024-01-20")
    mirror.downloads.clear()
    assert not daily.run_partition(pd.Timestamp("2024-01-20"))
    assert mirror.downloads == []
    assert "2024-01-20" in multidim.ledger(repo)


def test_interrupted_partition_resumes_by_batch(local_config, mirror, monkeypatch):
    _day_files(mirror, "2024-01-01")
    mirror(
        "latest/20240101",
        mooring(
            mirror.files / "NO_TS_MO_Other_20240101.nc",
            ["2024-01-01T06:00"],
            [[5.0, 4.0]],
            [[1, 1]],
            code="OTHER",
        ),
    )
    provider = CMEMSInsituDailyProvider()
    provider.batch_files = 1
    real = cmems_insitu.read_file
    calls = {"n": 0}

    def flaky(path):
        if "NO_TS_MO_Other" in str(path) and calls["n"] == 0:
            calls["n"] += 1
            raise RuntimeError("connection dropped")
        return real(path)

    monkeypatch.setattr(cmems_insitu, "read_file", flaky)
    with pytest.raises(RuntimeError):
        provider.run_partition(pd.Timestamp("2024-01-01"))
    repo = provider.get_icechunk_repo()
    assert "2024-01-01" not in multidim.ledger(repo)
    assert multidim.ledger(repo, "MO") == {"2024-01-01#0"}
    assert provider.run_partition(pd.Timestamp("2024-01-01"))
    mo = open_cmems_insitu("2024-01-01", "2024-01-02", data_type="MO", repo=repo)["MO"]
    assert mo.sizes["observation"] == 5  # 3 + 2, nothing twice
    assert multidim.ledger(repo, "MO") == {"2024-01-01#0", "2024-01-01#1"}


def test_unsettled_and_rolled_off_days_do_nothing(local_config, mirror):
    provider = CMEMSInsituDailyProvider()
    today = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()
    assert provider.fetch(today - pd.Timedelta(2, "D")) == []
    assert provider.fetch(pd.Timestamp("2023-06-01")) == []  # not in latest/ any more
    assert not provider.run_partition(pd.Timestamp("2023-06-01"))


@pytest.mark.integration
@pytest.mark.skipif(not os.environ.get("RUN_INTEGRATION"), reason="reads the mirror")
def test_real_latest_file(tmp_path):
    """One real file from the mirror reads into rows with a platform."""
    day = pd.Timestamp.now(tz="UTC").tz_localize(None).normalize() - pd.Timedelta(3, "D")
    entries = cmems_insitu.list_dir(f"{BASE_URL}/latest/{day:%Y%m%d}")
    name = next(e for e in entries if wanted(e) and "_TS_MO_" in e)
    path = cmems_insitu._download(f"{BASE_URL}/latest/{day:%Y%m%d}/{name}", tmp_path)
    columns, platform = read_file(path)
    assert len(columns["time"]) > 0
    assert platform["data_type"] == "MO"
    assert FLAG_FILL not in columns.get("TIME_QC", np.array([1]))
