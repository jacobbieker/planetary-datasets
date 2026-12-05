"""IMOS ANFOG glider files split into profiles and written to a local store.

The files are synthetic, in ANFOG's FV01 layout: one ``TIME`` axis in days since 1950 with
per-sample ``LATITUDE``/``LONGITUDE``, ``PROFILE`` and ``PHASE``, float64 parameters with
``_quality_control`` flags (fill 99), and the ``PLATFORM``/``DEPLOYMENT``/``SENSOR``
information variables. They are laid out the way the ``imos-data`` bucket is.
"""

from __future__ import annotations

import os
import pathlib

import netCDF4
import numpy as np
import pandas as pd
import pytest
import zarr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import imos_gliders
from planetary_datasets.providers.observations.imos_gliders import (
    ImosGlidersProvider,
    glider_files,
    open_imos_gliders,
    read_glider_file,
    split_profiles,
)

EPOCH = pd.Timestamp("1950-01-01")


def write_glider(
    root: pathlib.Path,
    start: str,
    profile: list[int],
    *,
    platform: str = "SL812",
    kind: str = "slocum_glider",
    lat0: float = -31.9,
    extra: bool = False,
) -> pathlib.Path:
    """A mission file whose samples, one a minute from ``start``, carry ``profile``."""
    n = len(profile)
    times = pd.date_range(start, periods=n, freq="1min")
    deployment = f"Test{times[0]:%Y%m%d}{platform}"
    name = (
        f"IMOS_ANFOG_BCEOPSTUV_{times[0]:%Y%m%dT%H%M%S}Z_{platform}_FV01_timeseries_"
        f"END-{times[-1]:%Y%m%dT%H%M%S}Z.nc"
    )
    path = root / "IMOS" / "ANFOG" / kind / deployment / name
    path.parent.mkdir(parents=True, exist_ok=True)
    profile_arr = np.asarray(profile, dtype="int32")
    phase = np.where(profile_arr <= 0, 3, np.where(profile_arr % 2 == 1, 1, 4)).astype("int8")
    with netCDF4.Dataset(path, "w") as nc:
        nc.createDimension("TIME", n)
        nc.setncatts(
            {
                "deployment_code": deployment,
                "platform_code": platform,
                "license": "http://creativecommons.org/licenses/by/4.0/",
                "acknowledgement": "Any users of IMOS data are required to acknowledge IMOS.",
                "citation": "IMOS [year-of-data-download], [Title], [data-access-URL].",
                "data_mode": "Delayed Mode",
                "time_coverage_start": f"{times[0]:%Y-%m-%dT%H:%M:%SZ}",
                "date_created": "2025-06-05T03:29:57Z",
            }
        )
        for info, attrs in {
            "PLATFORM": {"platform_type": "Slocum G3", "wmo": "6801686"},
            "DEPLOYMENT": {"deployment_pilot": "Someone"},
            "SENSOR1": {"sensor_type": "CTD", "sensor_serial_no": "9588"},
        }.items():
            var = nc.createVariable(info, "S1", ())
            var.long_name = f"{info} information"
            var.setncatts(attrs)
        time = nc.createVariable("TIME", "f8", ("TIME",))
        time.units = "days since 1950-01-01 00:00:00 UTC"
        time[:] = ((times - EPOCH) / pd.Timedelta(1, "D")).to_numpy()
        lat = nc.createVariable("LATITUDE", "f8", ("TIME",), fill_value=99999.0)
        lat[:] = lat0 + np.arange(n) * 1e-4
        nc.createVariable("LONGITUDE", "f8", ("TIME",), fill_value=99999.0)[:] = np.full(n, 115.5)
        nc.createVariable("PROFILE", "i4", ("TIME",), fill_value=np.int32(999999))[:] = profile_arr
        nc.createVariable("PHASE", "i1", ("TIME",), fill_value=np.int8(99))[:] = phase
        values = {
            "PRES": np.arange(n, dtype="float64") * 1.5,
            "TEMP": 20.0 - np.arange(n) * 0.01,
            "PSAL": np.full(n, 35.1234),
        }
        if extra:
            values["CPHL"] = np.full(n, 0.25)
        for name, data in values.items():
            var = nc.createVariable(name, "f8", ("TIME",), fill_value=99999.0)
            var.units = "1"
            var[:] = data
            qc = nc.createVariable(
                f"{name}_quality_control", "i1", ("TIME",), fill_value=np.int8(99)
            )
            qc[:] = np.ones(n, dtype="int8")
    return path


def test_split_profiles_groups_dives_across_inflexions():
    """A dive interrupted by inflexion samples is one profile; each gap run is its own."""
    profile = np.array([-1, -1, 1, 1, 0, 1, 2, 2, 0, 0, 3])
    order, starts, counts = split_profiles(profile)
    groups = [order[a : a + n].tolist() for a, n in zip(starts, counts)]
    assert groups == [[0, 1], [2, 3, 5], [4], [6, 7], [8, 9], [10]]
    assert split_profiles(np.array([], "int64"))[0].size == 0


def test_glider_files_keeps_delayed_mode_mission_files():
    """Only FV01 mission files in a deployment folder are listed, by start month."""
    good = (
        "IMOS/ANFOG/seaglider/Bicheno20090422/IMOS_ANFOG_BCEOPSTUV_20090422T005127Z_SG151_"
        "FV01_timeseries_END-20090622T123308Z.nc"
    )
    objects = pd.DataFrame(
        {
            "key": [
                good,
                good.replace("FV01", "FV00").replace("seaglider/", "REALTIME/seaglider/"),
                "IMOS/ANFOG/seaglider/Bicheno20090422/Bicheno20090422_TEMP.jpg",
            ],
            "size": [1, 2, 3],
            "last_modified": [pd.Timestamp("2016-03-31")] * 3,
        }
    )
    files = glider_files(objects)
    assert files["key"].tolist() == [good]
    assert files["month"].tolist() == ["2009-04"]
    assert files["glider_type"].tolist() == ["seaglider"]


def test_read_glider_file(tmp_path):
    """Samples come back float32 (positions float64), flags int8, metadata as text."""
    path = write_glider(tmp_path, "2025-05-15", [-1, 1, 1, 0, 2, 2])
    deployment, levels, profile = read_glider_file(path)
    assert profile.tolist() == [-1, 1, 1, 0, 2, 2]
    assert levels["temp"][0].dtype == np.float32
    assert levels["latitude"][0].dtype == np.float64
    assert levels["temp_quality_control"][0].dtype == np.int8
    assert levels["phase"][0].dtype == np.float32
    assert "profile" not in levels
    assert "platform_type: Slocum G3" in deployment["platform_info"]
    assert "sensor_serial_no: 9588" in deployment["sensors"]
    assert deployment["acknowledgement"].startswith("Any users of IMOS")
    assert deployment["time_coverage_start"] == np.datetime64("2025-05-15T00:00:00", "ns")


def _provider(root: pathlib.Path) -> ImosGlidersProvider:
    return ImosGlidersProvider(root=str(root))


def test_missions_are_split_written_and_read_back(local_config, tmp_path):
    """Two missions in a month: profiles in time order, levels matching their profile."""
    root = tmp_path / "bucket"
    write_glider(root, "2014-09-01T00:00", [-1, 1, 1, 1, 0, 2, 2, 2, 0, 3, 3])
    write_glider(root, "2014-09-01T00:05", [1, 1, 2, 2], platform="SG540", kind="seaglider",
                 lat0=-43.0, extra=True)  # fmt: skip
    provider = _provider(root)
    assert provider.run_partition(pd.Timestamp("2014-09-01"))
    assert not provider.run_partition(pd.Timestamp("2014-09-01"))
    repo = provider.get_icechunk_repo()
    assert "2014-09" in multidim.ledger(repo)

    ds = open_imos_gliders("2014-09-01", "2014-09-02", repo=repo)
    assert ds.sizes["level"] == 15
    assert np.all(np.diff(ds["time"].values.astype("int64")) >= 0)
    for i in range(ds.sizes["profile"]):
        a, n = int(ds["profile_level_start"][i]), int(ds["profile_level_count"][i])
        assert ds["level_time"].values[a] == ds["time"].values[i]
        assert np.isclose(ds["latitude"].values[i], ds["level_latitude"].values[a : a + n].mean())
    dives = open_imos_gliders("2014-09-01", "2014-09-02", dives_only=True, repo=repo)
    sl = dives.isel(profile=np.flatnonzero(dives["platform_code"].values == "SL812"))
    assert sl["profile_number"].values.tolist() == [1, 2, 3]
    assert sl["direction"].values.tolist() == ["D", "A", "D"]
    assert sl["profile_level_count"].values.tolist() == [3, 3, 2]
    sg = dives.isel(profile=np.flatnonzero(dives["platform_code"].values == "SG540"))
    a = int(sg["profile_level_start"][0])
    assert np.allclose(dives["cphl"].values[a : a + 2], 0.25)
    first_sl = int(sl["profile_level_start"][0])
    assert np.isnan(dives["cphl"].values[first_sl])
    assert dives["cphl_quality_control"].values[first_sl] == 99
    assert dives["temp_quality_control"].dtype == np.int8

    boxed = open_imos_gliders("2014-09-01", "2014-09-02", bbox=(115, -45, 116, -40), repo=repo)
    assert set(boxed["platform_code"].values.tolist()) == {"SG540"}

    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert group["temp"].dtype == np.float32
    assert group["level_latitude"].dtype == np.float64
    assert group.attrs["license"].startswith("CC BY 4.0")
    assert "acknowledgement" in group


def test_batches_and_a_replaced_file(local_config, tmp_path, monkeypatch):
    """Batches commit separately; a file AODN replaces is appended and read as the latest."""
    monkeypatch.setattr(imos_gliders, "BATCH_LEVELS", 5)
    root = tmp_path / "bucket"
    month = (pd.Timestamp.now() - pd.DateOffset(months=1)).strftime("%Y-%m")
    path = write_glider(root, f"{month}-02", [1, 1, 2, 2, 3, 3])
    write_glider(root, f"{month}-03", [1, 1, 2, 2], platform="SL999")
    provider = _provider(root)
    assert provider.run_partition(pd.Timestamp(f"{month}-01"))
    repo = provider.get_icechunk_repo()
    commits = [s.message for s in repo.ancestry(branch="main")]
    assert sum(f"imos_gliders {month}" in m for m in commits) == 2
    assert month not in multidim.ledger(repo)
    assert not _provider(root).run_partition(pd.Timestamp(f"{month}-01"))

    # AODN replaces the first mission: same name, a later modification time.
    write_glider(root, f"{month}-02", [1, 1, 1, 2, 2, 2])
    later = pd.Timestamp.now().timestamp() + 60
    os.utime(path, (later, later))
    assert _provider(root).run_partition(pd.Timestamp(f"{month}-01"))
    start = pd.Timestamp(f"{month}-01")
    end = start + pd.DateOffset(months=1)
    latest = open_imos_gliders(start, end, repo=repo)
    sl = latest.isel(profile=np.flatnonzero(latest["platform_code"].values == "SL812"))
    assert sl["profile_level_count"].values.tolist() == [3, 3]
    every = open_imos_gliders(start, end, latest_only=False, repo=repo)
    assert every.sizes["level"] == 16
    group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    starts = np.asarray(group["profile_level_start"][:])
    counts = np.asarray(group["profile_level_count"][:])
    assert (starts[1:] == (starts + counts)[:-1]).all()


@pytest.mark.parametrize("months, settled", [(11, False), (12, True)])
def test_month_settled(months, settled):
    """A month settles SETTLE_MONTHS after it starts."""
    now = pd.Timestamp("2026-12-05")
    month = (pd.Timestamp("2026-12-01") - pd.DateOffset(months=months)).strftime("%Y-%m")
    assert imos_gliders.month_settled(month, now=now) is settled
