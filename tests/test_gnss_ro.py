from __future__ import annotations

import netCDF4
import numpy as np
import pandas as pd
from helpers import read_store

from planetary_datasets.providers.observations import gnss_ro as mod
from planetary_datasets.providers.observations.gnss_ro import GnssRoProvider


def _profile(path, hour, minute, centre="ucar", mission="cosmic2", levels=40, day=29):
    altitude = np.linspace(1000.0, 41000.0, levels)
    with netCDF4.Dataset(path, "w") as nc:
        nc.institution = centre
        nc.mission = mission
        nc.receiver = f"{mission}e1"
        nc.transmitter = "G02"
        for key, value in (
            ("year", 2025),
            ("month", 7),
            ("day", day),
            ("hour", hour),
            ("minute", minute),
        ):
            nc.setncattr(key, np.int32(value))
        nc.second = 1.5
        for name, value in (("time", 1.0), ("reference_latitude", 10.0)):
            nc.createVariable(name, "f8")[:] = value
        nc.createVariable("reference_longitude", "f4")[:] = 20.0
        nc.createVariable("setting", "i1")[:] = 1
        pre = nc.createGroup("pre_Abel")
        pre.createDimension("impact_parameter", levels)
        pre.createVariable("radius_of_curvature", "f8")[:] = 6371000.0
        pre.createVariable("geoid_undulation", "f8")[:] = -20.0
        for name in mod.PRE_ABEL:
            pre.createVariable(name, "f8", ("impact_parameter",))[:] = np.linspace(1, 2, levels)
        post = nc.createGroup("post_Abel")
        post.createDimension("altitude", levels)
        for name in mod.POST_ABEL:
            var = post.createVariable(name, "f4", ("altitude",))
            var[:] = altitude if name == "altitude" else np.linspace(1, 2, levels)


def test_thin_levels_keeps_first_per_bin():
    altitude = np.array([10.0, 60.0, 130.0, 240.0, 260.0, 600.0])
    assert mod.thin_levels(altitude, 250.0).tolist() == [0, 4, 5]
    assert mod.thin_levels(altitude, 0).tolist() == list(range(6))


def test_read_profile_thins_and_labels(tmp_path):
    path = str(tmp_path / "p.nc4")
    _profile(path, 3, 7)
    out = mod.read_profile(path, 1000.0, "pid")
    assert out["time"] == pd.Timestamp("2025-07-29 03:07:01.5")
    assert out["columns"]["altitude"].size == 40
    assert out["meta"]["processing_center"] == "ucar"
    assert out["meta"]["profile_id"] == "pid"


def test_profiles_to_dataset_is_sorted_ragged_table(tmp_path):
    for i, (hour, centre) in enumerate([(5, "romsaf"), (1, "ucar")]):
        _profile(str(tmp_path / f"{i}.nc4"), hour, 0, centre=centre, levels=20 + 10 * i)
    profiles = [mod.read_profile(str(tmp_path / f"{i}.nc4"), 0, f"p{i}") for i in range(2)]
    ds = mod.profiles_to_dataset(profiles)
    assert ds.sizes["time"] == 50
    assert (np.diff(ds.time.values.astype("int64")) >= 0).all()
    assert ds.profile_id.values[0] == "p1" and ds.profile_id.values[-1] == "p0"
    assert ds.level_index.values[:3].tolist() == [0, 1, 2]
    assert "CC BY 4.0" in ds.attrs["data_use_license"]
    assert ds.altitude.attrs["units"] == "m"


def test_run_partition_roundtrip(local_config, tmp_path, monkeypatch):
    src = tmp_path / "src"
    src.mkdir()
    for i in range(3):
        _profile(str(src / f"gnssro_x_{i}.nc4"), i, 0)

    class FakeFs:
        def ls(self, prefix, detail=False):
            return [f"{prefix}gnssro_x_{i}.nc4" for i in range(3)] if "cosmic2" in prefix else []

        def open(self, key, mode="rb"):
            return open(src / key.rsplit("/", 1)[1], "rb")

    provider = GnssRoProvider()
    monkeypatch.setattr(provider, "_fs", lambda: FakeFs())
    day = pd.Timestamp("2025-07-29")
    assert provider.run_partition(day)
    assert not provider.run_partition(day)
    ds = read_store(provider)
    assert ds.sizes["time"] > 3
    assert set(np.unique(ds.profile_id.values)) == {f"gnssro_x_{i}" for i in range(3)}
    assert provider.fetch(pd.Timestamp("2019-01-01")) == []


def test_appending_days_of_different_sizes(local_config, tmp_path, monkeypatch):
    src = tmp_path / "src"
    src.mkdir()
    for day in (29, 30, 31):
        for i in range(5):
            _profile(str(src / f"d{day}_{i}.nc4"), i, 0, levels=30 + 7 * i, day=day)

    class FakeFs:
        def __init__(self, day, count):
            self.day, self.count = day, count

        def ls(self, prefix, detail=False):
            return [f"{prefix}d{self.day}_{i}.nc4" for i in range(self.count)]

        def open(self, key, mode="rb"):
            return open(src / key.rsplit("/", 1)[1], "rb")

    provider = GnssRoProvider()
    for day, count in ((29, 2), (30, 5), (31, 3)):
        monkeypatch.setattr(provider, "_fs", lambda day=day, count=count: FakeFs(day, count))
        assert provider.run_partition(pd.Timestamp(f"2025-07-{day}"))
    ds = read_store(provider)
    days = pd.DatetimeIndex(ds.time.values).normalize()
    assert days.nunique() == 3
    assert (np.diff(ds.time.values.astype("int64")) >= 0).all()
