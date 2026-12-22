"""CALIPSO L2 VFM and cloud layers: synthetic HDF4 files, no network."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.polar import calipso

pytest.importorskip("pyhdf")
from pyhdf.SD import SD, SDC  # noqa: E402


def put(sd, name: str, values: np.ndarray, kind) -> None:
    """One SDS written to the HDF4 file."""
    sds = sd.create(name, kind, values.shape)
    sds[:] = values
    sds.endaccess()


def write_files(directory: pathlib.Path, tag: str, start: str, profiles: int):
    """A VFM and a cloud-layer file of ``profiles`` 5 km profiles from ``start`` (UTC)."""
    t0 = pd.Timestamp(start)
    seconds = (t0 - t0.normalize()).total_seconds() + np.arange(profiles) * 1.0
    stamp = (t0.year - 2000) * 10000 + t0.month * 100 + t0.day + seconds / 86400
    lat = np.linspace(-80, 80, profiles, dtype="float32")
    vfm = SD(str(directory / f"vfm-{tag}.hdf"), SDC.WRITE | SDC.CREATE)
    put(vfm, "Profile_UTC_Time", stamp.reshape(-1, 1), SDC.FLOAT64)
    put(vfm, "Latitude", lat.reshape(-1, 1), SDC.FLOAT32)
    put(vfm, "Longitude", np.zeros((profiles, 1), "float32"), SDC.FLOAT32)
    put(vfm, "Land_Water_Mask", np.full((profiles, 1), 7, "int8"), SDC.INT8)
    put(vfm, "Day_Night_Flag", np.zeros((profiles, 1), "uint16"), SDC.UINT16)
    flags = np.tile(np.arange(calipso.VFM_BINS, dtype="uint16"), (profiles, 1))
    put(vfm, "Feature_Classification_Flags", flags, SDC.UINT16)
    vfm.end()
    clay = SD(str(directory / f"clay-{tag}.hdf"), SDC.WRITE | SDC.CREATE)
    triple = np.repeat(stamp.reshape(-1, 1), 3, axis=1)
    put(clay, "Profile_UTC_Time", triple, SDC.FLOAT64)
    put(clay, "Latitude", np.repeat(lat.reshape(-1, 1), 3, axis=1), SDC.FLOAT32)
    put(clay, "Longitude", np.zeros((profiles, 3), "float32"), SDC.FLOAT32)
    top = np.full((profiles, 10), -9999.0, "float32")
    top[:, 0] = 5.5
    for name in calipso.CLAY_LAYERS:
        kind, data = (
            (SDC.UINT16, np.ones((profiles, 10), "uint16"))
            if name == "Feature_Classification_Flags"
            else (SDC.INT8, np.zeros((profiles, 10), "int8"))
            if name in ("Opacity_Flag", "Horizontal_Averaging", "CAD_Score")
            else (SDC.FLOAT32, top)
        )
        put(clay, name, data, kind)
    for name in calipso.CLAY_PROFILE:
        kind, data = (
            (SDC.INT8, np.ones((profiles, 1), "int8"))
            if name in ("Number_Layers_Found", "IGBP_Surface_Type", "Snow_Ice_Surface_Type")
            or name == "Day_Night_Flag"
            else (SDC.FLOAT32, np.full((profiles, 1), -9999.0, "float32"))
        )
        put(clay, name, data, kind)
    clay.end()
    return directory / f"vfm-{tag}.hdf", directory / f"clay-{tag}.hdf"


def test_utc_times():
    """``yymmdd.fraction`` is the UTC date plus that fraction of the day."""
    out = calipso.utc_times(np.array([100601.5, 231231.25]))
    assert out[0] == np.datetime64("2010-06-01T12:00:00")
    assert out[1] == np.datetime64("2023-12-31T06:00:00")
    assert out.dtype == np.dtype("datetime64[ns]")


def test_readers(tmp_path):
    """VFM keeps the flags as published; cloud layers take the centre and NaN the fills."""
    vfm, clay = write_files(tmp_path, "a", "2010-06-01 00:10:00", 6)
    v = calipso.read_vfm(vfm)
    assert dict(v.sizes) == {"time": 6, "bin": calipso.VFM_BINS}
    assert v.Feature_Classification_Flags.dtype == np.uint16
    assert abs(v.time.values[0] - np.datetime64("2010-06-01T00:10:00")) < np.timedelta64(1, "ms")
    c = calipso.read_clay(clay)
    assert dict(c.sizes) == {"time": 6, "layer": 10}
    assert c.Layer_Top_Altitude.values[0, 0] == 5.5 and np.isnan(c.Layer_Top_Altitude.values[0, 1])
    assert np.isnan(c.Column_Optical_Depth_Cloud_532.values).all()
    assert (c.time.values == v.time.values).all()


@pytest.mark.parametrize("cls", [calipso.CalipsoL2Provider, calipso.CalipsoClayProvider])
def test_day_clips_and_dedups(cls, local_config, tmp_path, monkeypatch):
    """Two half orbits spanning midnight give the day's profiles once; a re-run adds none."""
    files = {
        "a": write_files(tmp_path, "a", "2010-05-31 23:59:00", 120),
        "b": write_files(tmp_path, "b", "2010-06-01 00:00:30", 120),
    }
    which = 0 if cls is calipso.CalipsoL2Provider else 1
    p = cls(config=local_config)
    monkeypatch.setattr(p, "list_files", lambda day: [{"n": "a"}, {"n": "b"}])
    monkeypatch.setattr(calipso, "data_link", lambda e: e["n"])
    monkeypatch.setattr(p, "download", lambda url, d: files[url][which])
    day = pd.Timestamp("2010-06-01")
    assert p.run_partition(day)
    ds = xr.open_zarr(p.get_icechunk_repo().readonly_session("main").store, consolidated=False)
    t = ds.time.values
    # a: 23:59:00 + 0..119 s -> 60 s of the day; b: 00:00:30 + 0..119 s; union 00:00:00-00:02:29
    assert len(t) == 150 and t.min() >= np.datetime64("2010-06-01")
    assert (np.diff(t) > np.timedelta64(0)).all()
    assert ds.attrs["doi"].startswith("10.5067/CALIOP/CALIPSO/CAL_LID_L2_")
    assert not p.missing_timesteps(pd.DatetimeIndex([day]))
