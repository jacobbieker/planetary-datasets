"""CloudSat 2B-GEOPROF orbits: synthetic netCDF files, no network."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers.polar import cloudsat


def write_orbit(path: pathlib.Path, epoch: str, profiles: int, orbit: int) -> None:
    """An orbit-shaped file: Data_Fields and Geolocation_Fields groups, scaled int16."""
    refl = np.full((profiles, 4), -3517, "int16")
    refl[0, 0] = -8888
    xr.Dataset(attrs={"OrbitNumber": np.array([orbit])}).to_netcdf(path, engine="h5netcdf")
    data = xr.Dataset(
        {
            "Radar_Reflectivity": (("nray", "nbin"), refl),
            "CPR_Cloud_mask": (("nray", "nbin"), np.full((profiles, 4), 20, "int8")),
        }
    )
    data["Radar_Reflectivity"].attrs.update(scale_factor=0.01)
    data["Radar_Reflectivity"].encoding["_FillValue"] = np.int16(-8888)
    geo = xr.Dataset(
        {
            "Profile_time": (
                "nray",
                np.arange(profiles, dtype="float32"),
                {"units": f"seconds since {epoch}"},
            ),
            "Latitude": ("nray", np.linspace(-80, 80, profiles, dtype="float32")),
            "Longitude": ("nray", np.zeros(profiles, "float32")),
        }
    )
    data.to_netcdf(path, group="Data_Fields", mode="a", engine="h5netcdf")
    geo.to_netcdf(path, group="Geolocation_Fields", mode="a", engine="h5netcdf")


def test_read_orbit_decodes(tmp_path):
    """Reflectivity is scaled to dBZ with fill NaN, and time is epoch plus profile seconds."""
    write_orbit(tmp_path / "o.nc", "2010-06-01 00:09:56.000000", 6, 21766)
    ds = cloudsat.read_orbit(tmp_path / "o.nc")
    assert dict(ds.sizes) == {"time": 6, "bin": 4}
    assert np.isnan(ds.Radar_Reflectivity.values[0, 0])
    np.testing.assert_allclose(ds.Radar_Reflectivity.values[1, 0], -35.17, atol=1e-4)
    assert ds.time.values[0] == np.datetime64("2010-06-01T00:09:56")
    assert set(ds.orbit.values) == {21766}


def test_day_clips_and_dedups(local_config, tmp_path, monkeypatch):
    """Two orbits spanning midnight give the day's profiles once, and a re-run adds none."""
    write_orbit(tmp_path / "a.nc", "2010-05-31 23:58:00", 300, 1)
    write_orbit(tmp_path / "b.nc", "2010-06-01 00:01:00", 300, 2)
    p = cloudsat.CloudSatGeoprofProvider(config=local_config)
    monkeypatch.setattr(p, "list_orbits", lambda day: [{"n": "a"}, {"n": "b"}])
    monkeypatch.setattr(cloudsat, "data_link", lambda e: e["n"])
    monkeypatch.setattr(p, "download", lambda url, d: tmp_path / f"{url}.nc")
    day = pd.Timestamp("2010-06-01")
    assert p.run_partition(day)
    store = p.get_icechunk_repo().readonly_session("main").store
    ds = xr.open_zarr(store, consolidated=False)
    t = ds.time.values
    assert t.min() >= np.datetime64("2010-06-01") and (np.diff(t) > np.timedelta64(0)).all()
    # a: 23:58:00 + 0..299 s -> 180 s past midnight in the day; b: 00:01:00 + 0..299 s
    # a covers 00:00:00-00:02:59 of the day, b 00:01:00-00:05:59: union is 00:00:00-00:05:59
    assert len(t) == 360
    assert not p.missing_timesteps(pd.DatetimeIndex([day]))


def _profiles(day: str, n: int) -> xr.Dataset:
    times = pd.Timestamp(day) + pd.to_timedelta(np.arange(n), unit="s")
    return xr.Dataset(
        {
            "Radar_Reflectivity": (
                ("time", "bin"),
                np.arange(n * 3, dtype="float32").reshape(n, 3),
            ),
            "orbit": ("time", np.full(n, 7, "int32")),
        },
        coords={"time": ("time", times.values)},
    )


def test_append_part_way_through_a_stored_chunk(local_config):
    """A day whose dask chunks straddle stored chunk boundaries still appends unchanged."""
    from planetary_datasets.providers.observations._points import append_point_observations

    p = cloudsat.CloudSatGeoprofProvider(config=local_config)
    repo = p.get_icechunk_repo()
    first, second = _profiles("2006-07-24", 7), _profiles("2006-07-25", 13)
    assert append_point_observations(repo, first, chunk_rows=5)
    assert p.write_to_icechunk(repo, second.chunk({"time": 4}))
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    expected = xr.concat([first, second], dim="time")
    np.testing.assert_array_equal(ds.time.values, expected.time.values)
    np.testing.assert_array_equal(ds.Radar_Reflectivity.values, expected.Radar_Reflectivity.values)
