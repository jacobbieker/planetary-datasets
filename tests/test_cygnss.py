"""CYGNSS L2 day files: synthetic NetCDF, no network."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers.observations import cygnss

N = 6


def write_day(path: pathlib.Path, day: str = "2024-03-01") -> None:
    """A file shaped like a CYGNSS L2 day, with a descending sample and a fill value."""
    seconds = np.array([5.0, 3.0, 1.0, 2.0, 4.0, 0.0])
    ds = xr.Dataset(
        {
            "lat": ("sample", np.linspace(-30, 30, N, dtype="float32")),
            "lon": ("sample", np.array([0, 90, 180, 270, 359.5, 10], "float32")),
            "wind_speed": ("sample", np.array([5, 6, -9999, 8, 9, 10], "float32")),
            "fds_sample_flags": ("sample", np.array([0, 1, 0, 0, 0, 0], "int32")),
            "spacecraft_num": ("sample", np.arange(N, dtype="int8")),
        },
        coords={"sample_time": ("sample", seconds)},
    )
    ds["sample_time"].attrs["units"] = f"seconds since {day} 00:00:00.5"
    ds["wind_speed"].attrs["_FillValue"] = np.float32(-9999)
    ds.to_netcdf(path)
    with xr.open_dataset(path) as _:
        pass


def test_read_day_is_sorted_utc_with_wrapped_longitude(tmp_path):
    path = tmp_path / "day.nc"
    write_day(path)
    ds = cygnss.read_day(path)
    assert ds.sizes["time"] == N
    assert ds["time"].values[0] == np.datetime64("2024-03-01T00:00:00.5", "ns")
    assert (np.diff(ds["time"].values.astype("int64")) > 0).all()
    assert ds["longitude"].min() >= -180 and ds["longitude"].max() < 180
    assert np.isnan(ds["wind_speed"].values).sum() == 1
    assert ds["fds_sample_flags"].dtype == np.dtype("int32")


def test_provider_processes_and_writes_a_day(tmp_path, local_config):
    path = tmp_path / "day.nc"
    write_day(path)
    provider = cygnss.CygnssL2Provider()
    ds = provider.process([str(path)], pd.Timestamp("2024-03-01"))
    assert ds.attrs["doi"] == "10.5067/CYGNS-L2X32"
    assert "CC BY 4.0" in ds.attrs["license"]
    assert provider.write_to_icechunk(provider.get_icechunk_repo(), ds)


def test_second_day_appends_after_the_first(tmp_path, local_config):
    import xarray as xr

    provider = cygnss.CygnssL2Provider()
    for day in ("2024-03-01", "2024-03-02"):
        path = tmp_path / f"{day}.nc"
        write_day(path, day)
        ds = provider.process([str(path)], pd.Timestamp(day))
        assert provider.write_to_icechunk(provider.get_icechunk_repo(), ds)
    stored = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert stored.sizes["observation"] == 2 * N
    assert (np.diff(stored["time"].values.astype("int64")) >= 0).all()


def test_append_does_not_build_the_time_index(tmp_path, local_config, monkeypatch):
    """Opening the stored time coordinate costs memory in proportion to the archive."""
    provider = cygnss.CygnssL2Provider()
    opened = []
    real = xr.open_zarr

    def spy(*args, **kwargs):
        opened.append(kwargs.get("drop_variables"))
        return real(*args, **kwargs)

    monkeypatch.setattr(xr, "open_zarr", spy)
    for day in ("2024-03-01", "2024-03-02"):
        path = tmp_path / f"{day}.nc"
        write_day(path, day)
        ds = provider.process([str(path)], pd.Timestamp(day))
        assert provider.write_to_icechunk(provider.get_icechunk_repo(), ds)
    assert opened and all(drop == ["time"] for drop in opened)


def test_append_with_different_variables_is_refused(tmp_path, local_config):
    provider = cygnss.CygnssL2Provider()
    path = tmp_path / "d1.nc"
    write_day(path, "2024-03-01")
    first = provider.process([str(path)], pd.Timestamp("2024-03-01"))
    assert provider.write_to_icechunk(provider.get_icechunk_repo(), first)
    path = tmp_path / "d2.nc"
    write_day(path, "2024-03-02")
    second = provider.process([str(path)], pd.Timestamp("2024-03-02")).drop_vars("wind_speed")
    assert not provider.write_to_icechunk(provider.get_icechunk_repo(), second)


def test_default_start_is_the_recent_only_backfill():
    assert cygnss.CygnssL2Provider.start == "2023-01-01"
