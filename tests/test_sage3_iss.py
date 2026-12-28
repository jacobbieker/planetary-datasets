"""SAGE III/ISS monthly event files: synthetic NetCDF, no network."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers.polar import sage3_iss

LEVELS, WAVES, RAYS = 4, 3, 2
FILL = np.float32(3.4028235e38)


def write_month(path: pathlib.Path, first: str, seconds: list[int], ids: list[str]) -> None:
    """A file shaped like a g3bsmnc month, event times as seconds from ``first``."""
    n = len(seconds)
    ds = xr.Dataset(
        {
            "datetime": ("datetime", np.array(seconds, "int64")),
            "latitude": ("datetime", np.linspace(-50, 50, n, dtype="float32")),
            "event_id": ("datetime", np.array(ids, dtype=object)),
            "ground_track_datetime": (
                ("datetime", "ground_track_altitude"),
                np.array(seconds, "int64")[:, None] + np.arange(RAYS),
            ),
            "o3": (("datetime", "altitude"), np.full((n, LEVELS), 5.0, "float32")),
            "aerosol_extinction": (
                ("datetime", "altitude", "nominal_aerosol_wavelength"),
                np.full((n, LEVELS, WAVES), 1e-4, "float32"),
            ),
        },
        coords={
            "altitude": np.arange(LEVELS, dtype="float32") + 0.5,
            "ground_track_altitude": np.arange(RAYS, dtype="float32"),
            "nominal_aerosol_wavelength": np.array([384, 520, 1021], "int32"),
        },
    )
    ds["o3"].values[0, 0] = FILL
    ds["o3"].attrs.update({"_FillValue": FILL, "unit": "cm-3"})
    ds["datetime"].attrs["units"] = f"seconds since {first}"
    ds["ground_track_datetime"].attrs["units"] = f"seconds since {first}"
    ds.to_netcdf(path)


def test_month_is_an_event_table(tmp_path):
    path = tmp_path / "m.nc"
    write_month(path, "2017-07-01T00:47:09", [0, 5560, 7699], ["a", "b", "c"])
    ds = sage3_iss.read_month(path)
    assert ds.sizes == {
        "time": 3,
        "altitude": LEVELS,
        "ground_track_altitude": RAYS,
        "nominal_aerosol_wavelength": WAVES,
    }
    assert ds["time"].values[0] == np.datetime64("2017-07-01T00:47:09", "ns")
    assert np.isnan(ds["o3"].values[0, 0]) and ds["o3"].values[1, 0] == 5.0
    assert ds["o3"].attrs["units"] == "cm-3"
    assert ds["ground_track_datetime"].dtype == np.dtype("datetime64[ns]")


def test_month_takes_late_events_of_the_previous_file_and_clips(tmp_path, local_config):
    previous = tmp_path / "jul.nc"
    current = tmp_path / "aug.nc"
    # July file: last event 00:01:53 on 1 August; the August file starts 00:33:26.
    write_month(previous, "2017-07-31T20:00:00", [0, 14400 + 113], ["jul1", "jul2"])
    write_month(current, "2017-08-01T00:33:26", [0, 600], ["aug1", "aug2"])
    provider = sage3_iss.Sage3IssSolarProvider()
    ds = provider.process([str(previous), str(current)], pd.Timestamp("2017-08-01"))
    assert list(ds["event_id"].values) == ["jul2", "aug1", "aug2"]
    assert ds["time"].values[0] == np.datetime64("2017-08-01T00:01:53", "ns")
    assert ds.attrs["doi"].endswith("SOLAR_NetCDF4_L2-V6.0") and "license" in ds.attrs
    assert provider.write_to_icechunk(provider.get_icechunk_repo(), ds)


def test_float_fill_is_masked_without_a_fill_attribute():
    values = np.array([1.0, FILL, 3.0, -999.0], "float32")
    out, _ = sage3_iss.decode_variable(xr.Variable(("time",), values, {"missing_value": -999.0}))
    assert np.isnan(out).tolist() == [False, True, False, True]
