"""OMPS-LP aerosol day files: synthetic HDF5, no network."""

from __future__ import annotations

import pathlib

import h5py
import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers.polar import omps_lp

EVENTS, SLITS, WAVES, LEVELS = 4, 3, 6, 5


def write_day(path: pathlib.Path, date: int = 20240301) -> None:
    """A file shaped like OMPS_NPP_LP_L2_AER_DAILY with a fill value in the extinction."""
    with h5py.File(path, "w") as f:
        g = f.create_group("GeolocationFields")
        g["Date"] = np.int32(date)
        g["SecondsInDay"] = np.array([0, 19, 38, 56], "int32")
        g["EventNumber"] = np.arange(EVENTS, dtype="int32")
        g["OrbitNumber"] = np.full(EVENTS, 63952, "int32")
        g["SwathLevelQualityFlags"] = np.zeros(EVENTS, "int16")
        for name in (
            "Latitude",
            "Longitude",
            "SolarZenithAngle",
            "SingleScatteringAngle",
            "EnhancedAerosolHeight",
            "CloudHeight",
            "PSCHeight",
        ):
            g[name] = np.arange(EVENTS * SLITS, dtype="float32").reshape(EVENTS, SLITS)
        g["RetrievalFlag"] = np.zeros((EVENTS, SLITS), "int8")
        a = f.create_group("AncillaryData")
        a["Pressure"] = np.full((EVENTS, SLITS, LEVELS), 100.0, "float32")
        a["Temperature"] = np.full((EVENTS, SLITS, LEVELS), 220.0, "float32")
        a["TropopauseAltitude"] = np.full((EVENTS, SLITS), 16.0, "float32")
        p = f.create_group("ProfileFields")
        ext = np.arange(EVENTS * SLITS * WAVES * LEVELS, dtype="float32").reshape(
            EVENTS, SLITS, WAVES, LEVELS
        )
        ext[0, 0, 0, 0] = omps_lp.FILL
        p["RetrievedExtCoeff"] = ext
        p["ExtCoeffError"] = np.ones_like(ext)
        p["TotalColumnStratosphericAerosol"] = np.ones((EVENTS, SLITS, WAVES), "float32")
        p["Altitude"] = np.arange(LEVELS, dtype="float32") + 0.5
        p["Wavelength"] = np.linspace(510, 997, WAVES)
        f["DimCrossTrack"] = np.arange(1, SLITS + 1, dtype="int32")


def test_day_is_a_profile_table(tmp_path):
    path = tmp_path / "day.h5"
    write_day(path)
    ds = omps_lp.read_day(path)
    assert ds.sizes == {"time": EVENTS * SLITS, "altitude": LEVELS, "wavelength": WAVES}
    assert ds["time"].values[-1] == np.datetime64("2024-03-01T00:00:56", "ns")
    assert (np.diff(ds["time"].values.astype("int64")) >= 0).all()
    assert list(ds["slit"].values[:4]) == [0, 1, 2, 0]
    assert np.isnan(ds["extinction"].values[0, 0, 0])
    # event 1, slit 2 is row 5; its value is the file's [1, 2, 2, 3]
    with h5py.File(path) as f:
        expected = f["ProfileFields/RetrievedExtCoeff"][1, 2, 2, 3]
    assert ds["extinction"].values[5, 2, 3] == expected


def test_provider_writes_a_day_and_appends_the_next(tmp_path, local_config):
    provider = omps_lp.OmpsLpNppProvider()
    for date in (20240301, 20240302):
        path = tmp_path / f"{date}.h5"
        write_day(path, date)
        ds = provider.process([str(path)], pd.Timestamp(str(date)))
        assert ds.attrs["doi"] == "10.5067/6X1B487WO4W1"
        assert "license" in ds.attrs
        assert provider.write_to_icechunk(provider.get_icechunk_repo(), ds)
    stored = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert stored.sizes["time"] == 2 * EVENTS * SLITS
