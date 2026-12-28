"""VIIRS Dark Target aerosol references: synthetic grouped granules, no network."""

from __future__ import annotations

import pathlib
import shutil

import h5py
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.virtualized import viirs_aerdb, viirs_aerdt

ROWS, COLS = 4, 6
SHORT = "AERDT_L2_VIIRS_NOAA20"


def url_for(stamp: str) -> str:
    """The LAADS download link of a granule starting at ``YYYY-MM-DDTHH:MM``."""
    t = pd.Timestamp(stamp)
    name = f"{SHORT}.A{t:%Y}{t.dayofyear:03d}.{t:%H%M}.021.2025000000000.nc"
    return f"https://data.laadsdaac.earthdatacloud.nasa.gov/prod-lads/{SHORT}/{name}"


def write_granule(path: pathlib.Path, offset: float, clash: bool = False) -> None:
    """A tiny grouped file shaped like AERDT: two groups, 6 km swaths and a 7-band array."""
    with h5py.File(path, "w") as f:
        geo = f.create_group("geolocation_data")
        geo.create_dataset(
            "latitude",
            data=np.arange(ROWS * COLS, dtype="float32").reshape(ROWS, COLS) + offset,
            chunks=(ROWS, COLS),
            compression="gzip",
        )
        phys = f.create_group("geophysical_data")
        tau = phys.create_dataset(
            "Optical_Depth_Land_And_Ocean",
            data=np.full((ROWS, COLS), offset, dtype="int16"),
            chunks=(ROWS, COLS),
            compression="gzip",
        )
        tau.attrs["scale_factor"] = np.float32(0.001)
        tau.attrs["_FillValue"] = np.int16(-9999)
        phys.create_dataset(
            "Effective_Optical_Depth_Average_Ocean",
            data=np.full((ROWS, COLS, 7), offset, dtype="int16"),
            chunks=(ROWS, COLS, 7),
            compression="gzip",
        )
        if clash:
            phys.create_dataset(
                "latitude", data=np.zeros((ROWS, COLS), "float32"), chunks=(ROWS, COLS)
            )
        f.create_dataset("Wavelength_Used_ALL", data=np.arange(7, dtype="float32"))


@pytest.fixture
def provider(local_config, tmp_path, monkeypatch):
    """The NOAA-20 Dark Target provider on a local store with two granules."""
    stamps = ["2024-06-01T00:00", "2024-06-01T00:06"]
    files = {}
    for i, stamp in enumerate(stamps):
        path = tmp_path / f"{i}.nc"
        write_granule(path, float(i))
        files[url_for(stamp)] = path

    def fetch(url: str, directory: pathlib.Path) -> pathlib.Path:
        dest = directory / url.rsplit("/", 1)[1]
        shutil.copy(files[url], dest)
        return dest

    p = viirs_aerdt.PROVIDERS["noaa20"](config=local_config, fetcher=fetch)
    entries = [
        {"links": [{"href": url_for(s)}], "time_start": f"{s}:00.000Z", "time_end": f"{s}:59Z"}
        for s in stamps
    ]
    monkeypatch.setattr(p, "list_granules", lambda day: entries)
    return p


def test_grouped_arrays_are_flattened_with_their_group_kept(provider):
    """Arrays of both groups join one dataset, each remembering its source group."""
    assert provider.run_partition(pd.Timestamp("2024-06-01"))
    ds = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store,
        consolidated=False,
        mask_and_scale=False,
    )
    assert list(ds.time.values) == [
        np.datetime64("2024-06-01T00:00", "ns"),
        np.datetime64("2024-06-01T00:06", "ns"),
    ]
    assert ds.latitude.attrs["hdf_group"] == "geolocation_data"
    tau = ds.Optical_Depth_Land_And_Ocean
    assert tau.attrs["hdf_group"] == "geophysical_data"
    assert float(tau.attrs["scale_factor"]) == pytest.approx(0.001)
    assert ds.Effective_Optical_Depth_Average_Ocean.dims == ("time", f"d{ROWS}", f"d{COLS}", "d7")
    assert ds.Wavelength_Used_ALL.shape == (7,) and "time" not in ds.Wavelength_Used_ALL.dims
    assert ds.attrs["doi"] == "10.5067/VIIRS/AERDT_L2_VIIRS_NOAA20.021"


def test_same_name_in_two_groups_is_a_hard_error_naming_both(tmp_path):
    """Flattening never overwrites an array: a name in two groups raises, naming both groups."""
    path = tmp_path / "clash.nc"
    write_granule(path, 0.0, clash=True)
    with pytest.raises(ValueError, match="'geolocation_data' and 'geophysical_data'"):
        viirs_aerdb.virtual_variables(path)


def test_a_rerun_fetches_nothing_already_stored(provider):
    """A resumed day skips stored granules before fetching."""
    assert provider.run_partition(pd.Timestamp("2024-06-01"))
    provider._fetcher = lambda url, directory: pytest.fail("fetched a stored granule")
    assert not provider.run_partition(pd.Timestamp("2024-06-01"))


def test_titles_name_the_retrieval():
    """AERDT stores say Dark Target; AERDB stores say Deep Blue."""
    assert "Dark Target" in viirs_aerdt.PROVIDERS["noaa20"].attrs["title"]
    assert "Deep Blue" in viirs_aerdb.PROVIDERS["noaa20"].attrs["title"]
