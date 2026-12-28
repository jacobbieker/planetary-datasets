"""VIIRS Deep Blue aerosol references: synthetic granules, no network."""

from __future__ import annotations

import pathlib
import shutil

import h5py
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.virtualized import earthdata_virtual as ev
from planetary_datasets.providers.virtualized import viirs_aerdb

ROWS, COLS = 4, 6
SHORT = "AERDB_L2_VIIRS_NOAA20"


def url_for(stamp: str) -> str:
    """The LAADS download link of a granule starting at ``YYYY-MM-DDTHH:MM``."""
    t = pd.Timestamp(stamp)
    name = f"{SHORT}.A{t:%Y}{t.dayofyear:03d}.{t:%H%M}.021.2025000000000.nc"
    return f"https://data.laadsdaac.earthdatacloud.nasa.gov/prod-lads/{SHORT}/{name}"


def write_granule(path: pathlib.Path, offset: float) -> None:
    """A tiny file shaped like AERDB: whole-array chunks, anonymous dims, static 1-D axes."""
    with h5py.File(path, "w") as f:
        for name in ("Aerosol_Optical_Thickness_550_Land", "Latitude", "Longitude"):
            values = np.arange(ROWS * COLS, dtype="float32").reshape(ROWS, COLS) + offset
            values[0, 0] = -999.0  # a source fill stays as published
            f.create_dataset(name, data=values, chunks=(ROWS, COLS), compression="gzip")
        f.create_dataset(
            "Spectral_Aerosol_Optical_Thickness_Land",
            data=np.full((3, ROWS, COLS), offset, dtype="float32"),
            chunks=(3, ROWS, COLS),
            compression="gzip",
        )
        f.create_dataset("Land_Bands", data=np.array([412.0, 488.0, 670.0], dtype="float32"))


@pytest.fixture
def provider(local_config, tmp_path, monkeypatch):
    """The NOAA-20 provider on a local store with two synthetic granules in one day."""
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

    p = viirs_aerdb.PROVIDERS["noaa20"](config=local_config, fetcher=fetch)
    entries = [
        {"links": [{"href": url_for(s)}], "time_start": f"{s}:00.000Z", "time_end": f"{s}:59Z"}
        for s in stamps
    ]
    monkeypatch.setattr(p, "list_granules", lambda day: entries)
    return p


def test_granules_become_time_steps_with_fills_untouched(provider):
    """Each granule is a time step; dimensions are named by length; static axes written once."""
    assert provider.run_partition(pd.Timestamp("2024-06-01"))
    assert not provider.run_partition(pd.Timestamp("2024-06-01"))  # nothing newer
    repo = provider.get_icechunk_repo()
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False, mask_and_scale=False)
    assert list(ds.time.values) == [
        np.datetime64("2024-06-01T00:00", "ns"),
        np.datetime64("2024-06-01T00:06", "ns"),
    ]
    assert ds.Aerosol_Optical_Thickness_550_Land.dims == ("time", f"d{ROWS}", f"d{COLS}")
    assert ds.Spectral_Aerosol_Optical_Thickness_Land.dims[1] == "d3"
    assert ds.Land_Bands.shape == (3,) and "time" not in ds.Land_Bands.dims
    assert provider.attrs["doi"] == "10.5067/VIIRS/AERDB_L2_VIIRS_NOAA20.021"
    assert ds.attrs["doi"] == provider.attrs["doi"]


def test_references_point_at_laads_bucket(provider):
    """Chunk references are the prod-lads objects, with no credentials in them."""
    provider.run_partition(pd.Timestamp("2024-06-01"))
    session = provider.get_icechunk_repo().readonly_session("main")
    locations = set(session.all_virtual_chunk_locations())
    assert locations and all(loc.startswith(f"s3://prod-lads/{SHORT}/") for loc in locations)


def test_laads_links():
    """LAADS links map to the prod-lads bucket and are picked from CMR links."""
    bucket, key, s3 = ev.https_to_s3(url_for("2024-06-01T00:00"))
    assert bucket == "prod-lads" and s3 == f"s3://prod-lads/{key}"
    entry = {
        "links": [
            {"href": "https://data.laadsdaac.earthdatacloud.nasa.gov/s3credentials"},
            {"href": url_for("2024-06-01T00:00")},
            {"href": s3},
        ]
    }
    assert ev.data_link(entry) == url_for("2024-06-01T00:00")
