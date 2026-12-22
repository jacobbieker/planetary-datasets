"""SMAP L3 references: synthetic granules, no network."""

from __future__ import annotations

import pathlib
import shutil

import h5py
import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import earthdata
from planetary_datasets.providers.polar import smap
from planetary_datasets.providers.virtualized import earthdata_virtual as ev

ROWS, COLS = 4, 6
BUCKET = "nsidc-cumulus-prod-protected"


def url_for(day: str) -> str:
    """The NSIDC download link of a day's granule."""
    d = day.replace("-", "")
    return (
        f"https://data.nsidc.earthdatacloud.nasa.gov/{BUCKET}/SMAP/SPL3SMP_E/006/"
        f"{day.replace('-', '/')}/SMAP_L3_SM_P_E_{d}_R19240_001.h5"
    )


def write_granule(path: pathlib.Path, day: str, offset: float = 0.0) -> None:
    """A small granule shaped like SPL3SMP_E: row-chunked gzip groups for both halves."""
    lat = np.linspace(80, -80, ROWS, dtype="float32")
    lon = np.linspace(-180, 180, COLS, dtype="float32")
    with h5py.File(path, "w") as f:
        f.create_group("Metadata/Extent").attrs["rangeBeginningDateTime"] = f"{day}T00:00:00.000Z"
        for half, group in smap.HALVES.items():
            g = f.create_group(group)
            for variable in smap.VARIABLES:
                name = smap.file_name(variable, half)
                dtype = "uint16" if "flag" in variable else "float32"
                if variable == "tb_time_seconds":
                    dtype = "float64"
                values = np.arange(ROWS * COLS, dtype=dtype).reshape(ROWS, COLS) + offset
                g.create_dataset(name, data=values, chunks=(1, COLS), compression="gzip")
            if half == "am":
                la = np.repeat(lat[:, None], COLS, 1)
                lo = np.repeat(lon[None], ROWS, 0)
                la[0, :3] = -9999.0
                lo[:, 0] = np.where(np.arange(ROWS) < 2, -9999.0, lo[:, 0])
                g.create_dataset("latitude", data=la, chunks=(1, COLS), compression="gzip")
                g.create_dataset("longitude", data=lo, chunks=(1, COLS), compression="gzip")
            g.create_dataset("tb_time_utc", data=np.array([b"x"] * ROWS * COLS).reshape(ROWS, COLS))


def fetcher(days: dict[str, pathlib.Path]):
    """A fetcher that copies the local file standing in for each link."""

    def fetch(url: str, directory: pathlib.Path) -> pathlib.Path:
        dest = directory / url.rsplit("/", 1)[1]
        shutil.copy(days[url], dest)
        return dest

    return fetch


@pytest.fixture
def provider(local_config, tmp_path, monkeypatch):
    """The provider on a local store, listing two synthetic days."""
    src = tmp_path / "src"
    src.mkdir()
    days = {}
    for i, day in enumerate(["2024-06-01", "2024-06-02"]):
        write_granule(src / f"{day}.h5", day, offset=float(i))
        days[url_for(day)] = src / f"{day}.h5"
    p = smap.SmapL3Provider(config=local_config, fetcher=fetcher(days))
    monkeypatch.setattr(
        p,
        "list_granules",
        lambda day: [{"links": [{"href": url_for(f"{day:%Y-%m-%d}")}]}]
        if f"{day:%Y-%m-%d}" in {"2024-06-01", "2024-06-02"}
        else [],
    )
    return p


def test_grid_axes_ignore_fill(tmp_path):
    """Axes come from the valid cells, not the fill."""
    path = tmp_path / "g.h5"
    write_granule(path, "2024-06-01")
    lat, lon = smap.grid_axes(path)
    np.testing.assert_allclose(lat, np.linspace(80, -80, ROWS))
    np.testing.assert_allclose(lon, np.linspace(-180, 180, COLS))
    assert smap.day_of(path) == np.datetime64("2024-06-01", "ns")


def test_references_point_at_s3_and_append(provider):
    """References are the bucket's, days append, and repeats write nothing."""
    assert provider.run_partition(pd.Timestamp("2024-06-01"))
    assert provider.run_partition(pd.Timestamp("2024-06-02"))
    assert not provider.run_partition(pd.Timestamp("2024-06-02"))  # already stored
    assert not provider.run_partition(pd.Timestamp("2024-06-03"))  # nothing listed
    store = provider.get_icechunk_repo().readonly_session("main").store
    ds = xr.open_zarr(store, consolidated=False, decode_times=True)
    assert list(ds.time.values) == [
        np.datetime64("2024-06-01", "ns"),
        np.datetime64("2024-06-02", "ns"),
    ]
    assert ds.am_soil_moisture.shape == (2, ROWS, COLS)
    assert "pm_tb_h_corrected" in ds and "am_tb_time_utc" not in ds
    np.testing.assert_allclose(ds.latitude, np.linspace(80, -80, ROWS))
    assert ds.attrs["doi"] == "10.5067/M20OXIZHY3RJ"
    assert "restrictions" in ds.attrs["license"]
    # the chunk paths are the bucket's, with no credentials in them
    session = provider.get_icechunk_repo().readonly_session("main")
    locations = set(session.all_virtual_chunk_locations())
    assert locations and all(
        loc.startswith(f"s3://{BUCKET}/SMAP/SPL3SMP_E/006/2024/06/0") for loc in locations
    )
    assert not any("@" in loc or "token" in loc.lower() for loc in locations)


def test_https_to_s3_and_data_link():
    """Links map to their bucket and the data link is picked from CMR links."""
    assert ev.https_to_s3(url_for("2024-06-01"))[2].startswith(f"s3://{BUCKET}/SMAP/")
    entry = {
        "links": [
            {"href": "https://data.nsidc.earthdatacloud.nasa.gov/s3credentials"},
            {"href": url_for("2024-06-01") + ".iso.xml"},
            {"href": url_for("2024-06-01")},
        ]
    }
    assert ev.data_link(entry) == url_for("2024-06-01")
    with pytest.raises(ValueError):
        ev.https_to_s3("https://example.com/x.h5")


def test_login_from_netrc(local_config, tmp_path, monkeypatch):
    """The login falls back to ~/.netrc and is required."""
    home = tmp_path / "home"
    home.mkdir()
    rc = home / ".netrc"
    rc.write_text("machine urs.earthdata.nasa.gov login someone password hunter2\n")
    rc.chmod(0o600)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.delenv("EARTHDATA_USERNAME", raising=False)
    monkeypatch.delenv("EARTHDATA_PASSWORD", raising=False)
    import dataclasses

    cfg = dataclasses.replace(
        local_config,
        credentials=dataclasses.replace(
            local_config.credentials, earthdata_username=None, earthdata_password=None
        ),
    )
    assert earthdata.earthdata_login(cfg) == ("someone", "hunter2")  # fixture, not a real login
    rc.write_text("")
    with pytest.raises(earthdata.MissingCredential):
        earthdata.earthdata_login(cfg)


def test_copy_provider_stores_the_arrays(local_config, tmp_path, monkeypatch):
    """Copy mode stores decoded arrays, appends days and skips a stored day."""
    src = tmp_path / "copy-src"
    src.mkdir()
    for i, day in enumerate(["2024-06-01", "2024-06-02"]):
        write_granule(src / f"{day}.h5", day, offset=float(i))
    p = smap.SmapL3CopyProvider(config=local_config)

    def fetch(it, temp_dir=None, **kw):
        path = src / f"{pd.Timestamp(it):%Y-%m-%d}.h5"
        return [str(path)] if path.exists() else []

    monkeypatch.setattr(p, "fetch", fetch)
    monkeypatch.setattr(p, "process", lambda f, it, temp_dir=None: _unchunked(p, f))
    assert p.run_partition(pd.Timestamp("2024-06-01"))
    assert p.run_partition(pd.Timestamp("2024-06-02"))
    assert not p.run_partition(pd.Timestamp("2024-06-02"))
    ds = xr.open_zarr(p.get_icechunk_repo().readonly_session("main").store, consolidated=False)
    assert ds.am_soil_moisture.shape == (2, ROWS, COLS)
    assert ds.am_soil_moisture.dtype == np.float32
    np.testing.assert_allclose(ds.pm_albedo.isel(time=1, y=1, x=2), 9)
    assert ds.attrs["doi"] == "10.5067/M20OXIZHY3RJ" and "copied" in ds.attrs["source"]


def _unchunked(provider, files):
    ds = smap.read_halves(pathlib.Path(files[0])).assign_attrs(smap.ATTRS)
    ds.attrs["source"] = smap.ATTRS["source"].replace("references; no data copied", "copied")
    return ds


def test_read_halves_masks_float_fills(tmp_path):
    """-9999 float fills become NaN."""
    path = tmp_path / "g.h5"
    write_granule(path, "2024-06-01")
    with h5py.File(path, "a") as f:
        f["Soil_Moisture_Retrieval_Data_AM/soil_moisture"][0, 0] = -9999.0
    ds = smap.read_halves(path)
    assert np.isnan(ds.am_soil_moisture.values[0, 0, 0])
