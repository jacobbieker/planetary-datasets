"""Offline tests for the GDP hourly virtual store, against a small Zarr v2 ragged array."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr

from planetary_datasets.providers.observations import gdp_hourly
from planetary_datasets.providers.observations.gdp_hourly import (
    PARTITION,
    GDPHourlyProvider,
    latest_version,
    open_gdp_hourly,
    open_store,
    stored_version,
    trajectory_index,
)

#: Three drifters: 5 hours in 2000, none (an empty trajectory), 4 hours in 2001.
ROWSIZE = np.array([5, 0, 4], dtype="int32")


def gdp_like(path, ve_offset: float = 0.0) -> str:
    """A Zarr v2 store laid out like the GDP release, with its encodings."""
    t1 = pd.date_range("2000-01-01T00:00", periods=5, freq="h")
    t3 = pd.date_range("2001-06-01T12:00", periods=4, freq="h")
    seconds = np.concatenate([t1, t3]).astype("datetime64[s]").astype("int64").astype("float64")
    ds = xr.Dataset(
        {
            "rowsize": ("traj", ROWSIZE, {"sample_dimension": "obs"}),
            "typebuoy": ("traj", np.array([b"SVP", b"SVPB", b"SVP"], dtype="S10")),
            "WMO": ("traj", np.array([11, 22, 33], dtype="int32")),
            "lat": ("obs", np.array([10.0, 10.5, 11.0, 11.5, 12.0, -40, -40.5, -41, -41.5])),
            "lon": ("obs", np.array([-30.0, -30.1, -30.2, -30.3, -30.4, 150, 151, 152, 153])),
            "ve": ("obs", (np.arange(9, dtype="float32") / 10 + ve_offset)),
            "sst": ("obs", np.linspace(280, 290, 9).astype("float32")),
            "flg_sst": ("obs", np.arange(9, dtype="int8") % 3),
        },
        coords={
            "id": ("traj", np.array([101, 102, 103], dtype="int64")),
            "time": ("obs", seconds, {"units": "seconds since 1970-01-01 00:00:00"}),
        },
        attrs={"title": "Global Drifter Program hourly drifting buoy collection"},
    )
    url = str(path / "gdp-v9.9.zarr")
    encoding = {v: {"chunks": (4,)} for v in ("lat", "lon", "ve", "sst", "flg_sst", "time")}
    ds.to_zarr(url, zarr_format=2, consolidated=True, encoding=encoding, mode="w")
    return f"file://{url}"


@pytest.fixture
def source(tmp_path):
    return gdp_like(tmp_path / "src")


def test_latest_version_picks_the_highest_release():
    names = [
        "noaa-oar-hourly-gdp-pds/latest/gdp-v2.01.zarr",
        "noaa-oar-hourly-gdp-pds/latest/gdp-v2.01.1.zarr",
        "noaa-oar-hourly-gdp-pds/latest/gdp_v2.00.zarr",
        "noaa-oar-hourly-gdp-pds/latest/gdp-v2.01.1.nc",
    ]
    assert latest_version(names) == "2.01.1"
    with pytest.raises(FileNotFoundError):
        latest_version(["noaa-oar-hourly-gdp-pds/latest/gdp-v2.01.1.nc"])


def test_trajectory_index_spans_each_drifter(source):
    index = trajectory_index(gdp_hourly.open_source(source))
    np.testing.assert_array_equal(index["traj_obs_start"].values, [0, 5, 5])
    assert index["traj_time_min"].values[0] == np.datetime64("2000-01-01T00:00", "ns")
    assert index["traj_time_max"].values[2] == np.datetime64("2001-06-01T15:00", "ns")
    assert np.isnat(index["traj_time_min"].values[1])
    np.testing.assert_allclose(index["traj_lat_min"].values[[0, 2]], [10.0, -41.5])
    np.testing.assert_allclose(index["traj_lon_max"].values[[0, 2]], [-30.0, 153])


def test_rowsize_must_match_obs(source):
    ds = gdp_hourly.open_source(source)
    with pytest.raises(ValueError, match="rowsize"):
        trajectory_index(ds.assign(rowsize=("traj", np.array([5, 0, 3], dtype="int32"))))


def test_release_is_written_once_as_references(local_config, source):
    provider = GDPHourlyProvider(source=source, version="9.9")
    assert provider.run_partition(PARTITION)
    repo = provider.get_icechunk_repo()
    assert stored_version(repo) == "9.9"
    # The upstream arrays are references into the source, not copies.
    refs = [c for c in repo.readonly_session("main").all_virtual_chunk_locations() if "/ve/" in c]
    assert refs and all(c.startswith("file://") for c in refs)
    ds = open_store(repo)
    np.testing.assert_array_equal(ds["ve"].values, np.arange(9, dtype="float32") / 10)
    assert ds["time"].values[5] == np.datetime64("2001-06-01T12:00", "ns")
    assert ds["typebuoy"].values[1] == b"SVPB"
    assert ds.attrs["partitions_written"] == ["9.9"]
    assert "Public domain" in ds.attrs["license"]
    # Re-running is a no-op.
    again = GDPHourlyProvider(source=source, version="9.9")
    assert not again.run_partition(PARTITION)


def test_a_new_release_replaces_the_old(local_config, tmp_path, source):
    assert GDPHourlyProvider(source=source, version="9.9").run_partition(PARTITION)
    newer = gdp_like(tmp_path / "src2", ve_offset=100.0)
    provider = GDPHourlyProvider(source=newer, version="10.0")
    assert provider.run_partition(PARTITION)
    ds = open_store(provider.get_icechunk_repo())
    assert ds.attrs["gdp_version"] == "10.0"
    assert float(ds["ve"].values[0]) == pytest.approx(100.0)


def test_open_gdp_hourly_reads_only_matching_drifters(local_config, source):
    provider = GDPHourlyProvider(source=source, version="9.9")
    provider.run_partition(PARTITION)
    repo = provider.get_icechunk_repo()
    out = open_gdp_hourly("2000-01-01T01:00", "2000-01-01T03:00", repo=repo)
    assert out.sizes["obs"] == 2
    np.testing.assert_array_equal(out["id"].values, [101])
    np.testing.assert_allclose(out["ve"].values, [0.1, 0.2], rtol=1e-6)
    np.testing.assert_array_equal(out["traj_index"].values, [0, 0])

    box = open_gdp_hourly("2000-01-01", "2002-01-01", bbox=(140, -45, 160, -40.2), repo=repo)
    np.testing.assert_array_equal(box["id"].values, [103])
    np.testing.assert_allclose(box["lat"].values, [-40.5, -41, -41.5])

    none = open_gdp_hourly("1990-01-01", "1990-02-01", variables=["ve"], repo=repo)
    assert none.sizes["obs"] == 0
    assert set(none.data_vars) >= {"ve", "traj_index"}


def test_missing_until_the_release_is_stored(local_config, source):
    provider = GDPHourlyProvider(source=source, version="9.9")
    assert provider.missing_timesteps(pd.DatetimeIndex([PARTITION])) == [PARTITION]
    provider.run_partition(PARTITION)
    assert provider.missing_timesteps(pd.DatetimeIndex([PARTITION])) == []
    assert zarr.open_group(provider.get_icechunk_repo().readonly_session("main").store, mode="r")
