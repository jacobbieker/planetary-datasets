"""ASO 50 m snow pixels: synthetic GeoTIFFs, no network."""

from __future__ import annotations

import pathlib

import numpy as np
import pandas as pd
import pytest
import xarray as xr

rasterio = pytest.importorskip("rasterio")
from rasterio.transform import from_origin  # noqa: E402

from planetary_datasets.providers.observations import aso_snow  # noqa: E402


def write_tif(path: pathlib.Path, values: np.ndarray) -> None:
    """A UTM 11N GeoTIFF with 50 m pixels whose corner is near the Tuolumne."""
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=values.shape[0],
        width=values.shape[1],
        count=1,
        dtype="float32",
        crs="EPSG:32611",
        transform=from_origin(254247.0, 4229667.0, 50.0, 50.0),
        nodata=-9999.0,
    ) as dst:
        dst.write(values.astype("float32"), 1)


def make_flight(directory: pathlib.Path, date: str, with_swe: bool = True) -> list[str]:
    depth = np.array([[1.0, -9999.0, 2.0], [3.0, 4.0, -9999.0]])
    files = [directory / f"ASO_50M_SD_USCATB_{date}.tif"]
    write_tif(files[0], depth)
    if with_swe:
        swe = np.where(depth == -9999.0, -9999.0, depth * 0.4)
        files.append(directory / f"ASO_50M_SWE_USCATB_{date}.tif")
        write_tif(files[1], swe)
    return [str(f) for f in files]


def test_flight_pixels_drop_fill_and_locate_pixels(tmp_path):
    files = make_flight(tmp_path, "20130403")
    ds = aso_snow.flight_pixels(
        {"SD": pathlib.Path(files[0]), "SWE": pathlib.Path(files[1])}, "USCATB", "20130403"
    )
    assert ds.sizes["time"] == 4
    assert sorted(ds["snow_depth"].values) == [1.0, 2.0, 3.0, 4.0]
    assert np.allclose(ds["swe"].values, 0.4 * ds["snow_depth"].values)
    assert (ds["utm_epsg"] == 32611).all()
    assert abs(float(ds["latitude"].mean()) - 37.8) < 0.5
    assert ds["time"].values[0] == np.datetime64("2013-04-03", "ns")


def test_depth_only_flight_has_nan_swe(tmp_path):
    files = make_flight(tmp_path, "20130410", with_swe=False)
    ds = aso_snow.flight_pixels({"SD": pathlib.Path(files[0])}, "USCATB", "20130410")
    assert np.isnan(ds["swe"].values).all()


def test_year_is_ascending_and_written(tmp_path, local_config):
    files = make_flight(tmp_path, "20130501") + make_flight(tmp_path, "20130403")
    provider = aso_snow.AsoSnowProvider()
    ds = provider.process(files, pd.Timestamp("2013-01-01"))
    assert (np.diff(ds["time"].values.astype("int64")) >= 0).all()
    assert ds.sizes["time"] == 8 and "license" in ds.attrs
    assert provider.write_to_icechunk(provider.get_icechunk_repo(), ds)
    stored = xr.open_zarr(
        provider.get_icechunk_repo().readonly_session("main").store, consolidated=False
    )
    assert stored.sizes["time"] == 8


def test_files_on_the_3m_grid_are_skipped(tmp_path):
    path = tmp_path / "ASO_50M_SD_USCATB_20150403.tif"
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=4,
        width=4,
        count=1,
        dtype="float32",
        crs="EPSG:32611",
        transform=from_origin(254247.0, 4229667.0, 3.0, 3.0),
        nodata=-9999.0,
    ) as dst:
        dst.write(np.ones((4, 4), "float32"), 1)
    ds = aso_snow.flight_pixels({"SD": path}, "USCATB", "20150403")
    assert ds.sizes["time"] == 0


def test_depth_and_swe_on_different_grids_skip_the_flight(tmp_path):
    depth = tmp_path / "ASO_50M_SD_USCATB_20130403.tif"
    swe = tmp_path / "ASO_50M_SWE_USCATB_20130403.tif"
    for path, west in ((depth, 254247.0), (swe, 264247.0)):
        with rasterio.open(
            path,
            "w",
            driver="GTiff",
            height=2,
            width=2,
            count=1,
            dtype="float32",
            crs="EPSG:32611",
            transform=from_origin(west, 4229667.0, 50.0, 50.0),
            nodata=-9999.0,
        ) as dst:
            dst.write(np.ones((2, 2), "float32"), 1)
    ds = aso_snow.flight_pixels({"SD": depth, "SWE": swe}, "USCATB", "20130403")
    assert ds.sizes["time"] == 0


def test_a_crs_without_an_epsg_code_gets_its_zone_code():
    crs = rasterio.crs.CRS.from_proj4("+proj=utm +zone=11 +ellps=GRS80 +units=m +no_defs")
    assert aso_snow.utm_epsg(crs) == 32611
    south = rasterio.crs.CRS.from_proj4("+proj=utm +zone=19 +south +ellps=GRS80 +units=m +no_defs")
    assert aso_snow.utm_epsg(south) == 32719


def test_year_with_no_usable_files_writes_nothing(tmp_path, local_config):
    provider = aso_snow.AsoSnowProvider()
    ds = provider.process(["not_an_aso_file.tif"], pd.Timestamp("2015-01-01"))
    assert ds.sizes["time"] == 0
    assert provider.process([], pd.Timestamp("2015-01-01")).sizes["time"] == 0
    assert not provider.write_to_icechunk(provider.get_icechunk_repo(), ds)


def test_a_nad83_utm_flight_is_stored_with_its_zone_code_and_located(tmp_path):
    path = tmp_path / "ASO_50M_SD_USCATB_20130403.tif"
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=2,
        width=2,
        count=1,
        dtype="float32",
        crs="EPSG:26911",
        transform=from_origin(254247.0, 4229667.0, 50.0, 50.0),
        nodata=-9999.0,
    ) as dst:
        dst.write(np.ones((2, 2), "float32"), 1)
    ds = aso_snow.flight_pixels({"SD": path}, "USCATB", "20130403")
    assert (ds["utm_epsg"] == 32611).all()
    assert abs(float(ds["latitude"].mean()) - 38.2) < 0.5
    assert abs(float(ds["longitude"].mean()) + 119.7) < 0.5
