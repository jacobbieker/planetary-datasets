"""AlphaEarth reader: index filtering, URL mapping, de-quantisation, windowed read, offline."""

from __future__ import annotations

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import rasterio
from pyproj import Transformer
import rasterio.shutil
from rasterio.enums import Resampling
from rasterio.transform import Affine, from_origin
from rasterio.vrt import WarpedVRT

from planetary_datasets.providers.imagery import aef

ZONE = "EPSG:32630"


def write_tile(path, west, north, fill):
    data = np.full((64, 40, 40), fill, dtype="int8")
    data[:, 0, 0] = aef.MASKED
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=40,
        height=40,
        count=64,
        dtype="int8",
        crs=ZONE,
        transform=from_origin(west, north, 10.0, 10.0),
        nodata=aef.MASKED,
    ) as dst:
        dst.write(data)


def corners(west, south, east, north):
    to_wgs = Transformer.from_crs(ZONE, "EPSG:4326", always_xy=True)
    lon, lat = to_wgs.transform([west, east, west, east], [south, south, north, north])
    return min(lon), min(lat), max(lon), max(lat)


@pytest.fixture
def index(tmp_path):
    left, right = tmp_path / "left.tif", tmp_path / "right.tif"
    write_tile(left, 500000.0, 5700400.0, 50)
    write_tile(right, 500400.0, 5700400.0, -50)
    rows = []
    for name, path, west in (("left", left, 500000.0), ("right", right, 500400.0)):
        lon0, lat0, lon1, lat1 = corners(west, 5700000.0, west + 400.0, 5700400.0)
        rows.append((2024, "30N", ZONE, lon0, lat0, lon1, lat1, str(path)))
    rows.append((2023, "30N", ZONE, lon0, lat0, lon1, lat1, str(tmp_path / "other_year.tif")))
    names = [*aef.COLUMNS, "location"]
    table = pa.table({n: list(c) for n, c in zip(names, zip(*rows, strict=True), strict=True)})
    path = tmp_path / "index.parquet"
    pq.write_table(table, path)
    return path


def test_vrt_url_maps_the_index_location_and_keeps_local_paths():
    location = (
        "VRT://vsis3/us-west-2.opendata.source.coop/tge-labs/aef/v1/annual/2024/60S/"
        "xepzqg49n1qoy2qm4-0000000000-0000000000.tiff"
    )
    assert aef.vrt_url(location) == (
        "/vsicurl/https://data.source.coop/tge-labs/aef/v1/annual/2024/60S/"
        "xepzqg49n1qoy2qm4-0000000000-0000000000.vrt"
    )
    assert aef.vrt_url("/tmp/a.tif") == "/tmp/a.tif"


def test_dequantise_follows_the_readme():
    raw = np.array([-128, -127, 0, 51, 127], dtype="int8")
    out = aef.dequantise(raw)
    assert np.isnan(out[0])
    assert out[1] == pytest.approx(-((127 / 127.5) ** 2))
    assert out[2] == 0.0
    assert out[3] == pytest.approx((51 / 127.5) ** 2)
    assert abs(out[4]) <= 1.0


def test_find_files_filters_year_and_box(index):
    box = corners(500050.0, 5700050.0, 500150.0, 5700150.0)
    assert len(aef.find_files(box, 2024, index)) == 1
    assert len(aef.find_files(corners(500050.0, 5700050.0, 500550.0, 5700150.0), 2024, index)) == 2
    assert len(aef.find_files(box, 2023, index)) == 0
    with pytest.raises(ValueError, match="west, south, east, north"):
        aef.find_files((1.0, 1.0, 0.0, 2.0), 2024, index)


def test_read_mosaics_tiles_in_the_zone_and_dequantises(index):
    box = corners(500100.0, 5700100.0, 500700.0, 5700300.0)
    (array,) = aef.read(box, 2024, index)
    assert array.dims == ("band", "y", "x") and array.sizes["band"] == 64
    assert array.attrs["attribution"].startswith("The AlphaEarth Foundations")
    assert array.attrs["license"] == "CC BY 4.0" and array.attrs["crs"] == ZONE
    west = array.sel(x=slice(None, 500390.0)).isel(band=0)
    east = array.sel(x=slice(500410.0, None)).isel(band=0)
    assert np.nanmean(west.values) == pytest.approx((50 / 127.5) ** 2)
    assert np.nanmean(east.values) == pytest.approx(-((50 / 127.5) ** 2))
    assert float(array.x[1] - array.x[0]) == 10.0
    nowhere = corners(500100.0, 5700100.0, 500200.0, 5700200.0)
    assert aef.read(nowhere, 2023, index) == []
    with pytest.raises(ValueError, match="year 2022 is not in the index; it has \\[2023, 2024\\]"):
        aef.read(nowhere, 2022, index)


def index_for(tmp_path, rows):
    names = [*aef.COLUMNS, "location"]
    table = pa.table({n: list(c) for n, c in zip(names, zip(*rows, strict=True), strict=True)})
    path = tmp_path / "zones.parquet"
    pq.write_table(table, path)
    return path


def test_a_box_across_a_utm_zone_boundary_gives_one_array_per_zone(tmp_path):
    centre = (0.0, 51.5)
    rows = []
    for crs, name, fill in (("EPSG:32630", "z30", 40), ("EPSG:32631", "z31", -40)):
        x, y = Transformer.from_crs("EPSG:4326", crs, always_xy=True).transform(*centre)
        west, north = round(x / 10) * 10 - 200.0, round(y / 10) * 10 + 200.0
        path = tmp_path / f"{name}.tif"
        data = np.full((64, 40, 40), fill, dtype="int8")
        with rasterio.open(
            path, "w", driver="GTiff", width=40, height=40, count=64, dtype="int8", crs=crs,
            transform=from_origin(west, north, 10.0, 10.0), nodata=aef.MASKED,
        ) as dst:  # fmt: skip
            dst.write(data)
        to_wgs = Transformer.from_crs(crs, "EPSG:4326", always_xy=True)
        lon, lat = to_wgs.transform([west, west + 400.0], [north - 400.0, north])
        rows.append((2024, crs[-3:-1] + "N", crs, lon[0], lat[0], lon[1], lat[1], str(path)))
    index = index_for(tmp_path, rows)
    box = (-0.0006, 51.4995, 0.0006, 51.5005)
    arrays = aef.read(box, 2024, index)
    assert sorted(a.attrs["crs"] for a in arrays) == ["EPSG:32630", "EPSG:32631"]
    by_crs = {a.attrs["crs"]: a for a in arrays}
    assert np.nanmean(by_crs["EPSG:32630"].values) == pytest.approx((40 / 127.5) ** 2)
    assert np.nanmean(by_crs["EPSG:32631"].values) == pytest.approx(-((40 / 127.5) ** 2))


def test_a_bottom_up_cog_is_read_through_its_vrt(tmp_path):
    rows = np.arange(40, dtype="int8")[:, None] * np.ones((1, 40), dtype="int8")
    data = np.broadcast_to(rows, (64, 40, 40)).copy()
    tif = tmp_path / "tile.tiff"
    with rasterio.open(
        tif, "w", driver="GTiff", width=40, height=40, count=64, dtype="int8", crs=ZONE,
        transform=Affine(10.0, 0, 500000.0, 0, 10.0, 5700000.0), nodata=aef.MASKED,
    ) as dst:  # fmt: skip
        dst.write(data)
    with rasterio.open(tif) as src, WarpedVRT(
        src, transform=from_origin(500000.0, 5700400.0, 10.0, 10.0), width=40, height=40,
        crs=ZONE, resampling=Resampling.nearest,
    ) as vrt:  # fmt: skip
        rasterio.shutil.copy(vrt, tmp_path / "tile.vrt", driver="VRT")
    lon0, lat0, lon1, lat1 = corners(500000.0, 5700000.0, 500400.0, 5700400.0)
    index = index_for(tmp_path, [(2024, "30N", ZONE, lon0, lat0, lon1, lat1, str(tif))])
    assert aef.vrt_url(str(tif)) == str(tmp_path / "tile.vrt")
    (array,) = aef.read(corners(500100.0, 5700100.0, 500300.0, 5700300.0), 2024, index)
    assert float(array.y[0]) > float(array.y[-1])  # north-up
    # the file's first row is its southern edge; north-up reading puts the largest row value first
    raw = array.isel(band=0, x=0).values
    assert raw[0] > raw[-1]
