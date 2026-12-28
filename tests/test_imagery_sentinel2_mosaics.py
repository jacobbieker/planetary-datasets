"""Sentinel-2 mosaics reader: quarter checks, tile selection, scaling, notice, offline."""

from __future__ import annotations

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import rasterio
from pyproj import Transformer
from rasterio.transform import from_origin

from planetary_datasets.providers.imagery import sentinel2_mosaics as s2

ZONE = "EPSG:32631"


def write_band(path, west, north, value):
    data = np.full((1, 50, 50), value, dtype="int16")
    data[0, 0, 0] = s2.NODATA
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=50,
        height=50,
        count=1,
        dtype="int16",
        crs=ZONE,
        transform=from_origin(west, north, 10.0, 10.0),
        nodata=s2.NODATA,
    ) as dst:
        dst.write(data)


def to_degrees(west, south, east, north):
    to_wgs = Transformer.from_crs(ZONE, "EPSG:4326", always_xy=True)
    lon, lat = to_wgs.transform([west, east, west, east], [south, south, north, north])
    return min(lon), min(lat), max(lon), max(lat)


@pytest.fixture
def items(tmp_path):
    rows = {"id": [], "proj:code": [], "proj:bbox": []}
    for band in s2.BANDS:
        rows[f"{band}_href"] = []
    for name, west, scale in (("west", 400000.0, 1000), ("east", 400500.0, 2000)):
        rows["id"].append(name)
        rows["proj:code"].append(ZONE)
        rows["proj:bbox"].append([west, 5600000.0, west + 500.0, 5600500.0])
        for i, band in enumerate(s2.BANDS):
            path = tmp_path / f"{name}_{band}.tif"
            write_band(path, west, 5600500.0, scale + i)
            rows[f"{band}_href"].append(str(path))
    far = [800000.0, 5600000.0, 800500.0, 5600500.0]
    rows["id"].append("far")
    rows["proj:code"].append(ZONE)
    rows["proj:bbox"].append(far)
    for band in s2.BANDS:
        rows[f"{band}_href"].append(str(tmp_path / "missing.tif"))
    path = tmp_path / "items.parquet"
    pq.write_table(pa.table(rows), path)
    return path


def test_quarter_checks_and_attribution():
    s2.check_quarter(2017, 1)
    s2.check_quarter(2025, 4)
    for year, quarter in ((2016, 4), (2026, 1), (2024, 5)):
        with pytest.raises(ValueError, match="outside the catalog"):
            s2.check_quarter(year, quarter)
    assert s2.attribution(2024) == "Contains modified Copernicus Sentinel data 2024"
    assert s2.items_url(2024, 2).endswith("/mosaics/quarter=2024.Q2/items.parquet")


def test_find_tiles_selects_by_box_in_the_tile_crs(items):
    box = to_degrees(400100.0, 5600100.0, 400200.0, 5600200.0)
    assert list(s2.find_tiles(box, 2024, 2, items)["id"]) == ["west"]
    both = to_degrees(400100.0, 5600100.0, 400800.0, 5600200.0)
    assert sorted(s2.find_tiles(both, 2024, 2, items)["id"]) == ["east", "west"]
    with pytest.raises(ValueError, match="west, south, east, north"):
        s2.find_tiles((2.0, 1.0, 1.0, 2.0), 2024, 2, items)


def test_read_scales_to_reflectance_and_masks_nodata(items):
    box = to_degrees(400100.0, 5600100.0, 400800.0, 5600300.0)
    (array,) = s2.read(box, 2024, 2, bands=("B04", "B02"), items=items)
    assert array.dims == ("band", "y", "x") and list(array["band"].values) == ["B04", "B02"]
    assert array.attrs["attribution"] == "Contains modified Copernicus Sentinel data 2024"
    assert array.attrs["license_url"].endswith("Sentinel_Data_Legal_Notice")
    west = array.sel(x=slice(None, 400490.0))
    east = array.sel(x=slice(400510.0, None))
    assert np.nanmean(west.sel(band="B04").values) == pytest.approx(0.1002)
    assert np.nanmean(east.sel(band="B02").values) == pytest.approx(0.2000)
    assert float(array.x[1] - array.x[0]) == 10.0
    with pytest.raises(ValueError, match="unknown bands"):
        s2.read(box, 2024, 2, bands=("B11",), items=items)
    far = to_degrees(100000.0, 5000000.0, 100100.0, 5000100.0)
    assert s2.read(far, 2024, 2, items=items) == []


def test_a_box_across_a_utm_zone_boundary_gives_one_array_per_zone(tmp_path):
    rows = {"id": [], "proj:code": [], "proj:bbox": []}
    for band in s2.BANDS:
        rows[f"{band}_href"] = []
    for crs, value in (("EPSG:32630", 1000), ("EPSG:32631", 3000)):
        x, y = Transformer.from_crs("EPSG:4326", crs, always_xy=True).transform(0.0, 51.5)
        west, north = round(x / 10) * 10 - 250.0, round(y / 10) * 10 + 250.0
        rows["id"].append(crs)
        rows["proj:code"].append(crs)
        rows["proj:bbox"].append([west, north - 500.0, west + 500.0, north])
        for band in s2.BANDS:
            path = tmp_path / f"{crs[-2:]}_{band}.tif"
            data = np.full((1, 50, 50), value, dtype="int16")
            with rasterio.open(
                path, "w", driver="GTiff", width=50, height=50, count=1, dtype="int16", crs=crs,
                transform=from_origin(west, north, 10.0, 10.0), nodata=s2.NODATA,
            ) as dst:  # fmt: skip
                dst.write(data)
            rows[f"{band}_href"].append(str(path))
    items = tmp_path / "zones.parquet"
    pq.write_table(pa.table(rows), items)
    arrays = s2.read((-0.0006, 51.4995, 0.0006, 51.5005), 2024, 2, bands=("B04",), items=items)
    by_crs = {a.attrs["crs"]: a for a in arrays}
    assert sorted(by_crs) == ["EPSG:32630", "EPSG:32631"]
    assert float(by_crs["EPSG:32630"].mean()) == pytest.approx(0.1)
    assert float(by_crs["EPSG:32631"].mean()) == pytest.approx(0.3)
