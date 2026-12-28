"""WSF 3D and Open Buildings Temporal readers, against small local files with the real layouts."""

from __future__ import annotations

import math

import numpy as np
import pytest
import rasterio
from rasterio.transform import Affine
from rasterio.windows import Window

from planetary_datasets.providers.virtualized import open_buildings_temporal as obt
from planetary_datasets.providers.virtualized import wsf3d

ROW0, COL0 = 1000, 2000  # where the test cells sit in the WSF 3D grid


def wsf_transform() -> Affine:
    """The published WSF 3D affine transform."""
    return Affine(wsf3d.STEP, 0.0, wsf3d.WEST, 0.0, -wsf3d.STEP, wsf3d.NORTH)


def write_wsf(path, dtype, nodata, values, scale=1.0):
    """A sparse global-grid GeoTIFF with ``values`` written at (ROW0, COL0)."""
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=wsf3d.SHAPE[1],
        height=wsf3d.SHAPE[0],
        count=1,
        dtype=dtype,
        crs="EPSG:4326",
        transform=wsf_transform(),
        nodata=nodata,
        tiled=True,
        blockxsize=256,
        blockysize=256,
        sparse_ok=True,
    ) as dst:
        dst.scales = (scale,)
        dst.write(values, 1, window=Window(COL0, ROW0, values.shape[1], values.shape[0]))
    return str(path)


def cell_box(rows, cols):
    """The lon/lat box holding exactly the cell centres of the given row and column ranges."""
    step = wsf3d.STEP
    return {
        "west": wsf3d.WEST + (COL0 + cols[0]) * step,
        "east": wsf3d.WEST + (COL0 + cols[1]) * step,
        "north": wsf3d.NORTH - (ROW0 + rows[0]) * step,
        "south": wsf3d.NORTH - (ROW0 + rows[1]) * step,
    }


@pytest.fixture
def height_file(tmp_path):
    """Heights 0.0 to 12.3 m stored as metres x 10, with one nodata cell."""
    values = (np.arange(40).reshape(5, 8) * 3 + 3).astype("int16")
    values[2, 3] = -32767
    return write_wsf(tmp_path / "height.tif", "int16", -32767, values, scale=0.1), values


def test_layers_and_urls():
    """Every layer has a mirrored URL; an unknown layer is refused."""
    assert set(wsf3d.LAYERS) == {
        "building_area",
        "building_fraction",
        "building_height",
        "building_volume",
    }
    assert wsf3d.layer_url("building_height").endswith(
        "/wsf-3d/data/global/WSF3D_V02_BuildingHeight.tif"
    )
    with pytest.raises(ValueError, match="unknown layer"):
        wsf3d.layer_url("roof_colour")


def test_read_window_scales_height_and_masks_nodata(height_file):
    """Stored integers become metres with the file gain, nodata is NaN, coords are centres."""
    path, values = height_file
    box = cell_box((0, 5), (0, 8))
    data = wsf3d.read_window("building_height", source=path, **box)
    assert data.shape == (5, 8) and data.dtype == np.float32
    expected = values.astype("f4") * 0.1
    expected[2, 3] = np.nan
    np.testing.assert_allclose(data.values, expected, rtol=1e-6)
    assert data.attrs["units"] == "m" and data.attrs["license"] == "CC-BY-4.0"
    assert (
        "DLR" in data.attrs["attribution"] and "10.1016/j.rse.2021.112877" in data.attrs["citation"]
    )
    assert data["lat"].values[0] == pytest.approx(wsf3d.NORTH - (ROW0 + 0.5) * wsf3d.STEP)
    assert data["lon"].values[0] == pytest.approx(wsf3d.WEST + (COL0 + 0.5) * wsf3d.STEP)
    assert data["lat"].values[0] > data["lat"].values[-1]


def test_height_without_a_file_scale_uses_the_documented_gain(tmp_path):
    """A file that does not declare the 0.1 gain still reads in metres."""
    values = np.full((2, 2), 55, dtype="int16")
    path = write_wsf(tmp_path / "noscale.tif", "int16", -32767, values, scale=1.0)
    data = wsf3d.read_window("building_height", source=path, **cell_box((0, 2), (0, 2)))
    np.testing.assert_allclose(data.values, 5.5, rtol=1e-6)


def test_fraction_and_integer_layers_keep_their_units(tmp_path):
    """Fraction (uint8, nodata 255) and area (int32) are not rescaled."""
    fraction = np.array([[0, 40, 255], [100, 7, 1]], dtype="u1")
    path = write_wsf(tmp_path / "fraction.tif", "uint8", 255, fraction)
    data = wsf3d.read_window("building_fraction", source=path, **cell_box((0, 2), (0, 3)))
    np.testing.assert_array_equal(data.values, np.where(fraction == 255, np.nan, fraction))
    assert data.attrs["units"] == "%"
    area = np.array([[10, 2_000_000]], dtype="i4")
    path = write_wsf(tmp_path / "area.tif", "int32", -32767, area)
    got = wsf3d.read_window("building_area", source=path, **cell_box((0, 1), (0, 2)))
    np.testing.assert_array_equal(got.values, area.astype("f4"))


def test_read_window_refuses_bad_boxes_and_other_grids(height_file, tmp_path):
    """Boxes across 180, off the grid, too big, or from a file with another grid raise."""
    path, _ = height_file
    with pytest.raises(ValueError, match="west < east"):
        wsf3d.read_window("building_height", source=path, west=170, south=0, east=-170, north=10)
    with pytest.raises(ValueError, match="no cell centre"):
        wsf3d.read_window("building_height", source=path, west=0, south=85, east=1, north=86)
    with pytest.raises(ValueError, match="max_cells"):
        wsf3d.read_window("building_height", source=path, max_cells=10, **cell_box((0, 5), (0, 8)))
    other = tmp_path / "other.tif"
    with rasterio.open(
        other,
        "w",
        driver="GTiff",
        width=4,
        height=4,
        count=1,
        dtype="int16",
        crs="EPSG:4326",
        transform=Affine(0.1, 0, 0, 0, -0.1, 0),
    ) as dst:
        dst.write(np.zeros((1, 4, 4), "int16"))
    with pytest.raises(ValueError, match="not the WSF 3D grid"):
        wsf3d.read_window(
            "building_height", source=str(other), west=0, south=-0.3, east=0.3, north=0
        )


def test_a_missing_file_is_not_retried(tmp_path, monkeypatch):
    """FileNotFoundError after one attempt."""
    sleeps = []
    monkeypatch.setattr("time.sleep", sleeps.append)
    with pytest.raises(FileNotFoundError):
        wsf3d.read_window(
            "building_height", source=str(tmp_path / "nope.tif"), **cell_box((0, 2), (0, 2))
        )
    assert sleeps == []


def test_sample_picks_the_containing_cell_and_wraps_longitude(height_file):
    """Points inside cells read those cells; off-grid points are NaN; lon wraps."""
    path, values = height_file
    box = cell_box((0, 5), (0, 8))
    lon = (box["west"] + 3.5 * wsf3d.STEP) + 360.0  # column 3 of the test cells, wrapped
    lat = box["north"] - 1.5 * wsf3d.STEP  # row 1
    got = wsf3d.sample("building_height", [lon, 0.0], [lat, 89.9], source=path)
    assert got[0] == pytest.approx(values[1, 3] * 0.1)
    assert math.isnan(got[1])
    with pytest.raises(ValueError, match="latitude"):
        wsf3d.sample("building_height", [0.0], [91.0], source=path)


def test_cell_area_shrinks_with_latitude():
    """The cell is about 86 m wide at the equator and half that at 60 degrees."""
    equator, sixty = wsf3d.cell_area_m2([0.0, 60.0])
    assert equator == pytest.approx(86.5**2, rel=0.01)
    assert sixty / equator == pytest.approx(0.5, rel=0.01)


# ---- Open Buildings Temporal -------------------------------------------------------------

LON, LAT = 36.8219, -1.2833  # Nairobi
CRS = "EPSG:32737"
SIZE = 400


def write_tile(path, count, height, presence):
    """A 3-band float32 GeoTIFF of 400 x 400 pixels of 0.5 m around the point, in UTM."""
    from pyproj import Transformer

    x, y = Transformer.from_crs("OGC:CRS84", CRS, always_xy=True).transform(LON, LAT)
    transform = Affine(0.5, 0, x - SIZE / 4, 0, -0.5, y + SIZE / 4)
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=SIZE,
        height=SIZE,
        count=3,
        dtype="float32",
        crs=CRS,
        transform=transform,
        nodata=-99.0,
    ) as dst:
        dst.write(count, 1)
        dst.write(height, 2)
        dst.write(presence, 3)
    return str(path)


@pytest.fixture
def tile_file(tmp_path):
    """The left half is built at 10 m; a block of an eighth of the tile is nodata."""
    count = np.full((SIZE, SIZE), 0.01, dtype="f4")
    height = np.zeros((SIZE, SIZE), dtype="f4")
    presence = np.zeros((SIZE, SIZE), dtype="f4")
    height[:, : SIZE // 2] = 10.0
    presence[:, : SIZE // 2] = 0.9
    presence[:, SIZE // 2 :] = 0.1
    for band in (count, height, presence):
        band[: SIZE // 4, SIZE // 2 :] = -99.0  # nodata block: top right quarter
    return write_tile(tmp_path / "tile.tif", count, height, presence)


def write_index(root, year=2023):
    """The two index levels of the catalog, with one tile covering the test point."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    box = {"xmin": LON - 0.1, "ymin": LAT - 0.1, "xmax": LON + 0.1, "ymax": LAT + 0.1}
    far = {"xmin": 100.0, "ymin": 10.0, "xmax": 101.0, "ymax": 11.0}
    collection = root / f"open-buildings-temporal-{year}"
    (collection / "index" / "s2_cell=19").mkdir(parents=True)
    pq.write_table(
        pa.table({"bbox": [box, far], "obt:s2_cell": ["19", "20"]}),
        collection / "items.parquet",
    )
    assets = [
        {"data": {"href": "https://example.test/a.tif"}},
        {"data": {"href": "https://example.test/b.tif"}},
        {"data": {"href": "https://example.test/c.tif"}},
    ]
    pq.write_table(
        pa.table(
            {
                "id": ["tile-b", "tile-a", "tile-far"],
                "bbox": [box, box, far],
                "proj:code": [CRS, CRS, "EPSG:32647"],
                "assets": assets,
            }
        ),
        collection / "index" / "s2_cell=19" / "items.parquet",
    )
    return str(root)


def test_find_tiles_filters_by_point_and_sorts_by_id(tmp_path):
    """Only tiles containing the point are returned, repeatably ordered; outside is empty."""
    root = write_index(tmp_path / "cat")
    tiles = obt.find_tiles(LON, LAT, 2023, root=root)
    assert [tile.id for tile in tiles] == ["tile-a", "tile-b"]
    assert tiles[0].href == "https://example.test/b.tif" and tiles[0].crs == CRS
    assert tiles[0].year == 2023 and tiles[0].bbox[0] == pytest.approx(LON - 0.1)
    assert obt.find_tiles(LON + 360.0, LAT, 2023, root=root)[0].id == "tile-a"  # lon wraps
    assert obt.find_tiles(0.0, 0.0, 2023, root=root) == []
    with pytest.raises(ValueError, match="year 2015"):
        obt.find_tiles(LON, LAT, 2015, root=root)
    with pytest.raises(ValueError, match="latitude"):
        obt.find_tiles(LON, 95.0, 2023, root=root)
    with pytest.raises(FileNotFoundError):
        obt.find_tiles(LON, LAT, 2022, root=root, retries=1)


def test_read_bands_masks_nodata_and_summarise_matches_the_construction(tile_file):
    """The summary of the constructed tile: valid 3/4, built 2/3 of valid, height 10 m."""
    tile = obt.Tile(2023, "t", "https://example.test/t.tif", CRS, (0, 0, 1, 1))
    bands = obt.read_bands(tile, lon=LON, lat=LAT, half_width_m=100, source=tile_file)
    assert set(bands.data_vars) == set(obt.BANDS)
    assert bands.sizes["y"] == bands.sizes["x"] == 400  # 200 m at 0.5 m
    assert bands["y"].values[0] > bands["y"].values[-1]
    assert bands.attrs["license"] == "CC-BY-4.0" and "ODbL" in bands.attrs["license_note"]
    assert "Sentinel-2" in bands.attrs["attribution"] and "2310.11622" in bands.attrs["citation"]
    assert int(bands["building_height"].isnull().sum()) == (SIZE // 4) * (SIZE // 2)
    summary = obt.summarise(bands)
    n_valid = summary["valid_pixels"]
    assert n_valid == SIZE * SIZE - (SIZE // 4) * (SIZE // 2)
    assert summary["mean_height_m"] == pytest.approx(10.0)
    assert summary["built_share"] == pytest.approx(80000 / 140000)
    assert summary["mean_height_all_m"] == pytest.approx(10.0 * summary["built_share"])
    assert summary["buildings"] == pytest.approx(0.01 * n_valid, rel=1e-4)


def test_summarise_threshold_and_empty_window(tile_file):
    """A threshold above every presence leaves no building; no valid pixel gives NaN and 0."""
    tile = obt.Tile(2023, "t", "x", CRS, (0, 0, 1, 1))
    bands = obt.read_bands(tile, lon=LON, lat=LAT, half_width_m=50, source=tile_file)
    none = obt.summarise(bands, presence_threshold=0.95)
    assert none["built_share"] == 0.0 and math.isnan(none["mean_height_m"])
    empty = bands.copy(deep=True)
    for name in obt.BANDS:
        empty[name][:] = np.nan
    summary = obt.summarise(empty)
    assert summary["valid_pixels"] == 0 and summary["buildings"] == 0.0
    assert math.isnan(summary["built_share"])


def test_read_bands_refuses_misses_and_big_windows_and_clips_at_the_edge(tile_file):
    """A window off the tile or over max_cells raises; a window at the edge is cut to the tile."""
    tile = obt.Tile(2023, "t", "x", CRS, (0, 0, 1, 1))
    with pytest.raises(ValueError, match="max_cells"):
        obt.read_bands(tile, lon=LON, lat=LAT, half_width_m=100, source=tile_file, max_cells=10)
    with pytest.raises(ValueError, match="does not meet"):
        obt.read_bands(tile, lon=LON + 1.0, lat=LAT, half_width_m=100, source=tile_file)
    edge = obt.read_bands(tile, lon=LON, lat=LAT, half_width_m=1000, source=tile_file)
    assert edge.sizes["x"] == SIZE and edge.sizes["y"] == SIZE


def test_a_missing_tile_file_is_not_retried(tmp_path, monkeypatch):
    """FileNotFoundError after one attempt."""
    sleeps = []
    monkeypatch.setattr("time.sleep", sleeps.append)
    tile = obt.Tile(2023, "t", "x", CRS, (0, 0, 1, 1))
    with pytest.raises(FileNotFoundError):
        obt.read_bands(tile, lon=LON, lat=LAT, half_width_m=10, source=str(tmp_path / "gone.tif"))
    assert sleeps == []


def test_a_permission_error_is_raised_as_itself_and_not_retried(tmp_path, monkeypatch):
    """A 403 is not reported as a missing file and costs one attempt, in all three reads."""
    import pyarrow.parquet as pq

    attempts = []

    def denied(*args, **kwargs):
        attempts.append(1)
        raise PermissionError("403 forbidden")

    sleeps = []
    monkeypatch.setattr(rasterio, "open", denied)
    monkeypatch.setattr(pq, "read_table", denied)
    monkeypatch.setattr("time.sleep", sleeps.append)
    tile = obt.Tile(2023, "t", "x", CRS, (0, 0, 1, 1))
    calls = [
        lambda: wsf3d.read_window("building_height", source="x.tif", **cell_box((0, 2), (0, 2))),
        lambda: obt.read_bands(tile, lon=LON, lat=LAT, half_width_m=10, source="x.tif"),
        lambda: obt.find_tiles(LON, LAT, 2023, root=str(tmp_path)),
    ]
    for call in calls:
        attempts.clear()
        with pytest.raises(PermissionError, match="403"):
            call()
        assert len(attempts) == 1
    assert sleeps == []


def test_a_transient_error_is_retried_and_then_a_permanent_one_stops_it(monkeypatch):
    """ConnectionError then PermissionError: one retry sleep, then the 403 is raised as itself."""
    attempts = []

    def flaky(*args, **kwargs):
        attempts.append(1)
        if len(attempts) == 1:
            raise ConnectionError("reset")
        raise PermissionError("403 forbidden")

    sleeps = []
    monkeypatch.setattr(rasterio, "open", flaky)
    monkeypatch.setattr("time.sleep", sleeps.append)
    with pytest.raises(PermissionError, match="403"):
        wsf3d.read_window("building_height", source="x.tif", **cell_box((0, 2), (0, 2)))
    assert len(attempts) == 2 and len(sleeps) == 1
