"""gridfinder reader against small local files laid out like the mirror."""

from __future__ import annotations

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import rasterio
import shapely
from rasterio.transform import Affine, from_origin
from rasterio.warp import transform

from planetary_datasets.providers.virtualized import gridfinder as gf

BOX = {"west": 36.0, "south": -2.0, "east": 38.0, "north": 0.0}


def bbox_of(geom):
    """The bbox struct of a shapely geometry."""
    x0, y0, x1, y1 = geom.bounds
    return {"xmin": x0, "ymin": y0, "xmax": x1, "ymax": y1}


@pytest.fixture
def lines(tmp_path):
    """Three lines: a predicted one inside, an OSM one inside and a predicted one far away."""
    geoms = [
        shapely.LineString([(36.1, -0.5), (36.9, -0.5)]),
        shapely.LineString([(37.1, -1.5), (37.1, -0.5)]),
        shapely.LineString([(100.0, 10.0), (100.5, 10.0)]),
    ]
    path = tmp_path / "grid.parquet"
    pq.write_table(
        pa.table(
            {
                "fid": [1, 2, 3],
                "source": ["gridfinder", "openstreetmap", "gridfinder"],
                "length_km": [88.0, 110.0, 55.0],
                "geometry": [shapely.to_wkb(g) for g in geoms],
                "bbox": [bbox_of(g) for g in geoms],
            }
        ),
        path,
    )
    return str(path)


def test_default_read_has_only_predicted_lines_and_the_terms(lines):
    """Without the opt-in the OpenStreetMap line is not returned."""
    table = gf.read_lines(path=lines, **BOX)
    assert table.column("fid").to_pylist() == [1]
    meta = {k.decode(): v.decode() for k, v in table.schema.metadata.items()}
    assert meta["license"] == "CC-BY-4.0" and "10.5281/zenodo.3628142" in meta["citation"]
    assert "geometry" not in table.column_names
    assert "geometry" in gf.read_lines(path=lines, geometry=True, **BOX).column_names


def test_openstreetmap_lines_need_the_odbl_opt_in(lines):
    """They need accept_odbl=True (a truthy value is refused) and then carry the ODbL terms."""
    with pytest.raises(gf.LicenceNotAccepted, match="ODbL"):
        gf.read_lines(path=lines, sources=("openstreetmap",), **BOX)
    with pytest.raises(gf.LicenceNotAccepted):
        gf.read_lines(path=lines, sources=("gridfinder", "openstreetmap"), accept_odbl=1, **BOX)
    table = gf.read_lines(
        path=lines, sources=("gridfinder", "openstreetmap"), accept_odbl=True, **BOX
    )
    assert sorted(table.column("fid").to_pylist()) == [1, 2]
    meta = {k.decode(): v.decode() for k, v in table.schema.metadata.items()}
    assert "ODbL-1.0" in meta["license"] and "OpenStreetMap contributors" in meta["attribution"]
    with pytest.raises(gf.LicenceNotAccepted):
        gf.line_km(path=lines, cell_deg=1.0, sources=("openstreetmap",), **BOX)


def test_argument_errors(lines):
    """Bad sources, boxes, cell sizes and a missing file are refused clearly."""
    with pytest.raises(ValueError, match="sources"):
        gf.read_lines(path=lines, sources=("osm",), **BOX)
    with pytest.raises(ValueError, match="sources"):
        gf.read_lines(path=lines, sources="gridfinder", **BOX)
    with pytest.raises(ValueError, match="finite"):
        gf.read_lines(path=lines, west=float("nan"), south=0, east=1, north=1)
    with pytest.raises(ValueError, match="antimeridian"):
        gf.read_lines(path=lines, west=10, south=0, east=-10, north=1)
    with pytest.raises(ValueError, match="max_rows"):
        gf.read_lines(path=lines, max_rows=0, **BOX)
    with pytest.raises(ValueError, match="whole number"):
        gf.line_km(path=lines, cell_deg=0.3, **BOX)
    with pytest.raises(ValueError, match="cell_deg"):
        gf.line_km(path=lines, cell_deg=0.0, **BOX)
    with pytest.raises(ValueError, match="at least 1"):
        gf.read_lines(path=lines, retries=0, **BOX)
    with pytest.raises(FileNotFoundError):
        gf.read_lines(path=lines + ".missing", **BOX)


def test_line_km_keeps_the_published_length_and_splits_by_cell(lines):
    """A line inside the box adds up to its length_km and is spread over the cells it crosses."""
    grid = gf.line_km(path=lines, cell_deg=0.5, **BOX)
    assert float(grid.line_km.sum()) == pytest.approx(88.0, rel=1e-9)
    cells = grid.line_km
    # 36.1 to 36.9 on the parallel 0.5 S: four 0.2 degree pieces, two per 0.5 degree cell, and a
    # line on a parallel belongs to the cell south of it (lat -0.75).
    assert float(cells.sel(lat=-0.75, lon=36.25)) == pytest.approx(44.0)
    assert float(cells.sel(lat=-0.75, lon=36.75)) == pytest.approx(44.0)
    assert int((cells > 0).sum()) == 2
    assert grid.line_km_per_km2.attrs["units"] == "km/km2" and grid.line_km.attrs["units"] == "km"
    both = gf.line_km(
        path=lines, cell_deg=0.5, sources=("gridfinder", "openstreetmap"), accept_odbl=True, **BOX
    )
    assert float(both.line_km.sum()) == pytest.approx(198.0, rel=1e-9)
    assert "comment" in both.attrs and "not a survey" in both.attrs["comment"]


def test_a_line_that_leaves_the_box_only_counts_inside(lines):
    """Only the part of a line inside the box is counted."""
    grid = gf.line_km(path=lines, west=36.5, south=-2.0, east=38.0, north=0.0, cell_deg=0.5)
    inside = 88.0 * (36.9 - 36.5) / (36.9 - 36.1)
    assert float(grid.line_km.sum()) == pytest.approx(inside, rel=1e-6)


def write_raster(path, data, crs, transform_, dtype):
    """Write a one-band GeoTIFF."""
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=data.shape[0],
        width=data.shape[1],
        count=1,
        dtype=dtype,
        crs=crs,
        transform=transform_,
    ) as dst:
        dst.write(data.astype(dtype), 1)


def test_targets_are_counted_per_cell(tmp_path):
    """Target pixels are counted by the cell holding their centre and turned into a share."""
    step = gf.TARGETS_STEP
    data = np.zeros((480, 480), dtype="uint8")  # 2 x 2 degrees
    data[:120, :120] = 1  # the north-west quarter degree square: 120 x 120 pixels
    path = tmp_path / "targets.tif"
    write_raster(path, data, "EPSG:4326", from_origin(36.0, 0.0, step, step), "uint8")
    grid = gf.target_fraction(url=str(path), cell_deg=0.5, **BOX)
    assert float(grid.target_pixels.sum()) == 120 * 120
    assert float(grid.target_pixels.isel(lat=0, lon=0)) == 120 * 120
    assert float(grid.target_fraction.isel(lat=0, lon=0)) == pytest.approx(1.0)
    assert float(grid.target_fraction.isel(lat=1, lon=1)) == 0.0
    assert float(grid.valid_pixels.isel(lat=0, lon=0)) == 120 * 120
    assert grid.attrs["license"] == "CC-BY-4.0"


def test_low_voltage_km_is_summed_into_lon_lat_cells(tmp_path):
    """Mollweide pixels with km go to the cell of their centre; the total is kept."""
    x0, y0 = transform("EPSG:4326", "ESRI:54009", [35.9], [0.1])
    data = np.zeros((1000, 1000), dtype="float32")
    data[100:110, 100:110] = 0.5  # 100 pixels, 50 km
    path = tmp_path / "lv.tif"
    write_raster(path, data, "ESRI:54009", Affine(250.0, 0, x0[0], 0, -250.0, y0[0]), "float32")
    grid = gf.low_voltage_km(url=str(path), cell_deg=0.5, **BOX)
    assert float(grid.lv_km.sum()) == pytest.approx(50.0)
    assert grid.lv_km.attrs["units"] == "km"
    assert float(grid.lv_km_per_km2.max()) > 0


def test_a_raster_in_the_wrong_crs_is_refused(tmp_path):
    """A file that is not World Mollweide is a ValueError, not a silent mis-registration."""
    path = tmp_path / "lv.tif"
    write_raster(
        path, np.ones((50, 50)), "EPSG:4326", from_origin(36.0, 0.0, 0.01, 0.01), "float32"
    )
    with pytest.raises(ValueError, match="not ESRI:54009"):
        gf.low_voltage_km(url=str(path), cell_deg=0.5, **BOX)


def test_window_limit_and_missing_raster(tmp_path):
    """A window over max_cells and a missing file are clear errors."""
    path = tmp_path / "targets.tif"
    write_raster(
        path, np.ones((480, 480)), "EPSG:4326", from_origin(36.0, 0.0, 1 / 240, 1 / 240), "uint8"
    )
    with pytest.raises(ValueError, match="max_cells"):
        gf.target_fraction(url=str(path), cell_deg=0.5, max_cells=10, **BOX)
    with pytest.raises(FileNotFoundError):
        gf.target_fraction(url=str(tmp_path / "none.tif"), cell_deg=0.5, **BOX)


def test_error_classification_uses_words_not_digits():
    """A request id that contains 403 or 404 does not make a transient error permanent."""
    transient = OSError("AWS Error INTERNAL_FAILURE request id 5403404abc")
    assert gf._classify(transient, "p") is transient
    assert isinstance(gf._classify(OSError("AWS Error ACCESS_DENIED"), "p"), PermissionError)
    assert isinstance(gf._classify(OSError("HTTP status 404"), "p"), FileNotFoundError)
    assert isinstance(gf._classify(OSError("Path does not exist 'x'"), "p"), FileNotFoundError)


def test_the_module_is_not_imported_by_the_package():
    """Nothing enables the OpenStreetMap lines by default: the package does not import it."""
    import subprocess
    import sys

    code = (
        "import sys, planetary_datasets.providers.virtualized as v;"
        "print('gridfinder' in ' '.join(sys.modules))"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert out.stdout.strip() == "False", out.stderr


def test_a_box_outside_the_raster_is_empty(tmp_path):
    """A box that does not meet the raster gives zero cells, not an error."""
    path = tmp_path / "targets.tif"
    write_raster(
        path, np.ones((48, 48)), "EPSG:4326", from_origin(100.0, 10.0, 1 / 240, 1 / 240), "uint8"
    )
    grid = gf.target_fraction(url=str(path), cell_deg=0.5, **BOX)
    assert float(grid.target_pixels.sum()) == 0.0


def test_target_share_counts_only_pixels_inside_the_raster(tmp_path):
    """A cell the raster only half covers has a share over its in-extent pixels; none is NaN."""
    step = gf.TARGETS_STEP
    data = np.ones((120, 300), dtype="uint8")  # 36.0 to 37.25 E, 0.5 degree tall
    path = tmp_path / "targets.tif"
    write_raster(path, data, "EPSG:4326", from_origin(36.0, 0.0, step, step), "uint8")
    grid = gf.target_fraction(url=str(path), cell_deg=0.5, **BOX)
    edge = grid.isel(lat=0, lon=2)  # 37.0 to 37.5 E: half inside the raster
    assert float(edge.valid_pixels) == 120 * 60
    assert float(edge.target_fraction) == pytest.approx(1.0)
    empty = grid.isel(lat=3, lon=3)
    assert float(empty.valid_pixels) == 0.0 and np.isnan(float(empty.target_fraction))
    with pytest.raises(ValueError, match="below one pixel"):
        gf.target_fraction(url=str(path), cell_deg=0.001, west=36.0, south=-0.5, east=36.5, north=0)


def test_a_segment_over_the_antimeridian_goes_the_short_way(tmp_path):
    """A line from 179.9 to -179.9 puts its km at 180, not spread over the globe."""
    geom = shapely.LineString([(179.9, 0.0), (-179.9, 0.0)])
    path = tmp_path / "grid.parquet"
    pq.write_table(
        pa.table(
            {
                "fid": [1],
                "source": ["gridfinder"],
                "length_km": [22.0],
                "geometry": [shapely.to_wkb(geom)],
                "bbox": [{"xmin": -179.9, "ymin": 0.0, "xmax": 179.9, "ymax": 0.0}],
            }
        ),
        path,
    )
    east = gf.line_km(path=str(path), west=179.0, south=-1.0, east=180.0, north=1.0, cell_deg=0.1)
    west = gf.line_km(path=str(path), west=-180.0, south=-1.0, east=-179.0, north=1.0, cell_deg=0.1)
    assert float(east.line_km.sum()) == pytest.approx(11.0, rel=1e-6)
    assert float(west.line_km.sum()) == pytest.approx(11.0, rel=1e-6)
    middle = gf.line_km(path=str(path), west=0.0, south=-1.0, east=1.0, north=1.0, cell_deg=0.1)
    assert float(middle.line_km.sum()) == 0.0


def test_the_parts_of_a_multilinestring_are_not_joined(tmp_path):
    """Two far-apart parts share the length by their own lengths; no connector is counted."""
    geom = shapely.MultiLineString([[(36.1, -0.5), (36.3, -0.5)], [(37.7, -1.5), (37.9, -1.5)]])
    path = tmp_path / "grid.parquet"
    pq.write_table(
        pa.table(
            {
                "fid": [1],
                "source": ["gridfinder"],
                "length_km": [40.0],
                "geometry": [shapely.to_wkb(geom)],
                "bbox": [bbox_of(geom)],
            }
        ),
        path,
    )
    grid = gf.line_km(path=str(path), cell_deg=0.5, **BOX)
    assert float(grid.line_km.sel(lat=-0.75, lon=36.25)) == pytest.approx(20.0, rel=1e-3)
    assert float(grid.line_km.sel(lat=-1.75, lon=37.75)) == pytest.approx(20.0, rel=1e-3)
    assert float(grid.line_km.sum()) == pytest.approx(40.0)


def test_a_geometry_that_is_not_a_line_is_refused(tmp_path):
    """A polygon in the lines file is an error, not silently measured."""
    geom = shapely.box(36.1, -0.5, 36.3, -0.3)
    path = tmp_path / "grid.parquet"
    pq.write_table(
        pa.table(
            {
                "fid": [1],
                "source": ["gridfinder"],
                "length_km": [1.0],
                "geometry": [shapely.to_wkb(geom)],
                "bbox": [bbox_of(geom)],
            }
        ),
        path,
    )
    with pytest.raises(ValueError, match="not a"):
        gf.line_km(path=str(path), cell_deg=0.5, **BOX)


def test_low_voltage_cells_must_be_larger_than_pixels(tmp_path):
    """A cell smaller than the 250 m pixels is refused."""
    with pytest.raises(ValueError, match="below 0.0025"):
        gf.low_voltage_km(
            url=str(tmp_path / "x.tif"),
            west=36.0,
            south=-1.0,
            east=36.1,
            north=-0.9,
            cell_deg=0.001,
        )


def test_gdal_http_errors_are_classified_without_retry(monkeypatch):
    """A GDAL 403 becomes PermissionError and a 404 FileNotFoundError, each tried once."""
    import rasterio

    calls = []

    def refuse(url):
        calls.append(url)
        raise rasterio.errors.RasterioIOError("HTTP response code: 403")

    monkeypatch.setattr("time.sleep", lambda s: None)
    monkeypatch.setattr(rasterio, "open", refuse)
    with pytest.raises(PermissionError):
        gf.target_fraction(url="https://x/t.tif", cell_deg=0.5, **BOX)
    assert len(calls) == 1
    assert isinstance(gf._classify(OSError("HTTP response code: 404"), "u"), FileNotFoundError)


def test_an_unmapped_error_is_raised_as_itself(tmp_path, monkeypatch):
    """A transient error is re-raised unchanged, not chained to itself, after the retries."""
    import pyarrow.dataset as pads

    def flaky(*args, **kwargs):
        raise OSError("AWS Error INTERNAL_FAILURE request id 5403404abc")

    monkeypatch.setattr("time.sleep", lambda s: None)
    monkeypatch.setattr(pads, "dataset", flaky)
    with pytest.raises(OSError, match="INTERNAL_FAILURE") as info:
        gf.read_lines(path=str(tmp_path / "g.parquet"), retries=2, **BOX)
    assert info.value.__cause__ is None
