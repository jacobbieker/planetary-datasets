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
    row = grid.line_km.sel(lat=-0.25)  # the parallel at 0.5 S belongs to the cell south of it
    assert float(row.sum()) == pytest.approx(0.0) or float(grid.line_km.sel(lat=-0.75).sum()) > 0
    cells = grid.line_km.values
    assert (cells > 0).sum() >= 2  # 0.8 degrees of line over 0.5 degree cells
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
