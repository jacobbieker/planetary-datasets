"""The footprint grid helper and the VIDA (ODbL, opt-in) reader, on small local files."""

from __future__ import annotations

import math
import subprocess
import sys

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from planetary_datasets.providers.virtualized import footprint_grid as fg
from planetary_datasets.providers.virtualized import vida_buildings as vida

BOX = {"west": 10.0, "south": 20.0, "east": 10.02, "north": 20.02}


def test_aggregate_counts_areas_and_heights_per_cell():
    """Two cells, known footprints: counts, plan fraction, mean height and volume are exact."""
    lon = np.array([10.005, 10.005, 10.015, 10.5])  # the last is outside the box
    lat = np.array([20.015, 20.015, 20.005, 20.005])
    area = np.array([100.0, 300.0, 50.0, 999.0])
    height = np.array([10.0, -999.0, 6.0, 30.0])  # -999: no height
    grid = fg.aggregate(lon, lat, area, cell_deg=0.01, height_m=height, **BOX)
    assert dict(grid.sizes) == {"lat": 2, "lon": 2}
    np.testing.assert_array_equal(grid["count"].values, [[2, 0], [0, 1]])
    cell = fg.cell_area_m2(np.array([20.01]), np.array([20.02]), 0.01)[0]
    assert grid["plan_fraction"].values[0, 0] == pytest.approx(400.0 / cell)
    assert grid["mean_height_m"].values[0, 0] == 10.0  # only the footprint that has a height
    assert grid["mean_height_m"].values[1, 1] == 6.0
    assert np.isnan(grid["mean_height_m"].values[0, 1])
    assert grid["volume_m3_m2"].values[0, 0] == pytest.approx(1000.0 / cell)
    assert grid["lat"].values[0] == pytest.approx(20.015) and grid["lon"].values[
        0
    ] == pytest.approx(10.005)
    assert grid["lat"].values[0] > grid["lat"].values[-1]


def test_aggregate_without_heights_and_input_checks():
    """No height array means NaN heights and zero volume; bad inputs raise."""
    grid = fg.aggregate([10.001], [20.001], [10.0], cell_deg=0.02, **BOX)
    assert grid["count"].values.tolist() == [[1]] and np.isnan(grid["mean_height_m"].values).all()
    assert grid["volume_m3_m2"].values.sum() == 0.0
    with pytest.raises(ValueError, match="cell_deg"):
        fg.aggregate([10.0], [20.0], [1.0], cell_deg=0.0, **BOX)
    with pytest.raises(ValueError, match="same length"):
        fg.aggregate([10.0, 10.1], [20.0], [1.0], cell_deg=0.01, **BOX)
    # A box that is an exact multiple of the cell does not get an extra row from rounding.
    exact = fg.aggregate([10.0], [20.0], [1.0], cell_deg=0.005, **BOX)
    assert dict(exact.sizes) == {"lat": 4, "lon": 4}


def test_cell_area_matches_the_sphere():
    """One degree square at the equator is about 12,364 km2."""
    area = fg.cell_area_m2(np.array([0.0]), np.array([1.0]), 1.0)[0]
    assert area == pytest.approx(12_364e6, rel=0.002)


@pytest.fixture
def root(tmp_path):
    """A by_country folder with a small country file, in the VIDA schema."""
    rows = [
        ("google", 100.0, 10.004, 20.014, 10.006, 20.016),
        ("microsoft", 60.0, 10.014, 20.004, 10.016, 20.006),
        ("google", 80.0, 11.0, 21.0, 11.001, 21.001),  # outside the box
    ]
    table = pa.table(
        {
            "bf_source": [r[0] for r in rows],
            "area_in_meters": [r[1] for r in rows],
            "bbox": [{"xmin": r[2], "ymin": r[3], "xmax": r[4], "ymax": r[5]} for r in rows],
        }
    )
    folder = tmp_path / "by_country" / "country_iso=XYZ"
    folder.mkdir(parents=True)
    pq.write_table(table, folder / "XYZ.parquet")
    return str(tmp_path / "by_country")


def test_reading_without_accepting_the_odbl_is_refused(root):
    """Every read needs accept_odbl=True; the default and False both refuse."""
    with pytest.raises(vida.LicenceNotAccepted, match="ODbL"):
        vida.aggregate_box("XYZ", cell_deg=0.01, root=root, **BOX)
    with pytest.raises(vida.LicenceNotAccepted):
        vida.read_footprints("XYZ", accept_odbl=False, root=root, **BOX)
    with pytest.raises(vida.LicenceNotAccepted):
        vida.read_footprints("XYZ", accept_odbl="yes", root=root, **BOX)


def test_aggregate_box_counts_the_footprints_in_the_box(root):
    """The two footprints in the box land in their cells; licence and counts are attributes."""
    grid = vida.aggregate_box("XYZ", cell_deg=0.01, accept_odbl=True, root=root, **BOX)
    np.testing.assert_array_equal(grid["count"].values, [[1, 0], [0, 1]])
    assert grid.attrs["license"] == "ODbL-1.0" and "share-alike" in grid.attrs["license_note"]
    assert "Open Database License" in grid.attrs["attribution"] and "VIDA" in grid.attrs["citation"]
    assert grid.attrs["footprints"] == 2
    assert grid.attrs["google_footprints"] == 1 and grid.attrs["microsoft_footprints"] == 1
    assert np.isnan(grid["mean_height_m"].values).all()
    cell = fg.cell_area_m2(np.array([20.01]), np.array([20.02]), 0.01)[0]
    assert grid["plan_fraction"].values[0, 0] == pytest.approx(100.0 / cell)


def test_bad_inputs_and_missing_countries(root):
    """A bad code, an inverted box, too many rows and a missing country each raise."""
    kw = {"accept_odbl": True, "root": root}
    with pytest.raises(ValueError, match="alpha-3"):
        vida.read_footprints("xyz", **kw, **BOX)
    with pytest.raises(ValueError, match="west < east"):
        vida.read_footprints("XYZ", west=0, south=1, east=1, north=0, **kw)
    with pytest.raises(ValueError, match="max_rows"):
        vida.read_footprints("XYZ", max_rows=1, **kw, **BOX)
    with pytest.raises(FileNotFoundError):
        vida.read_footprints("QQQ", retries=1, **kw, **BOX)


def test_nothing_imports_the_opt_in_module():
    """Importing the virtualized package does not import the ODbL module."""
    code = (
        "import sys, planetary_datasets, planetary_datasets.providers as p;"
        "import planetary_datasets.providers.virtualized as v;"
        "name = 'planetary_datasets.providers.virtualized.vida_buildings';"
        "sys.exit(1 if name in sys.modules else 0)"
    )
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0


def test_module_constants():
    """The record of the terms: licence name, ODbL attribution wording."""
    assert vida.LICENSE == "ODbL-1.0"
    assert math.isfinite(vida.MAX_ROWS)


def test_cell_edges_are_half_open_and_do_not_flip_with_rounding():
    """A centre on a meridian edge goes east, on a parallel edge south, despite float error."""
    west, south = 10.0, 20.0
    box = {"west": west, "south": south, "east": west + 0.03, "north": south + 0.03}
    lon = np.array([10.01, 10.02, 10.0 + 0.1 * 0.1 + 0.1 * 0.1, 10.03])
    lat = np.array([20.015, 20.015, 20.015, 20.015])
    grid = fg.aggregate(lon, lat, np.ones(4), cell_deg=0.01, **box)
    # 10.01 and 10.02 start columns 1 and 2; the third is 10.02 up to rounding; 10.03 is outside.
    assert grid["count"].values[1].tolist() == [0, 1, 2]
    lat_edge = np.array([20.03, 20.02, 20.0])  # (south, north]: 20.03 is in row 0, 20.0 is out
    grid = fg.aggregate(np.full(3, 10.005), lat_edge, np.ones(3), cell_deg=0.01, **box)
    assert grid["count"].values[:, 0].tolist() == [1, 1, 0]


def test_boxes_that_are_not_whole_cells_or_cross_the_antimeridian_are_refused():
    """A partial cell, west > east and a wrong height length each raise a ValueError."""
    with pytest.raises(ValueError, match="whole number of cells"):
        fg.aggregate(
            [10.0], [20.0], [1.0], west=10.0, south=20.0, east=10.025, north=20.02, cell_deg=0.01
        )
    with pytest.raises(ValueError, match="antimeridian"):
        fg.aggregate(
            [179.0], [20.0], [1.0], west=179.0, south=20.0, east=-179.0, north=21.0, cell_deg=1.0
        )
    with pytest.raises(ValueError, match="height_m"):
        fg.aggregate([10.0], [20.0], [1.0], cell_deg=0.01, height_m=[1.0, 2.0], **BOX)


def test_empty_input_gives_an_empty_grid():
    """No footprints: zero counts, NaN heights, zero fractions."""
    grid = fg.aggregate([], [], [], cell_deg=0.01, **BOX)
    assert grid["count"].values.sum() == 0 and grid["plan_fraction"].values.sum() == 0.0
    assert np.isnan(grid["mean_height_m"].values).all()


def test_vida_refuses_a_box_across_the_antimeridian(root):
    """A box with west above east is a clear ValueError, not an empty result."""
    with pytest.raises(ValueError, match="antimeridian"):
        vida.read_footprints(
            "XYZ", west=179.0, south=0.0, east=-179.0, north=1.0, accept_odbl=True, root=root
        )


def test_a_permission_error_is_raised_as_itself(root, monkeypatch):
    """A 403 is not reported as a missing country."""
    import pyarrow.dataset as pads

    def denied(*args, **kwargs):
        raise PermissionError("403 forbidden")

    monkeypatch.setattr(pads, "dataset", denied)
    monkeypatch.setattr("time.sleep", lambda s: None)
    with pytest.raises(PermissionError, match="403"):
        vida.read_footprints("XYZ", accept_odbl=True, root=root, retries=3, **BOX)


def test_a_missing_country_is_one_attempt_and_a_file_not_found_error(root, monkeypatch):
    """The OSError of pyarrow for a missing S3 object becomes FileNotFoundError without retries."""
    import pyarrow.dataset as pads

    attempts, sleeps = [], []

    def missing(*args, **kwargs):
        attempts.append(1)
        raise OSError("Path does not exist 'bucket/country_iso=QQQ/QQQ.parquet'")

    monkeypatch.setattr(pads, "dataset", missing)
    monkeypatch.setattr("time.sleep", sleeps.append)
    with pytest.raises(FileNotFoundError, match="QQQ"):
        vida.read_footprints("QQQ", accept_odbl=True, root=root, retries=4, **BOX)
    assert len(attempts) == 1 and sleeps == []
    # Other OSErrors are still transient: retried, then raised as themselves.
    attempts.clear()

    def reset(*args, **kwargs):
        attempts.append(1)
        raise OSError("connection reset")

    monkeypatch.setattr(pads, "dataset", reset)
    with pytest.raises(OSError, match="connection reset"):
        vida.read_footprints("QQQ", accept_odbl=True, root=root, retries=3, **BOX)
    assert len(attempts) == 3
