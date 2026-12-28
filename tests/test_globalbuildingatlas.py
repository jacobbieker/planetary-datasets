"""The GlobalBuildingAtlas reader (CC BY-NC + ODbL, research opt-in), on small local tiles."""

from __future__ import annotations

import subprocess
import sys

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import shapely

from planetary_datasets.providers.virtualized import globalbuildingatlas as gba

BOX = {"west": 10.0, "south": 20.0, "east": 10.02, "north": 20.02}
GATE = {"accept_noncommercial_research": True, "accept_odbl": True}


def square(lon: float, lat: float, side_deg: float):
    """A square of ``side_deg`` degrees with its south-west corner at (lon, lat)."""
    return shapely.box(lon, lat, lon + side_deg, lat + side_deg)


@pytest.fixture
def root(tmp_path):
    """Two tiles: ``e010_n25_e015_n20`` with three buildings and ``e005_n25_e010_n20`` empty."""
    side = 0.0002
    rows = [
        ("google", 12.0, 10.004, 20.014),
        ("osm", -999.0, 10.014, 20.004),  # no height
        ("ours2", 30.0, 10.0141, 20.0041),
        ("ms", 8.0, 11.0, 21.0),  # outside the box
    ]
    polygons = [square(lon, lat, side) for _, _, lon, lat in rows]
    table = pa.table(
        {
            "source": [r[0] for r in rows],
            "id": [f"b{i}" for i in range(len(rows))],
            "height": [r[1] for r in rows],
            "var": [0.0] * len(rows),
            "region": ["XYZ"] * len(rows),
            "bbox": [
                {"xmin": r[2], "ymin": r[3], "xmax": r[2] + side, "ymax": r[3] + side} for r in rows
            ],
            "geometry": [shapely.to_wkb(p) for p in polygons],
        }
    )
    pq.write_table(table, tmp_path / "e010_n25_e015_n20.parquet")
    return str(tmp_path)


def test_tile_names_follow_the_published_pattern():
    """East/west and north/south with zero as east and north, north edge first."""
    assert gba.tile_name(0, 10) == "e000_n10_e005_n05"
    assert gba.tile_name(-5, 0) == "w005_n00_e000_s05"
    assert gba.tile_name(10, 0) == "e010_n00_e015_s05"
    assert gba.tile_name(-10, -5) == "w010_s05_w005_s10"


def test_tiles_for_box_cover_the_box_and_validate():
    """A box on the origin meets four tiles; a box inside one tile meets that tile."""
    assert gba.tiles_for_box(-1, -1, 1, 1) == [
        "w005_n05_e000_n00",
        "w005_n00_e000_s05",
        "e000_n05_e005_n00",
        "e000_n00_e005_s05",
    ]
    assert gba.tiles_for_box(10.0, 20.0, 10.02, 20.02) == ["e010_n25_e015_n20"]
    assert gba.tiles_for_box(175.0, 85.0, 180.0, 90.0) == ["e175_n90_e180_n85"]
    with pytest.raises(ValueError, match="west < east"):
        gba.tiles_for_box(10, 0, 5, 1)
    with pytest.raises(ValueError):
        gba.tiles_for_box(0, 0, 1, 91)


@pytest.mark.parametrize(
    "gate",
    [
        {},
        {"accept_odbl": True},
        {"accept_noncommercial_research": True},
        {"accept_odbl": 1},
        {"accept_noncommercial_research": True, "accept_odbl": 1},
        {"accept_noncommercial_research": "yes", "accept_odbl": True},
    ],
)
def test_both_terms_must_be_accepted_with_true(root, gate):
    """Neither term alone is enough; anything but True is refused."""
    with pytest.raises(gba.LicenceNotAccepted, match="non-commercial"):
        gba.aggregate_box(cell_deg=0.01, root=root, **BOX, **gate)


def test_aggregate_box_counts_heights_areas_and_licences(root):
    """Footprints, heights (-999 left out), plan area from the polygons, licence attributes."""
    grid = gba.aggregate_box(cell_deg=0.01, root=root, **BOX, **GATE)
    np.testing.assert_array_equal(grid["count"].values, [[1, 0], [0, 2]])
    assert grid["mean_height_m"].values[0, 0] == 12.0
    assert grid["mean_height_m"].values[1, 1] == 30.0  # the -999 building is not in the mean
    assert np.isnan(grid["mean_height_m"].values[0, 1])
    side_m = 0.0002 * gba.METRES_PER_DEGREE
    cell = 0.01 * gba.METRES_PER_DEGREE * 0.01 * gba.METRES_PER_DEGREE * np.cos(np.radians(20.005))
    assert grid["plan_fraction"].values[0, 0] == pytest.approx(
        side_m**2 * np.cos(np.radians(20.0145)) / cell, rel=0.01
    )
    assert grid["volume_m3_m2"].values[0, 0] == pytest.approx(
        12.0 * grid["plan_fraction"].values[0, 0], rel=1e-6
    )
    assert "NC" in grid.attrs["license"] and "ODbL" in grid.attrs["license"]
    assert "non-commercial" in grid.attrs["license_note"].lower()
    assert "10.14459/2025mp1782307" in grid.attrs["attribution"]
    assert "10.5194/essd-17-6647-2025" in grid.attrs["citation"]
    assert grid.attrs["buildings"] == 3


def test_a_box_with_no_tile_gives_zero_buildings(root):
    """Where the mirror has no tile (no buildings) the grid is empty, not an error."""
    grid = gba.aggregate_box(
        west=-100.0, south=-60.0, east=-99.98, north=-59.98, cell_deg=0.01, root=root, **GATE
    )
    assert int(grid["count"].sum()) == 0 and grid.attrs["buildings"] == 0


def test_max_rows_and_permission_errors_are_raised_as_themselves(root, monkeypatch):
    """More than max_rows is a ValueError; a permanent read error is not turned into not-found."""
    with pytest.raises(ValueError, match="max_rows"):
        gba.read_buildings(max_rows=1, root=root, **BOX, **GATE)
    import pyarrow.dataset as pads

    def denied(*args, **kwargs):
        raise PermissionError("403 forbidden")

    monkeypatch.setattr(pads, "dataset", denied)
    monkeypatch.setattr("time.sleep", lambda s: None)
    with pytest.raises(PermissionError, match="403"):
        gba.read_buildings(root=root, retries=3, **BOX, **GATE)


def test_nothing_imports_the_opt_in_module():
    """Importing the virtualized package does not import the research opt-in module."""
    code = (
        "import sys, planetary_datasets.providers.virtualized as v;"
        "name = 'planetary_datasets.providers.virtualized.globalbuildingatlas';"
        "sys.exit(1 if name in sys.modules else 0)"
    )
    assert subprocess.run([sys.executable, "-c", code], check=False).returncode == 0


def test_a_building_in_two_tiles_is_counted_once(tmp_path):
    """The same id in both tiles that meet the box is kept from the first tile only."""
    side = 0.0002
    polygon = square(14.999, 20.01, side)
    row = {
        "source": ["google"],
        "id": ["shared"],
        "height": [9.0],
        "var": [0.0],
        "region": ["XYZ"],
        "bbox": [{"xmin": 14.999, "ymin": 20.01, "xmax": 14.999 + side, "ymax": 20.01 + side}],
        "geometry": [shapely.to_wkb(polygon)],
    }
    for name in ("e010_n25_e015_n20", "e015_n25_e020_n20"):
        pq.write_table(pa.table(row), tmp_path / f"{name}.parquet")
    table = gba.read_buildings(
        west=14.99, south=20.0, east=15.01, north=20.02, root=str(tmp_path), **GATE
    )
    assert table.num_rows == 1 and table.column("id").to_pylist() == ["shared"]


def test_the_attribution_credits_the_odbl_sources():
    """GBA.ODbLPolygon comes from OpenStreetMap and Microsoft: both are credited."""
    assert "OpenStreetMap contributors" in gba.ATTRIBUTION
    assert "Microsoft" in gba.ATTRIBUTION and "ODbL" in gba.LICENSE_NOTE


def test_dedup_keys_on_source_and_id_and_keeps_null_ids(tmp_path):
    """The same id from two sources is two buildings; repeated null ids are all kept."""
    side = 0.0002
    box = {"xmin": 14.999, "ymin": 20.01, "xmax": 14.999 + side, "ymax": 20.01 + side}
    polygon = shapely.to_wkb(square(14.999, 20.01, side))
    table = pa.table(
        {
            "source": ["google", "osm", "google", "osm", "ms", "ms"],
            "id": ["same", "same", "same", "other", None, None],
            "height": [1.0] * 6,
            "var": [0.0] * 6,
            "region": ["XYZ"] * 6,
            "bbox": [box] * 6,
            "geometry": [polygon] * 6,
        }
    )
    for name in ("e010_n25_e015_n20", "e015_n25_e020_n20"):
        pq.write_table(table, tmp_path / f"{name}.parquet")
    got = gba.read_buildings(
        west=14.99, south=20.0, east=15.01, north=20.02, root=str(tmp_path), **GATE
    )
    pairs = list(zip(got.column("source").to_pylist(), got.column("id").to_pylist(), strict=True))
    # 12 rows read (6 per tile): the 3 distinct non-null pairs once each, all 4 null-id rows.
    assert got.num_rows == 7
    assert sorted(p for p in pairs if p[1] is not None) == [
        ("google", "same"),
        ("osm", "other"),
        ("osm", "same"),
    ]
    assert sum(1 for _, ident in pairs if ident is None) == 4
