"""The shared fire layouts, geometry arrays and model scores."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
from shapely.geometry import LineString, MultiPolygon, Polygon, box

from planetary_datasets.fire import geometry, schema, scoring, store

T0 = pd.Timestamp("2026-08-01 00:00")


def holed() -> Polygon:
    return Polygon(box(0, 0, 4, 4).exterior.coords, [box(1, 1, 2, 2).exterior.coords])


def test_polygons_round_trip_with_holes_parts_and_gaps():
    geoms = [
        holed(),
        MultiPolygon([box(10, 10, 11, 11), box(12, 12, 13, 13)]),
        None,
        box(5, 5, 6, 7),
    ]
    ds = geometry.encode(geoms)
    assert list(ds["part_count"].values) == [2, 2, 0, 1]
    assert list(ds["interior_ring"].values) == [0, 1, 0, 0, 0]
    back = geometry.decode(ds)
    assert back[2] is None
    for a, b in zip([g for g in geoms if g is not None], [g for g in back if g is not None]):
        assert a.equals(b)


def test_exterior_rings_run_anticlockwise_and_holes_clockwise():
    clockwise = Polygon([(0, 0), (0, 1), (1, 1), (1, 0)])
    ds = geometry.encode(
        [Polygon(clockwise.exterior.coords, [box(0.2, 0.2, 0.4, 0.4).exterior.coords])]
    )
    rings = geometry.decode(ds)[0]
    assert rings.exterior.is_ccw and not rings.interiors[0].is_ccw


def test_lines_round_trip():
    lines = [LineString([(0, 0), (1, 1), (2, 0)]), None]
    back = geometry.decode(geometry.encode(lines, "line", "fireline"), "line", "fireline")
    assert back[0].equals(lines[0]) and back[1] is None


def test_selected_rows_decode_alone():
    geoms = [box(i, i, i + 1, i + 1) for i in range(5)]
    ds = geometry.encode(geoms)
    sub = geometry.select(ds, [1, 3])
    assert [g.bounds for g in geometry.decode(sub)] == [geoms[1].bounds, geoms[3].bounds]


def test_area_is_geodesic():
    one_degree = geometry.geodesic_area_km2([box(0, 0, 1, 1)])[0]
    assert one_degree == pytest.approx(12_309, rel=1e-3)


def test_area_of_a_ring_that_repairs_into_a_polygon_and_a_line():
    # A square with a spike: make_valid gives the square plus the spike as a line.
    spiked = Polygon([(0, 0), (1, 0), (1, 1), (1, 2), (1, 1), (0, 1)])
    assert geometry.geodesic_area_km2([spiked])[0] == pytest.approx(12_309, rel=1e-3)


def perimeters(times, geoms, kind="extent", fire_id="a"):
    frame = pd.DataFrame(
        {
            "fire_id": [fire_id] * len(times),
            "time": times,
            "kind": schema.PERIMETER_KINDS[kind],
            "method": schema.METHODS["airborne_infrared"],
        }
    )
    return schema.perimeters_dataset(frame, geoms, "test")


def test_perimeter_rows_take_defaults_and_computed_area():
    ds = perimeters([T0], [box(0, 0, 1, 1)])
    assert np.isnat(ds["time_start"].values[0])
    assert np.isnan(ds["area_km2_reported"].values[0])
    assert ds["area_km2"].values[0] == pytest.approx(12_309, rel=1e-3)
    assert ds["kind"].attrs["flag_meanings"] == "extent final increment"
    with pytest.raises(ValueError, match="not in the perimeter schema"):
        schema.perimeters_dataset(
            pd.DataFrame({"fire_id": ["a"], "colour": [1]}), [box(0, 0, 1, 1)], "x"
        )


def test_source_extras_are_kept_under_their_prefix():
    frame = pd.DataFrame(
        {
            "fire_id": ["a"],
            "time": [T0],
            "kind": 0,
            "method": 1,
            "src_pixels": [12],
            "src_label": ["AM"],
        }
    )
    ds = schema.perimeters_dataset(frame, [box(0, 0, 1, 1)], "x")
    assert ds["src_pixels"].values[0] == 12 and ds["src_label"].values[0] == "AM"


def test_detections_need_a_position_and_fill_the_rest():
    frame = pd.DataFrame(
        {
            "time": [T0 + pd.Timedelta(hours=1), T0],
            "latitude": [1.0, 2.0],
            "longitude": [3.0, 4.0],
            "platform": 3,
        }
    )
    ds = schema.detections_dataset(frame, "test")
    assert list(ds["latitude"].values) == [2.0, 1.0], "sorted by time"
    assert np.isnan(ds["frp"].values).all() and (ds["day_night"].values == -1).all()
    frame.loc[0, "latitude"] = np.nan
    with pytest.raises(ValueError, match="without a position"):
        schema.detections_dataset(frame, "test")


def test_confidence_from_percent():
    assert list(schema.confidence_from_percent([0, 29, 30, 79, 80, 100])) == [0, 0, 1, 1, 2, 2]


def test_perimeters_append_and_decode_across_partitions(local_config):
    repo = store.repo("perimeters", "test", local_config)
    assert store.write(repo, perimeters([T0], [holed()]), "2026-08-01", "test")
    later = perimeters(
        [T0 + pd.Timedelta(days=1)] * 2,
        [box(0, 0, 5, 5), MultiPolygon([box(8, 8, 9, 9), box(10, 10, 11, 11)])],
    )
    assert store.write(repo, later, "2026-08-02", "test")
    assert not store.write(repo, later, "2026-08-02", "test"), "the ledger stops a rewrite"
    ds = store.open_layer(repo)
    assert ds.sizes["perimeter"] == 3
    back = geometry.decode(ds)
    assert back[0].equals(holed()) and back[1].equals(box(0, 0, 5, 5)) and len(back[2].geoms) == 2
    assert ds.attrs["geometry_type"] == "polygon" and ds.attrs["crs"] == "EPSG:4326"
    assert store.written(repo) == {"2026-08-01", "2026-08-02"}


def test_an_empty_partition_never_creates_a_store(local_config):
    repo = store.repo("perimeters", "empty", local_config)
    nothing = perimeters([], [])
    assert not store.write(repo, nothing, "2026-08-01", "test"), "not recorded yet"
    assert store.written(repo) == set()
    assert store.write(repo, perimeters([T0], [holed()], fire_id="named"), "2026-08-02", "t")
    assert store.write(repo, nothing, "2026-08-01", "test"), "recorded once there are rows"
    assert store.written(repo) == {"2026-08-01", "2026-08-02"}
    ds = store.open_layer(repo)
    assert ds.sizes["perimeter"] == 1 and ds["fire_id"].values[0] == "named"


GRID = scoring.Grid.from_coords(np.arange(9.5, -0.5, -1.0), np.arange(0.5, 10.5, 1.0))


def test_arrival_from_perimeters_keeps_the_earliest_time():
    ds = perimeters(
        [T0, T0 + pd.Timedelta(hours=12), T0 + pd.Timedelta(days=5)],
        [box(0, 0, 2, 2), box(0, 0, 4, 4), box(0, 0, 10, 10)],
    )
    arrival = scoring.arrival_from_perimeters(ds, GRID, end=T0 + pd.Timedelta(days=1))
    y, x = GRID.coords()
    at = lambda lat, lon: arrival[np.argmin(abs(y - lat)), np.argmin(abs(x - lon))]  # noqa: E731
    assert at(0.5, 0.5) == np.datetime64(T0)
    assert at(3.5, 3.5) == np.datetime64(T0 + pd.Timedelta(hours=12))
    assert np.isnat(at(8.5, 8.5)), "outside the window"
    final = perimeters([T0], [box(0, 0, 1, 1)], kind="final")
    assert np.isnat(scoring.arrival_from_perimeters(final, GRID)).all(), (
        "a final perimeter has no time"
    )
    assert (~np.isnat(scoring.arrival_from_perimeters(final, GRID, kinds=("final",)))).sum() == 1


def test_arrival_from_detections_draws_footprints():
    frame = pd.DataFrame(
        {
            "time": [T0 + pd.Timedelta(hours=2), T0],
            "latitude": [5.5, 5.5],
            "longitude": [5.5, 5.5],
            "pixel_width_km": [300.0, 1.0],
            "pixel_height_km": [300.0, 1.0],
            "platform": 16,
            "confidence": [2, 2],
        }
    )
    arrival = scoring.arrival_from_detections(schema.detections_dataset(frame, "t"), GRID)
    burned = ~np.isnat(arrival)
    assert 4 <= burned.sum() <= 16, "a ~3 degree footprint covers a few cells"
    assert arrival[4, 5] == np.datetime64(T0), "the earlier small pixel wins its cell"
    low = frame.assign(confidence=0)
    assert np.isnat(
        scoring.arrival_from_detections(schema.detections_dataset(low, "t"), GRID)
    ).all()


def test_burn_dates_regrid_to_the_earliest():
    import xarray as xr

    fine_y = np.arange(9.75, 0, -0.5)
    fine_x = np.arange(0.25, 10, 0.5)
    values = np.full((len(fine_y), len(fine_x)), np.datetime64("NaT"), dtype="datetime64[ns]")
    values[0, 0] = np.datetime64(T0 + pd.Timedelta(days=1))
    values[1, 1] = np.datetime64(T0)
    da = xr.DataArray(
        values, dims=("latitude", "longitude"), coords={"latitude": fine_y, "longitude": fine_x}
    )
    arrival = scoring.arrival_from_burn_dates(da, GRID)
    assert arrival[0, 0] == np.datetime64(T0)
    assert (~np.isnat(arrival)).sum() == 1


def test_scores():
    obs = np.full((10, 10), np.datetime64("NaT"), dtype="datetime64[ns]")
    obs[:5, :5] = np.datetime64(T0)
    model = np.full_like(obs, np.datetime64("NaT"))
    model[:5, :4] = np.datetime64(T0 + pd.Timedelta(hours=3))
    model[9, 9] = np.datetime64(T0)
    table = scoring.score(model, obs, [T0 + pd.Timedelta(hours=6)], windows=(1,))
    row = table.iloc[0]
    assert (row.hits, row.false_alarms, row.misses) == (20, 1, 5)
    assert row.jaccard == pytest.approx(20 / 26)
    assert row.sorensen == pytest.approx(40 / 46)
    assert row.arrival_mean_hours == pytest.approx(3.0)
    assert scoring.fractions_skill_score(obs == obs, obs == obs, 3) == pytest.approx(1.0)
    masks = np.stack([np.eye(3, dtype=bool), np.ones((3, 3), dtype=bool)])
    arrival = scoring.arrival_from_masks(
        masks, [T0 + pd.Timedelta(hours=1), T0 + pd.Timedelta(hours=2)]
    )
    assert arrival[0, 0] == np.datetime64(T0 + pd.Timedelta(hours=1))
    assert arrival[0, 1] == np.datetime64(T0 + pd.Timedelta(hours=2))
