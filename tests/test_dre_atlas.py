"""DRE Atlas reader against small local country files laid out like the release."""

from __future__ import annotations

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from planetary_datasets.providers.virtualized import dre_atlas as dre


def bbox(x, y):
    """A point-sized ``bbox`` struct value."""
    return {"xmin": x, "ymin": y, "xmax": x + 0.001, "ymax": y + 0.001}


def write_country(root, iso, rows):
    """Write a country file with the release's column names for the columns the tests use."""
    names = [
        "lon", "lat", "hull_area", "population", "num_connections", "demand", "has_nightlight",
        "distance_to_transmission_lines", "distance_to_substation", "village_name",
        "main_road_access", "mean_rwi", "security_risk",
    ]  # fmt: skip
    columns = {n: [r.get(n) for r in rows] for n in names}
    columns["country_iso3"] = [iso] * len(rows)
    columns["geometry"] = [b"wkb"] * len(rows)
    columns["bbox"] = [bbox(r["lon"], r["lat"]) for r in rows]
    folder = root / f"country_iso3={iso}"
    folder.mkdir(parents=True)
    pq.write_table(pa.table(columns), folder / f"{iso}.parquet")


ROWS = [
    {
        "lon": 29.1, "lat": -1.9, "hull_area": 2.0, "population": 1000, "num_connections": 200,
        "demand": 100.0, "has_nightlight": True, "distance_to_transmission_lines": 2.0,
        "distance_to_substation": 10.0, "village_name": "A", "main_road_access": True,
        "mean_rwi": 0.5, "security_risk": "low",
    },
    {
        "lon": 29.2, "lat": -1.8, "hull_area": 1.0, "population": 3000, "num_connections": 600,
        "demand": 300.0, "has_nightlight": False, "distance_to_transmission_lines": 6.0,
        "distance_to_substation": None, "village_name": "B", "main_road_access": False,
        "mean_rwi": None, "security_risk": "high",
    },
    {
        "lon": 30.6, "lat": -2.4, "hull_area": 0.5, "population": 500, "num_connections": 100,
        "demand": 50.0, "has_nightlight": None, "distance_to_transmission_lines": None,
        "distance_to_substation": None, "village_name": "C", "main_road_access": None,
        "mean_rwi": 0.1, "security_risk": "low",
    },
]  # fmt: skip


@pytest.fixture
def root(tmp_path):
    """A release folder with one country of three settlements."""
    write_country(tmp_path, "RWA", ROWS)
    return tmp_path


def test_default_read_holds_back_osm_and_noncommercial_columns(root):
    """The default columns exclude ODbL, RWI and ACLED columns and the geometry."""
    table = dre.read_settlements("RWA", root=str(root))
    assert table.num_rows == 3
    for name in dre.ODBL_COLUMNS | dre.NONCOMMERCIAL_COLUMNS | {"geometry", "bbox"}:
        assert name not in table.column_names
    assert {"population", "demand", "has_nightlight"} <= set(table.column_names)
    meta = {k.decode(): v.decode() for k, v in table.schema.metadata.items()}
    assert meta["license"] == "CC-BY-4.0" and "ESMAP" in meta["attribution"]
    assert meta["citation"].startswith("VIDA, ESMAP and IFC (2025)")
    assert "'demand': 'kWh/day'" in meta["units"]


def test_naming_a_held_back_column_needs_its_opt_in(root):
    """OSM columns need accept_odbl; RWI and ACLED need the research flag; truthy is not enough."""
    with pytest.raises(dre.LicenceNotAccepted, match="ODbL"):
        dre.read_settlements("RWA", columns=["village_name"], root=str(root))
    with pytest.raises(dre.LicenceNotAccepted, match="CC BY-NC"):
        dre.read_settlements("RWA", columns=["mean_rwi"], root=str(root))
    with pytest.raises(dre.LicenceNotAccepted, match="ACLED"):
        dre.read_settlements("RWA", columns=["security_risk"], root=str(root))
    with pytest.raises(dre.LicenceNotAccepted):
        dre.read_settlements("RWA", columns=["village_name"], accept_odbl=1, root=str(root))
    ok = dre.read_settlements("RWA", columns=["village_name"], accept_odbl=True, root=str(root))
    assert ok.column("village_name").to_pylist() == ["A", "B", "C"]
    rwi = dre.read_settlements(
        "RWA", columns=["mean_rwi"], accept_noncommercial_research=True, root=str(root)
    )
    assert rwi.column("mean_rwi").to_pylist() == [0.5, None, 0.1]
    assert (
        "village_name" in dre.read_settlements("RWA", accept_odbl=True, root=str(root)).column_names
    )


def test_box_filter_and_geometry(root):
    """A box keeps the settlements whose bounding box meets it; geometry is opt-in."""
    table = dre.read_settlements(
        "RWA", west=29.0, south=-2.0, east=29.5, north=-1.5, columns=["population"], root=str(root)
    )
    assert sorted(table.column("population").to_pylist()) == [1000, 3000]
    geo = dre.read_settlements("RWA", columns=["population"], geometry=True, root=str(root))
    assert {"geometry", "bbox"} <= set(geo.column_names)


def test_argument_errors(root, tmp_path):
    """Bad codes, columns and boxes are ValueErrors; a missing country is FileNotFoundError."""
    with pytest.raises(ValueError, match="alpha-3"):
        dre.read_settlements("rwa", root=str(root))
    with pytest.raises(ValueError, match="no such columns"):
        dre.read_settlements("RWA", columns=["nope"], root=str(root))
    with pytest.raises(ValueError, match="all four"):
        dre.read_settlements("RWA", west=1.0, root=str(root))
    with pytest.raises(ValueError, match="antimeridian"):
        dre.read_settlements("RWA", west=10.0, south=0, east=-10.0, north=1, root=str(root))
    with pytest.raises(FileNotFoundError):
        dre.read_settlements("XXX", root=str(root))
    with pytest.raises(ValueError, match="max_rows"):
        dre.read_settlements("RWA", max_rows=1, root=str(root))
    with pytest.raises(ValueError, match="at least 1"):
        dre.read_settlements("RWA", retries=0, root=str(root))


def test_aggregate_box_sums_and_weighted_means(root):
    """Sums, nightlight share, settled fraction and population-weighted distances per cell."""
    grid = dre.aggregate_box(
        "RWA", west=29.0, south=-3.0, east=31.0, north=-1.0, cell_deg=1.0, root=str(root)
    )
    assert grid["population"].values.sum() == 4500
    # A and B share the cell 29-30 E, 2-1 S; C is in 30-31 E, 3-2 S.
    a = grid.sel(lat=-1.5, lon=29.5)
    assert int(a["settlements"]) == 2 and float(a["population"]) == 4000.0
    assert float(a["connections"]) == 800.0 and float(a["demand_kwh_day"]) == 400.0
    assert float(a["nightlight_share"]) == pytest.approx(1000 / 4000)
    assert float(a["grid_distance_km"]) == pytest.approx((2 * 1000 + 6 * 3000) / 4000)
    assert float(a["substation_distance_km"]) == pytest.approx(10.0)
    assert float(a["settled_fraction"]) > 0
    c = grid.sel(lat=-2.5, lon=30.5)
    assert float(c["population_with_nightlight"]) == 0.0
    assert float(c["nightlight_share"]) != float(c["nightlight_share"])  # flag is null: NaN, not 0
    assert float(c["grid_distance_km"]) != float(c["grid_distance_km"])  # NaN: no value
    empty = grid.sel(lat=-1.5, lon=30.5)
    assert float(empty["nightlight_share"]) != float(empty["nightlight_share"])
    assert grid.attrs["license"] == "CC-BY-4.0" and "Potential connections" in grid.attrs["comment"]


def test_aggregate_box_needs_whole_cells(root):
    """A box that is not a whole number of cells is refused by the shared grid helper."""
    with pytest.raises(ValueError, match="whole number"):
        dre.aggregate_box(
            "RWA", west=29.0, south=-3.0, east=30.5, north=-1.0, cell_deg=1.0, root=str(root)
        )


def test_aggregate_never_reads_held_back_columns(root, monkeypatch):
    """The grid uses only default-safe columns, so it needs no opt-in."""
    seen = []
    real = dre.read_settlements

    def spy(*args, **kwargs):
        seen.append(kwargs["columns"])
        return real(*args, **kwargs)

    monkeypatch.setattr(dre, "read_settlements", spy)
    dre.aggregate_box(
        "RWA", west=29.0, south=-3.0, east=31.0, north=-1.0, cell_deg=1.0, root=str(root)
    )
    assert seen and not set(seen[0]) & (dre.ODBL_COLUMNS | dre.NONCOMMERCIAL_COLUMNS)


def test_opt_in_modules_are_not_imported_by_the_package():
    """The reader is not imported with the package, so nothing is enabled by default."""
    import subprocess
    import sys

    code = (
        "import sys, planetary_datasets.providers.virtualized as v;"
        "print('dre_atlas' in ' '.join(sys.modules))"
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert out.stdout.strip() == "False", out.stderr


def test_s3_errors_become_permanent_errors(root, monkeypatch):
    """A plain OSError for a refused or missing key is not retried and keeps a useful type."""
    import pyarrow.dataset as pads

    calls = []

    def refused(*args, **kwargs):
        calls.append(1)
        raise OSError("AWS Error ACCESS_DENIED during GetObject: AccessDenied")

    monkeypatch.setattr("time.sleep", lambda s: None)
    monkeypatch.setattr(pads, "dataset", refused)
    with pytest.raises(PermissionError, match="or the country has no file"):
        dre.read_settlements("RWA", root=str(root))
    assert calls == [1]

    def missing(*args, **kwargs):
        raise OSError("Path does not exist 'x'")

    monkeypatch.setattr(pads, "dataset", missing)
    with pytest.raises(FileNotFoundError):
        dre.read_settlements("RWA", root=str(root))


def test_errors_while_reading_rows_are_classified_too(root, monkeypatch):
    """The same mapping applies to errors raised by to_table, not only by dataset()."""
    import types

    import pyarrow.dataset as pads

    calls = []

    def boom(*args, **kwargs):
        calls.append(1)
        raise OSError("AWS Error ACCESS_DENIED during GetObject")

    fake = types.SimpleNamespace(schema=types.SimpleNamespace(names=["population"]), to_table=boom)
    monkeypatch.setattr("time.sleep", lambda s: None)
    monkeypatch.setattr(pads, "dataset", lambda *a, **k: fake)
    with pytest.raises(PermissionError):
        dre.read_settlements("RWA", root=str(root))
    assert calls == [1]


def test_geometry_does_not_bypass_the_gates(root):
    """geometry=True adds the polygon only; held-back columns still need their flags."""
    with pytest.raises(dre.LicenceNotAccepted):
        dre.read_settlements("RWA", columns=["mean_rwi"], geometry=True, root=str(root))
    plain = dre.read_settlements("RWA", geometry=True, root=str(root))
    assert "geometry" in plain.column_names and "mean_rwi" not in plain.column_names


def test_null_population_counts_as_zero_and_bad_boxes_are_refused(tmp_path):
    """A settlement with no population adds nothing; non-finite edges and non-ASCII codes fail."""
    rows = [dict(ROWS[0], population=None), dict(ROWS[1])]
    write_country(tmp_path, "RWA", rows)
    grid = dre.aggregate_box(
        "RWA", west=29.0, south=-3.0, east=31.0, north=-1.0, cell_deg=1.0, root=str(tmp_path)
    )
    assert float(grid["population"].sum()) == 3000.0
    with pytest.raises(ValueError, match="finite"):
        dre.read_settlements("RWA", west=float("nan"), south=0, east=1, north=1, root=str(tmp_path))
    with pytest.raises(ValueError, match="alpha-3"):
        dre.read_settlements("R\u00c4A", root=str(tmp_path))


def test_aggregate_variables_carry_units(root):
    """Each aggregate variable names its unit."""
    grid = dre.aggregate_box(
        "RWA", west=29.0, south=-3.0, east=31.0, north=-1.0, cell_deg=1.0, root=str(root)
    )
    assert grid["demand_kwh_day"].attrs["units"] == "kWh/day"
    assert grid["grid_distance_km"].attrs["units"] == "km"


def test_error_classification_uses_words_not_digits(root, monkeypatch):
    """A request id containing 403 or 404 stays transient and is retried, and keeps its own type."""
    import pyarrow.dataset as pads

    calls = []

    def flaky(*args, **kwargs):
        calls.append(1)
        raise OSError("AWS Error INTERNAL_FAILURE request id 5403404abc")

    monkeypatch.setattr("time.sleep", lambda s: None)
    monkeypatch.setattr(pads, "dataset", flaky)
    with pytest.raises(OSError, match="INTERNAL_FAILURE") as info:
        dre.read_settlements("RWA", root=str(root), retries=3)
    assert len(calls) == 3
    assert info.value.__cause__ is None  # re-raised as itself, not chained to itself
    assert isinstance(dre._classify(OSError("HTTP status 404"), "p"), FileNotFoundError)
    assert isinstance(dre._classify(OSError("HTTP response code: 403"), "p"), PermissionError)
