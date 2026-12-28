"""Offline tests for the OSM power-feature extractor (pure parts plus a synthetic pbf)."""

import json

import pytest

from planetary_datasets.providers.grid import osm_power_features as o

osmium = pytest.importorskip("osmium")


@pytest.mark.parametrize(
    "value,expected",
    [
        ("2.5 MW", 2.5e6),
        ("500 kW", 5e5),
        ("3MW", 3e6),
        ("1,5 GW", 1.5e9),
        ("2000", 2000.0),
        ("big", None),
    ],
)
def test_output_w(value, expected):
    assert o.output_w(value) == expected


@pytest.fixture
def pbf(tmp_path):
    path = str(tmp_path / "t.osm.pbf")
    with osmium.SimpleWriter(path) as w:
        for i, (lon, lat) in enumerate(
            [(6.0, 49.0), (6.1, 49.0), (6.1, 49.1), (6.0, 49.1)], start=1
        ):
            w.add_node(osmium.osm.mutable.Node(id=i, location=(lon, lat)))
        w.add_node(
            osmium.osm.mutable.Node(
                id=20,
                location=(7.0, 50.0),
                tags={"power": "generator", "generator:output:electricity": "3 MW"},
            )
        )
        w.add_node(osmium.osm.mutable.Node(id=21, location=(7.1, 50.0), tags={"power": "tower"}))
        w.add_way(
            osmium.osm.mutable.Way(
                id=10,
                nodes=[1, 2, 3, 4, 1],
                tags={"power": "substation", "voltage": "220000;110000", "name": "S"},
            )
        )
        w.add_way(osmium.osm.mutable.Way(id=11, nodes=[1, 2], tags={"power": "line"}))
    return path


def test_build_table(pbf):
    t = o.build_table(pbf)
    rows = {r["osm_id"]: r for r in t.to_pylist()}
    assert set(rows) == {10, 20}
    assert rows[10]["osm_type"] == "way" and rows[10]["voltage_max_v"] == 220000.0
    assert rows[10]["lon"] == pytest.approx(6.05)
    assert rows[20]["output_w"] == 3e6
    assert (
        "Polygon" in json.loads(t.schema.metadata[b"geo"])["columns"]["geometry"]["geometry_types"]
    )


def test_archive_writes_odbl_licence(pbf, local_config, monkeypatch):
    monkeypatch.setattr(o, "pbf_timestamp", lambda _: "2026-12-20")
    out = o.archive(pbf, "test", config=local_config)
    assert "snapshot=2026-12-20/test.parquet" in out
    root = local_config.local_store_path(o.PREFIX + "/snapshot=2026-12-20")
    assert "Open Database License" in (root / "LICENSE-ODbL-test.txt").read_text()
