"""Offline tests for the OSM power-line extractor (pure parts plus a synthetic pbf)."""

import json
import shutil

import pytest

from planetary_datasets.providers.grid import osm_power_lines as o

osmium = pytest.importorskip("osmium")


@pytest.mark.parametrize(
    "tag,expected",
    [("220000;110000", 220000.0), ("380000", 380000.0), ("high", None), (None, None)],
)
def test_max_voltage(tag, expected):
    assert o.max_voltage_v(tag) == expected


@pytest.fixture
def pbf(tmp_path):
    path = str(tmp_path / "t.osm.pbf")
    with osmium.SimpleWriter(path) as w:
        for i, (lon, lat) in enumerate([(6.0, 49.0), (6.1, 49.1), (6.2, 49.2)], start=1):
            w.add_node(osmium.osm.mutable.Node(id=i, location=(lon, lat)))
        w.add_way(
            osmium.osm.mutable.Way(
                id=10, nodes=[1, 2, 3], tags={"power": "line", "voltage": "220000;110000"}
            )
        )
        w.add_way(osmium.osm.mutable.Way(id=11, nodes=[1, 2], tags={"power": "pole"}))
        w.add_way(osmium.osm.mutable.Way(id=12, nodes=[2, 3], tags={"highway": "road"}))
    return path


def test_build_table_keeps_only_power_lines(pbf):
    table = o.build_table(pbf)
    assert table.column("osm_id").to_pylist() == [10]
    assert table.column("voltage_max_v").to_pylist() == [220000.0]
    assert json.loads(table.schema.metadata[b"geo"])["primary_column"] == "geometry"


def test_archive_writes_odbl_licence(pbf, local_config, monkeypatch):
    monkeypatch.setattr(o, "pbf_timestamp", lambda _: "2026-12-20")
    out = o.archive(pbf, "test", config=local_config)
    assert "snapshot=2026-12-20/test.parquet" in out
    root = local_config.local_store_path(o.PREFIX + "/snapshot=2026-12-20")
    assert "Open Database License" in (root / "LICENSE-ODbL-test.txt").read_text()
    assert "ODbL" in (root / "README.md").read_text()
