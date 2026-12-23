"""Offline tests for the PyPSA-Eur OSM / OEP substation archives (synthetic inputs)."""

import json

import pyarrow.parquet as pq
import pytest
import shapely

from planetary_datasets.common.vector_archive import read_archive
from planetary_datasets.providers.energy import pypsa_eur_osm as p

LINES = (
    "line_id,bus0,bus1,voltage,length,tags,geometry\n"
    "a-1,b0,b1,380,100.5,way/1,'LINESTRING (5.0 43.0, 6.0 44.0)'\n"
)


def test_pypsa_table_geometry():
    t = p.pypsa_table(LINES)
    assert t.num_rows == 1
    g = shapely.from_wkb(t.column("geometry")[0].as_py())
    assert g.wkt == "LINESTRING (5 43, 6 44)"
    assert json.loads(t.schema.metadata[b"geo"])["columns"]["geometry"]["geometry_types"] == [
        "LineString"
    ]


def test_oep_table_prefers_wgs84_polygon_and_reprojects_geom():
    poly = shapely.Polygon([(8, 50), (8.1, 50), (8.1, 50.1)])
    pt = shapely.Point(8.05, 50.05)
    rows = [
        {
            "version": "v0.2.8",
            "subst_id": 1,
            "point": pt.wkb_hex,
            "polygon": poly.wkb_hex,
            "voltage": "110000",
        },
        {
            "version": "v0.2.8",
            "subst_id": 2,
            "point": None,
            "polygon": None,
            "geom": shapely.Point(4321000, 3210000).wkb_hex,
        },
    ]
    t = p.oep_table(rows)
    geoms = [shapely.from_wkb(v) for v in t.column("geometry").to_pylist()]
    assert geoms[0].geom_type == "Polygon"
    assert geoms[1].geom_type == "Point" and 5 < geoms[1].x < 12 and 45 < geoms[1].y < 55


def test_archive_pypsa_writes_licence(local_config, monkeypatch):
    rec = {
        "id": 99,
        "doi": "10.5281/zenodo.99",
        "metadata": {
            "license": {"id": "odc-odbl"},
            "version": "0.8",
            "publication_date": "2026-11-02",
        },
    }
    monkeypatch.setattr(p, "fetch_pypsa", lambda record=None: (rec, {"lines": LINES}))
    out = p.archive_pypsa(local_config)
    assert out[0].endswith("zenodo=99/lines.parquet")
    table, attrs = read_archive(f"{p.PYPSA_PREFIX}/zenodo=99", "lines.parquet", local_config)
    assert "ODbL" in attrs["license"] and attrs["opt_in"]
    root = local_config.local_store_path(f"{p.PYPSA_PREFIX}/zenodo=99")
    assert "Open Database License" in (root / "LICENSE-ODbL.txt").read_text()
    with pytest.raises(FileExistsError):
        p.archive_pypsa(local_config)


def test_oep_rows_pages_tied_ids_without_loss(monkeypatch):
    rows = [{"version": f"v{v}", "subst_id": i} for v in range(3) for i in range(5)]

    class Resp:
        def __init__(self, data):
            self.data = data

        def raise_for_status(self):
            pass

        def json(self):
            return self.data

    import random

    def get(self, url, params, timeout):
        # like the server: rows tied on the order key come back in an arbitrary order
        order = params["orderby"]
        shuffled = random.sample(rows, len(rows))
        ordered = sorted(shuffled, key=lambda r: tuple(r[k] for k in order))
        return Resp(ordered[params["offset"] : params["offset"] + params["limit"]])

    import requests

    monkeypatch.setattr(requests.Session, "get", get)
    got = list(p.oep_rows("ego_dp_ehv_substation", page=4))
    assert len(got) == len(rows)
    assert {(r["version"], r["subst_id"]) for r in got} == {
        (r["version"], r["subst_id"]) for r in rows
    }
