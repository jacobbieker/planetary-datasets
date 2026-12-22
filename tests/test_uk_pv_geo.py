"""Offline tests for the UKPVGeo provider."""

import json

import pandas as pd
import pytest

from planetary_datasets.providers.assets import uk_pv_geo


def _feature(osm_id, geometry, **props):
    base = {
        "osm_id": osm_id, "osm_objtype": "node", "repd_id": None, "repd_site_name": None,
        "capacity_repd_MWp": None, "capacity_osm_MWp": None, "area_sqm": 0.0, "located": "roof",
        "orientation": None, "osm_power_type": "generator", "osm_tag_start_date": None,
        "num_modules": None, "repd_status": None, "repd_operational_date": None,
        "old_repd_id": None, "osm_cluster_id": 1, "repd_cluster_id": None,
        "source_capacity": None, "source_obj": None, "match_rule": None, "osm_name": None,
    }  # fmt: skip
    return {"type": "Feature", "properties": {**base, **props}, "geometry": geometry}


@pytest.fixture
def geojson(tmp_path):
    ring = [[0, 50], [0.001, 50], [0.001, 50.001], [0, 50.001], [0, 50]]
    features = [
        _feature("1", {"type": "Point", "coordinates": [-1.41, 53.04]}),
        _feature(
            "2", {"type": "Polygon", "coordinates": [ring]}, osm_objtype="way", located="ground",
            repd_id=1019, capacity_repd_MWp=5.0, area_sqm=7000.0, old_repd_id="A0503",
        ),
    ]  # fmt: skip
    path = tmp_path / "g.geojson"
    path.write_text(json.dumps({"type": "FeatureCollection", "features": features}))
    return str(path)


def test_parse_points_and_polygons(geojson):
    df = uk_pv_geo.parse(geojson)
    assert df["osm_id"].tolist() == ["1", "2"]
    assert df.loc[0, "latitude"] == pytest.approx(53.04) and df.loc[0, "longitude"] == -1.41
    assert df.loc[1, "geometry_type"] == "Polygon" and 50 < df.loc[1, "latitude"] < 50.001
    assert df.loc[1, "geometry_wkt"].startswith("POLYGON")
    assert df.loc[1, "capacity_repd_MWp"] == 5.0 and pd.isna(df.loc[0, "capacity_repd_MWp"])
    assert df.loc[0, "old_repd_id"] == ""


def test_provider_roundtrip_and_other_months_skipped(local_config, geojson, monkeypatch):
    p = uk_pv_geo.UKPVGeoProvider()
    assert p.fetch(pd.Timestamp("2021-01-01")) == []
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **kw: [geojson])
    assert p.run_partition(pd.Timestamp("2020-09-01"))
    out = p.read()
    assert len(out) == 2 and out["snapshot_date"].iloc[0] == pd.Timestamp("2020-09-30")
    assert "ODbL" in uk_pv_geo.ATTRS["license"]
