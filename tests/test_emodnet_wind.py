"""Offline tests for the EMODnet offshore wind provider."""

import json

import pandas as pd
import pytest

from planetary_datasets.providers.assets import emodnet_wind as ew

POINTS = {
    "features": [
        {
            "geometry": {"type": "Point", "coordinates": [2.8, 51.6]},
            "properties": {"country": "Belgium", "name": "Belwind", "n_turbines": 1, "power_mw": 6.0,
                           "status": "Production", "type_inst": None, "updateyear": "2024",
                           "year": "2013", "dist_coast": 43900.7, "notes": None},
        }
    ]
}  # fmt: skip
POLYS = {
    "features": [
        {
            "geometry": {"type": "MultiPolygon", "coordinates": [[[[-2, 56], [-1.9, 56], [-1.9, 56.1], [-2, 56]]]]},
            "properties": {"country": "United Kingdom", "name": "Kincardine", "n_turbines": 6,
                           "power_mw": 50.0, "status": "Production", "type_inst": "Floating",
                           "updateyear": "2026", "year": None, "dist_coast": 14143.5,
                           "area_sqkm": 25.4, "notes": None},
        }
    ]
}  # fmt: skip


def test_parse_points_and_polygons():
    df = ew.parse({"point": POINTS, "polygon": POLYS})
    assert df["geometry_kind"].tolist() == ["point", "polygon"]
    assert df.loc[0, "latitude"] == 51.6 and df.loc[0, "longitude"] == 2.8
    assert 56 <= df.loc[1, "latitude"] <= 56.1 and df.loc[1, "geometry_wkt"].startswith(
        "MULTIPOLYGON"
    )
    assert df.loc[1, "installation_type"] == "Floating" and df.loc[0, "start_year"] == 2013
    assert pd.isna(df.loc[1, "start_year"]) and pd.isna(df.loc[0, "area_km2"])


def test_provider_roundtrip_and_old_year_skipped(local_config, tmp_path, monkeypatch):
    p = ew.EMODnetWindProvider()
    assert p.fetch(pd.Timestamp("2019-01-01")) == []
    paths = []
    for name, data in (("point", POINTS), ("polygon", POLYS)):
        path = tmp_path / f"{name}.json"
        path.write_text(json.dumps(data))
        paths.append(str(path))
    monkeypatch.setattr(p, "fetch", lambda it, temp_dir=None, **kw: paths)
    year = pd.Timestamp.now("UTC").year
    assert p.run_partition(pd.Timestamp(year, 1, 1))
    out = p.read()
    assert len(out) == 2 and out["country"].tolist() == ["Belgium", "United Kingdom"]
    assert "CC-BY 4.0" in ew.ATTRS["license"]
