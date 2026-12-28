"""Offline tests for the Kruitwagen PV archive (synthetic zip)."""

import json
import zipfile

import pytest

from planetary_datasets.providers.energy import kruitwagen_pv as k


def _fc(n, props):
    feats = [
        {
            "type": "Feature",
            "properties": props(i),
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[i, 0], [i + 1, 0], [i + 1, 1], [i, 1], [i, 0]]],
            },
        }
        for i in range(n)
    ]
    return json.dumps({"type": "FeatureCollection", "features": feats})


@pytest.fixture
def zip_path(tmp_path):
    p = tmp_path / "inv.zip"
    with zipfile.ZipFile(p, "w") as z:
        z.writestr(
            "predicted_set.geojson", _fc(3, lambda i: {"unique_id": i, "capacity_mw": 1.5 * i})
        )
        z.writestr("cv_polygons.geojson", _fc(2, lambda i: {}))
        z.writestr("test_polygons.geojson", _fc(1, lambda i: {"aoi": "003"}))
    return p


def test_counts_checked(zip_path):
    with pytest.raises(ValueError, match="expected 68661"):
        k.build_tables(zip_path)


def test_archive_roundtrip(zip_path, local_config):
    exp = {"predicted_set": 3, "cv_polygons": 2, "test_polygons": 1}
    out = k.archive(zip_path, local_config, expected=exp)
    assert len(out) == 2
    gdf = k.read("predicted_set", local_config)
    assert len(gdf) == 3 and gdf.crs.to_epsg() == 4326
    val = k.read("validation_polygons", local_config)
    assert sorted(val["split"].unique()) == ["cv", "test"]
    assert "CC BY 4.0" in k.attrs_of(config=local_config)["license"]
    root = local_config.local_store_path(k.PREFIX)
    assert "CC-BY-4.0" in (root / "LICENSE.txt").read_text()
    with pytest.raises(FileExistsError):
        k.archive(zip_path, local_config, expected=exp)
