"""Offline tests for the HIFLD transmission-line archive copy."""

import geopandas as gpd
import pytest
from shapely.geometry import LineString

from planetary_datasets.common.vector_archive import AlreadyArchived
from planetary_datasets.providers.grid import hifld_transmission as h


@pytest.fixture
def source(tmp_path, monkeypatch):
    gdf = gpd.GeoDataFrame(
        {"ID": ["1", "2"], "VOLTAGE": ["115", "345"], "SOURCEDATE": [-5, 7], "VAL_DATE": [1, 2]},
        geometry=[LineString([(0, 0), (1, 1)]), LineString([(1, 1), (2, 3)])],
    )
    path = tmp_path / "src.parquet"
    gdf.to_parquet(path)  # geopandas writes crs; strip below to mimic the source
    monkeypatch.setattr(h, "EXPECTED_ROWS", 2)
    return str(path)


def test_roundtrip_adds_crs_licence_and_refuses_overwrite(source, local_config):
    h.archive(source, config=local_config)
    gdf = h.read(local_config)
    assert gdf.crs.to_epsg() == 4326
    assert "SOURCEDATE" not in gdf and len(gdf) == 2
    full = h.read(local_config, drop_unreliable=False)
    assert "SOURCEDATE" in full
    root = local_config.local_store_path(h.PREFIX)
    assert "CC BY 4.0" in (root / "LICENSE.txt").read_text()
    with pytest.raises(AlreadyArchived):
        h.archive(source, config=local_config)


def test_row_count_guard(source, local_config, monkeypatch):
    monkeypatch.setattr(h, "EXPECTED_ROWS", 3)
    with pytest.raises(ValueError):
        h.archive(source, config=local_config)
