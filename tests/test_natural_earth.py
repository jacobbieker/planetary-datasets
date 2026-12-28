"""Offline tests for the Natural Earth land asset: a tiny shapefile stands in for the download."""

from __future__ import annotations

import zipfile

import geopandas as gpd
import pytest
from shapely.geometry import box

from planetary_datasets.providers import natural_earth as ne


def _archive(tmp_path, crs="EPSG:4326"):
    shp = tmp_path / "shp"
    shp.mkdir()
    gpd.GeoDataFrame(
        {"featurecla": ["Land", "Land"]}, geometry=[box(0, 0, 1, 1), box(5, 5, 6, 6)], crs=crs
    ).to_file(shp / "ne_10m_land.shp")
    archive = tmp_path / "ne_10m_land.zip"
    with zipfile.ZipFile(archive, "w") as handle:
        for path in shp.iterdir():
            handle.write(path, path.name)
    return archive


def test_convert_and_publish(tmp_path, local_config):
    """The zip becomes GeoParquet; publishing is idempotent and keeps the first copy."""
    land = ne.land_to_geoparquet(_archive(tmp_path), tmp_path / "out" / "land.parquet")
    assert len(land) == 2
    target = ne.publish(tmp_path / "out" / "land.parquet", local_config)
    assert target.endswith(ne.STORE_PREFIX)
    back = gpd.read_parquet(target)
    assert len(back) == 2 and back.crs.to_epsg() == 4326
    assert back.geometry.iloc[0].contains(box(0.2, 0.2, 0.4, 0.4).centroid)
    (tmp_path / "out" / "land.parquet").write_bytes(b"changed")
    ne.publish(tmp_path / "out" / "land.parquet", local_config)
    assert len(gpd.read_parquet(target)) == 2


def test_wrong_crs_rejected(tmp_path):
    """A projected archive is refused, since the asset is longitude/latitude."""
    with pytest.raises(ValueError):
        ne.land_to_geoparquet(_archive(tmp_path, "EPSG:3857"), tmp_path / "x.parquet")


def test_invalid_geometry_repaired_and_licence_in_metadata(tmp_path):
    """A self-intersecting polygon is repaired and the licence travels in the file."""
    import pyarrow.parquet as pq
    from shapely.geometry import Polygon

    bowtie = Polygon([(0, 0), (1, 1), (1, 0), (0, 1)])
    shp = tmp_path / "shp"
    shp.mkdir()
    gpd.GeoDataFrame({"featurecla": ["Land"]}, geometry=[bowtie], crs="EPSG:4326").to_file(
        shp / "ne_10m_land.shp"
    )
    archive = tmp_path / "ne_10m_land.zip"
    with zipfile.ZipFile(archive, "w") as handle:
        for path in shp.iterdir():
            handle.write(path, path.name)
    land = ne.land_to_geoparquet(archive, tmp_path / "out.parquet")
    assert land.geometry.is_valid.all()
    assert set(land.geometry.geom_type) <= {"Polygon", "MultiPolygon"}
    metadata = pq.read_schema(tmp_path / "out.parquet").metadata
    assert b"public domain" in metadata[b"license"].lower()
    assert b"geo" in metadata and metadata[b"source"] == ne.LAND_URL.encode()
    assert gpd.read_parquet(tmp_path / "out.parquet").geometry.is_valid.all()


def test_repair_drops_non_polygonal_parts_and_never_a_feature():
    """A polygon pinched to a line gives a collection; polygons are kept, a lone line is not."""
    from shapely.geometry import LineString, Polygon

    pinched = Polygon([(0, 0), (2, 0), (2, 2), (1, 1), (1, 0.5), (1, 1), (0, 2)])
    from shapely import make_valid

    assert make_valid(pinched).geom_type == "GeometryCollection"
    repaired = ne._repair(0, pinched)
    assert repaired.geom_type in {"Polygon", "MultiPolygon"} and repaired.is_valid
    flat = Polygon([(0, 0), (1, 1), (2, 2)])
    assert make_valid(flat).geom_type == "MultiLineString"
    assert ne._repair(1, flat).equals(flat)
    assert ne._polygons(LineString([(0, 0), (1, 1)])) == []
