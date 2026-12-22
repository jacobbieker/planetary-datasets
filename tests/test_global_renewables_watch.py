"""Global Renewables Watch archive, offline with a synthetic GeoPackage."""

import geopandas as gpd
import pytest
from shapely.geometry import Point

from planetary_datasets.providers.energy import global_renewables_watch as grw


@pytest.fixture
def gpkg(tmp_path):
    gdf = gpd.GeoDataFrame(
        {"construction_year": [2018.0, 2022.0], "COUNTRY": ["GBR", "DEU"]},
        geometry=[Point(-11131949.08, 6446275.84), Point(1113194.9, 6800125.45)],
        crs=3857,
    )
    path = tmp_path / "wind.gpkg"
    gdf.to_file(path, driver="GPKG")
    return str(path)


def test_archive_roundtrip_and_licence(gpkg, local_config):
    target = grw.archive("wind", gpkg, config=local_config)
    assert target.endswith("global_renewables_watch/wind.parquet")
    gdf = grw.read("wind", config=local_config)
    assert gdf.crs.to_epsg() == 4326
    assert list(gdf.COUNTRY) == ["GBR", "DEU"]
    assert gdf.geometry.iloc[0].x == pytest.approx(-100.0, abs=1e-3)
    import pyarrow.parquet as pq

    with open(target, "rb") as f:
        meta = pq.read_schema(f).metadata[grw.META_KEY]
    assert b"CDLA-Permissive-2.0" in meta
    assert "CDLA-Permissive-2.0" in open(target.replace("wind.parquet", "LICENSE.txt")).read()


def test_never_overwrites(gpkg, local_config):
    grw.archive("wind", gpkg, config=local_config)
    with pytest.raises(grw.AlreadyArchived):
        grw.archive("wind", gpkg, config=local_config)
