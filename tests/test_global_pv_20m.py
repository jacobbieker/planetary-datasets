"""Offline tests for the global PV 20 m tile archive (synthetic zip of GeoTIFFs)."""

import zipfile

import numpy as np
import pytest

rasterio = pytest.importorskip("rasterio")

from rasterio.transform import from_origin  # noqa: E402

from planetary_datasets.providers.energy import global_pv_20m as g  # noqa: E402


def _tif(path, crs="EPSG:32631"):
    a = np.full((40, 50), 255, dtype="uint8")
    a[:3, :4] = 1
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=50,
        height=40,
        count=1,
        dtype="uint8",
        crs=crs,
        transform=from_origin(500000, 5000000, 20, 20),
        nodata=255,
    ) as dst:
        dst.write(a, 1)


@pytest.fixture
def zip_path(tmp_path):
    z = tmp_path / "2022.zip"
    for i in (101, 102):
        _tif(tmp_path / f"ty{i}_2022.tif")
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("2022/", "")
        for i in (101, 102):
            zf.write(tmp_path / f"ty{i}_2022.tif", f"2022/ty{i}_2022.tif")
    return str(z)


def test_archive_year_roundtrip(zip_path, local_config):
    out = g.archive_year(zip_path, 2022, local_config, workers=1)
    assert out.endswith("tile_index_2022.parquet")
    idx = g.tile_index(2022, local_config)
    assert sorted(idx.tile_id) == [101, 102]
    assert (idx.pv_pixels == 12).all()
    assert idx.pv_area_km2.iloc[0] == pytest.approx(12 * 400e-6)
    assert idx.utm_crs.iloc[0] == "EPSG:32631"
    with g.open_tile(2022, 101, local_config) as r:
        a = r.read(1)
        assert r.nodata == 255 and r.crs.to_epsg() == 32631
        assert int((a == 1).sum()) == 12 and a.shape == (40, 50)
    root = local_config.local_store_path(g.PREFIX)
    assert "CC-BY-4.0" in (root / "LICENSE.txt").read_text()
    with pytest.raises(FileExistsError):
        g.archive_year(zip_path, 2022, local_config, workers=1)
