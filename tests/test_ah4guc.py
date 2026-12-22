"""Offline tests for the AH4GUC store using tiny int32 GeoTIFFs named like the figshare files."""

from __future__ import annotations

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

from helpers import read_store
from planetary_datasets.providers import ah4guc


def fake(path, value, h=12, w=16):
    with rasterio.open(
        path, "w", driver="GTiff", height=h, width=w, count=1, dtype="int32", crs="EPSG:4326",
        transform=from_origin(-180.0, 90.0, 360 / w, 180 / h),
    ) as f:  # fmt: skip
        f.write(np.full((h, w), value, dtype="int32"), 1)


def test_file_names():
    assert ah4guc.file_name(2010, 0) == "AHE_2010_year.tif"
    assert ah4guc.file_name(2050, 3) == "AHE_2050_03_average.tif"


def test_round_trip_scales_to_w_m2_and_refuses_overwrite(tmp_path, local_config):
    fake(tmp_path / "AHE_2010_year.tif", 250000)
    fake(tmp_path / "AHE_2050_01_average.tif", 100000)
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(ah4guc.STORE_PREFIX)
    assert ah4guc.write_store(repo, tmp_path, chunk=6) == 2
    ds = read_store(repo)
    a = ds["ahe"]
    assert a.dims == ("period", "month", "lat", "lon") and a.attrs.get("units", "W m-2")
    assert float(a.sel(period=2010, month=0)[3, 3]) == pytest.approx(2.5)
    assert float(a.sel(period=2050, month=1)[3, 3]) == pytest.approx(1.0)
    assert float(a.sel(period=2010, month=5)[3, 3]) == 0.0
    assert "CC BY 4.0" in ds.attrs["license"]
    with pytest.raises(RuntimeError):
        ah4guc.write_store(repo, tmp_path, chunk=6)


def test_empty_directory(tmp_path, local_config):
    from planetary_datasets.config import get_config

    with pytest.raises(FileNotFoundError):
        ah4guc.write_store(get_config().icechunk_repo(ah4guc.STORE_PREFIX), tmp_path)
