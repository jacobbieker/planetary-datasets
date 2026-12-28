"""Offline tests for the WorldPop R2024B provider."""

import numpy as np
import pandas as pd
import pytest
import rasterio
from rasterio.transform import from_origin

from planetary_datasets.providers.demographics import worldpop


def _tif(tmp_path):
    path = tmp_path / "pop.tif"
    data = np.array([[1.0, -99999.0, 3.0], [4.0, -2.5, 6.0]], dtype="float32")
    with rasterio.open(
        path, "w", driver="GTiff", width=3, height=2, count=1, dtype="float32",
        crs="EPSG:4326", transform=from_origin(-180.0, 84.0, worldpop.STEP, worldpop.STEP),
        nodata=-99999.0,
    ) as dst:  # fmt: skip
        dst.write(data, 1)
    return str(path)


def test_url_and_read(tmp_path):
    assert worldpop.url_for(2020).endswith(
        "2020/0_Mosaicked/v1/1km_ua/constrained/global_pop_2020_CN_1km_R2024B_UA_v1.tif"
    )
    ds = worldpop.read_year(_tif(tmp_path), 2020)
    assert ds["population"].shape == (1, 2, 3) and np.isnan(ds["population"].values[0, 0, 1])
    values = ds["population"].values[0]
    assert values[1, 1] == np.float32(-2.5)  # only the source's no-data value is masked
    assert abs(ds["y"].values[0] - (84.0 - worldpop.STEP / 2)) < 1e-9
    assert "Creative Commons Attribution 4.0" in ds.attrs["license"]


def test_roundtrip_two_years(local_config, tmp_path, monkeypatch):
    path = _tif(tmp_path)
    provider = worldpop.WorldPopR2024BProvider()
    monkeypatch.setattr(provider, "fetch", lambda it, temp_dir=None, **kw: [path])
    for year in (2020, 2021):
        assert provider.run_partition(pd.Timestamp(f"{year}-01-01"), check_present=False)
    assert provider.missing_timesteps(pd.DatetimeIndex(["2020-01-01", "2022-01-01"])) == [
        pd.Timestamp("2022-01-01")
    ]


def test_provider_is_opt_in(tmp_path):
    provider = worldpop.WorldPopR2024BProvider()
    with pytest.raises(ValueError, match="accept_odbl"):
        provider.fetch(pd.Timestamp("2020-01-01"), temp_dir=tmp_path)
    provider.accept_odbl = True  # what make_provider_asset's provider_kwargs does
    assert provider.fetch(pd.Timestamp("2020-06-01"), temp_dir=tmp_path) == []
