"""VIIRS JRR cloud level 2 granules: names, shaping, dropped fields."""

import numpy as np
import pytest
import xarray as xr

from planetary_datasets.providers.polar import (
    JpssViirsJrrCloudHeightProvider,
    JpssViirsJrrCloudMaskProvider,
)
from planetary_datasets.providers.polar.jpss_viirs_jrr import JRR_PROVIDERS

ROWS, COLS = 6, 8


def write_mask(tmp_path, code="j01"):
    """A small CloudMask-like granule with the source's dimension and variable names."""
    path = (
        tmp_path
        / f"JRR-CloudMask_v3r2_{code}_s202612210001182_e202612210002427_c202612210034000.nc"
    )
    dims = ("Rows", "Columns")
    ds = xr.Dataset(
        {
            "Latitude": (dims, np.linspace(0, 1, ROWS * COLS, dtype="f4").reshape(ROWS, COLS)),
            "Longitude": (dims, np.linspace(2, 3, ROWS * COLS, dtype="f4").reshape(ROWS, COLS)),
            "CloudMask": (dims, np.ones((ROWS, COLS), "i1"), {"_FillValue": np.int8(-128)}),
            "CloudProbability": (dims, np.full((ROWS, COLS), 0.5, "f4")),
            "CloudMaskPacked": (dims + ("CldMaskPkedCnst",), np.zeros((ROWS, COLS, 7), "i1")),
            "ClrSkyOBS_RTM": (("RTM_Channels",) + dims, np.zeros((4, ROWS, COLS), "f4")),
            "MeanClrSkyOBS_RTM": (("RTM_Channels",), np.zeros(4, "f4")),
            "TotalPixel": ((), np.int32(ROWS * COLS)),
        }
    )
    ds.to_netcdf(path)
    return str(path)


@pytest.fixture
def shaped(monkeypatch):
    """Granules of the test size rather than 768 x 3200."""
    monkeypatch.setattr(JpssViirsJrrCloudMaskProvider, "granule_shape", {"y": ROWS, "x": COLS})
    monkeypatch.setattr(JpssViirsJrrCloudHeightProvider, "granule_shape", {"y": ROWS, "x": COLS})


def test_every_product_has_its_own_group_in_the_jpss_store(local_config):
    groups = {cls(config=local_config).group for cls in JRR_PROVIDERS}
    assert len(groups) == len(JRR_PROVIDERS)
    assert all(g.startswith("viirs_jrr_cloud_") for g in groups)
    assert {cls.store_prefix for cls in JRR_PROVIDERS} == {"bkr/polar/jpss.icechunk"}


@pytest.mark.parametrize(
    ("code", "satellite"), [("j01", "n20"), ("n20", "n20"), ("n21", "n21"), ("npp", "snpp")]
)
def test_spacecraft_codes_of_both_naming_styles(code, satellite):
    name = f"JRR-CloudMask_v3r2_{code}_s202612210001182_e202612210002427_c202612210034000.nc"
    assert JpssViirsJrrCloudMaskProvider.satellite_of(name) == satellite


def test_mask_granule_keeps_geolocation_and_drops_packed_and_rtm(local_config, tmp_path, shaped):
    ds = JpssViirsJrrCloudMaskProvider(config=local_config).process_granule(write_mask(tmp_path))
    assert ds.sizes["granule"] == 1 and ds.sizes["y"] == ROWS and ds.sizes["x"] == COLS
    assert {"latitude", "longitude", "CloudMask", "CloudProbability"} <= set(ds.data_vars)
    assert not {"CloudMaskPacked", "ClrSkyOBS_RTM", "MeanClrSkyOBS_RTM", "TotalPixel"} & set(ds)
    assert str(ds["granule"].values[0]) == "2026-12-21T00:01:18.2_n20"
    assert str(ds["platform_name"].values[0]) == "NOAA-20"


def test_other_products_leave_geolocation_to_the_mask(local_config, tmp_path, shaped):
    ds = JpssViirsJrrCloudHeightProvider(config=local_config).process_granule(write_mask(tmp_path))
    assert not {"latitude", "longitude"} & set(ds.variables)
    assert "CloudMask" in ds


def test_swath_fields_are_one_granule_per_chunk(local_config, tmp_path, shaped):
    provider = JpssViirsJrrCloudMaskProvider(config=local_config)
    ds = provider.process_granule(write_mask(tmp_path))
    enc = provider.encoding_for(ds)
    assert enc["CloudMask"]["chunks"] == (1, ROWS, COLS)
    assert enc["time"]["chunks"] == (provider.index_chunk,)


def test_chunks_are_compressed_with_zstd_level_one(local_config, tmp_path, shaped):
    provider = JpssViirsJrrCloudMaskProvider(config=local_config)
    ds = provider.process_granule(write_mask(tmp_path))
    codec = provider.encoding_for(ds)["CloudMask"]["compressors"]
    assert (codec.cname, codec.clevel) == ("zstd", 1)
