from __future__ import annotations

import numpy as np
import pandas as pd
import rasterio
from helpers import read_store
from rasterio.transform import Affine

from planetary_datasets.providers import modis_snow as mod
from planetary_datasets.providers.modis_snow import CellAccumulator, ModisSnowProvider

PIXEL = 463.3127165279165
EQUATOR_TRANSFORM = Affine(PIXEL, 0, 0.0, 0, -PIXEL, 0.0)


def _tile(path, values, transform=EQUATOR_TRANSFORM):
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=values.shape[0],
        width=values.shape[1],
        count=1,
        dtype="uint8",
        transform=transform,
    ) as dst:
        dst.write(values, 1)


def test_cell_reduction_counts_classes():
    values = np.full((24, 24), 239, np.uint8)
    values[:12, :12] = [[0, 50, 100, 250] * 3] * 12
    acc = CellAccumulator()
    acc.add_tile(values, EQUATOR_TRANSFORM)
    out = acc.finalize()
    assert out["land_pixel_count"].sum() == 144
    assert acc.clear.sum() == 108
    assert acc.snow.sum() == 72
    assert acc.cloud.sum() == 36
    cell = np.unravel_index(np.argmax(out["land_pixel_count"]), out["land_pixel_count"].shape)
    assert out["land_pixel_count"][cell] > 0
    assert out["snow_cover_fraction"][cell] == round(100 * 2 / 3)
    assert out["mean_ndsi"][cell] == 50
    assert out["clear_fraction"][cell] == 75
    assert out["cloud_fraction"][cell] == 25
    assert (out["snow_cover_fraction"][out["land_pixel_count"] == 0] == 255).all()


def test_ocean_and_fill_are_not_land():
    acc = CellAccumulator()
    acc.add_tile(np.full((8, 8), 239, np.uint8), EQUATOR_TRANSFORM)
    acc.add_tile(np.full((8, 8), 255, np.uint8), EQUATOR_TRANSFORM)
    assert not acc.touched and acc.land.sum() == 0


def test_cell_geometry_north_of_equator():
    transform = Affine(PIXEL, 0, 0.0, 0, -PIXEL, 1111950.52)
    acc = CellAccumulator()
    acc.add_tile(np.full((4, 4), 100, np.uint8), transform)
    rows, cols = np.nonzero(acc.land)
    lat = -90 + (rows + 0.5) * mod.CELL_DEGREES
    lon = -180 + (cols + 0.5) * mod.CELL_DEGREES
    assert lat.min() > 9.9 and lat.max() < 10.01
    assert lon.min() > 0 and lon.max() < 0.1


def test_run_partition_roundtrip(local_config, tmp_path, monkeypatch):
    src = tmp_path / "src"
    src.mkdir()
    day = pd.Timestamp("2026-12-02")
    values = np.full((24, 24), 100, np.uint8)
    values[:, 12:] = 250
    _tile(src / "terra.tif", values)
    monkeypatch.setattr(mod, "list_tiles", lambda d: [("terra", 18, 4, "terra.tif")])

    def fake_download(url, dest, tokens):
        dest.write_bytes((src / url).read_bytes())
        return dest

    monkeypatch.setattr(mod, "_download", fake_download)
    provider = ModisSnowProvider()
    assert provider.run_partition(day)
    assert not provider.run_partition(day)
    ds = read_store(provider)
    assert ds.snow_cover_fraction.dims == ("time", "platform", "latitude", "longitude")
    assert list(ds.platform.values) == ["terra", "aqua"]
    assert int(ds.land_pixel_count.sel(platform="terra").sum()) == 24 * 24
    assert int(ds.land_pixel_count.sel(platform="aqua").sum()) == 0
    assert "NASA" in ds.attrs["license"]
    assert ds.snow_cover_fraction.sel(platform="aqua").max() == 255


def test_sas_token_refreshes_near_expiry(monkeypatch):
    calls = []

    class Resp:
        def raise_for_status(self):
            pass

        def json(self):
            calls.append(1)
            expiry = pd.Timestamp.now(tz="UTC") + pd.Timedelta(minutes=5)
            return {"token": f"t{len(calls)}", "msft:expiry": expiry.isoformat()}

    monkeypatch.setattr(mod.requests, "get", lambda *a, **k: Resp())
    cache = mod.SasTokenCache()
    assert cache.get() == "t1"
    assert cache.get() == "t2"
