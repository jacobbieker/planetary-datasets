from __future__ import annotations

import datetime

import numpy as np
import pandas as pd
import pystac
import pytest
import rasterio
from pyproj import Transformer
from rasterio.transform import from_origin

from planetary_datasets.providers.geo import sentinel2_stac as mod

X0, Y0, SIZE, PIXEL = 648000.0, 5322000.0, 40, 10.0
EPSG = 32632
PROJ = "https://stac-extensions.github.io/projection/v1.1.0/schema.json"


def _bbox():
    to_lonlat = Transformer.from_crs(EPSG, 4326, always_xy=True)
    west, north = to_lonlat.transform(X0 + 50, Y0 - 50)
    east, south = to_lonlat.transform(X0 + 350, Y0 - 350)
    return (west, south, east, north)


def _write(path, data, epsg=EPSG, origin=(X0, Y0)):
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=SIZE,
        width=SIZE,
        count=1,
        dtype=data.dtype,
        crs=f"EPSG:{epsg}",
        transform=from_origin(origin[0], origin[1], PIXEL, PIXEL),
        nodata=0,
    ) as dst:
        dst.write(data, 1)


def _item(tmp_path, name, when, red_value, offset=-0.1, epsg=EPSG, baseline="05.10"):
    red = np.full((SIZE, SIZE), red_value, "uint16")
    red[10, 10] = 0
    origin = (X0, Y0)
    if epsg != EPSG:
        origin = Transformer.from_crs(EPSG, epsg, always_xy=True).transform(X0, Y0)
    _write(tmp_path / f"{name}_red.tif", red, epsg, origin)
    _write(tmp_path / f"{name}_scl.tif", np.full((SIZE, SIZE), 4, "uint8"), epsg, origin)
    item = pystac.Item(
        id=name,
        geometry=None,
        bbox=None,
        datetime=when,
        properties={
            "proj:epsg": epsg,
            "eo:cloud_cover": 12.5,
            "s2:processing_baseline": baseline,
        },
        stac_extensions=[PROJ],
    )
    spatial = {
        "proj:shape": [SIZE, SIZE],
        "proj:transform": [PIXEL, 0, origin[0], 0, -PIXEL, origin[1], 0, 0, 1],
    }
    for asset, dtype, extra in (
        ("red", "uint16", {"scale": 0.0001, "offset": offset}),
        ("scl", "uint8", {}),
    ):
        item.add_asset(
            asset,
            pystac.Asset(
                href=str(tmp_path / f"{name}_{asset}.tif"),
                media_type=pystac.MediaType.COG,
                extra_fields={
                    **spatial,
                    "raster:bands": [{"nodata": 0, "data_type": dtype, **extra}],
                },
            ),
        )
    return item


class FakeCatalog:
    def __init__(self, items, failures=0):
        self.items = items
        self.failures = failures
        self.calls = []

    def search(self, **kwargs):
        self.calls.append(kwargs)
        if self.failures:
            self.failures -= 1
            raise ConnectionError("catalogue overloaded")
        items = self.items

        class Result:
            def items(self):
                return iter(items)

        return Result()


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr(mod.with_retries.__globals__["time"], "sleep", lambda s: None)


@pytest.fixture
def catalog(tmp_path):
    when = datetime.datetime(2024, 6, 19, 10, 27, tzinfo=datetime.timezone.utc)
    later = when + datetime.timedelta(days=3)
    return FakeCatalog(
        [_item(tmp_path, "later", later, 3000), _item(tmp_path, "first", when, 2000)]
    )


def test_nodata_is_masked_by_default_and_integers_are_kept_on_request(catalog):
    masked = mod.load_sentinel2(
        _bbox(), "2024-06-15", "2024-06-25", ["B04", "SCL"], catalog=catalog
    )
    assert masked.red.dtype == np.float32 and masked.scl.dtype == np.float32
    assert bool(np.isnan(masked.red.values).any()) and not (masked.red.values == 0).any()
    assert set(np.unique(masked.red.values[~np.isnan(masked.red.values)])) == {2000.0, 3000.0}
    assert (masked.scl.values == 4).all()
    assert masked.attrs["nodata_masked"] is True
    raw = mod.load_sentinel2(
        _bbox(), "2024-06-15", "2024-06-25", ["B04"], mask_nodata=False, catalog=catalog
    )
    assert raw.red.dtype == np.uint16 and (raw.red.values == 0).any()
    assert raw.red.attrs["nodata"] == 0 and raw.attrs["nodata_masked"] is False


def test_slices_follow_scene_order_with_a_stac_item_coordinate_and_licence(catalog):
    ds = mod.load_sentinel2(_bbox(), "2024-06-15", "2024-06-25", ["red"], catalog=catalog)
    assert list(ds.stac_item.values) == ["first", "later"] == ds.attrs["stac_items"]
    assert list(ds.time.values) == sorted(ds.time.values)
    assert ds.sizes["x"] > 20 and ds.sizes["y"] > 20
    assert "1159/2013" in ds.attrs["license"]
    assert "Contains modified Copernicus Sentinel data 2024" in ds.attrs["attribution"]
    assert ds.attrs["level"] == "L2A" and ds.attrs["reflectance"] is False


def test_reflectance_applies_the_catalogued_offset_and_masks_nodata(catalog):
    ds = mod.load_sentinel2(
        _bbox(), "2024-06-15", "2024-06-25", ["red"], reflectance=True, catalog=catalog
    )
    assert ds.red.dtype == np.float32
    assert np.allclose(ds.red.isel(time=0, y=20, x=20), 2000 * 1e-4 - 0.1)
    assert np.allclose(ds.red.isel(time=1, y=20, x=20), 3000 * 1e-4 - 0.1)
    assert ds.red.attrs["units"] == "1" and ds.attrs["reflectance"] is True
    assert bool(np.isnan(ds.red.values).any())


def test_search_passes_the_box_interval_and_cloud_limit(catalog):
    mod.load_sentinel2(_bbox(), "2024-06-15", "2024-06-25", ["red"], max_cloud=30, catalog=catalog)
    call = catalog.calls[0]
    assert call["collections"] == ["sentinel-2-l2a"]
    assert call["bbox"] == list(_bbox())
    assert call["datetime"] == "2024-06-15T00:00:00Z/2024-06-25T23:59:59Z"
    assert call["query"] == {"eo:cloud_cover": {"lt": 30.0}}


def test_the_search_is_retried_then_fails_loudly(tmp_path):
    flaky = FakeCatalog([], failures=mod.ATTEMPTS - 1)
    with pytest.raises(LookupError):
        mod.load_sentinel2(_bbox(), "2024-06-15", "2024-06-25", ["red"], catalog=flaky)
    assert len(flaky.calls) == mod.ATTEMPTS
    dead = FakeCatalog([], failures=mod.ATTEMPTS + 5)
    with pytest.raises(ConnectionError):
        mod.search_items(_bbox(), "2024-06-15", "2024-06-25", catalog=dead)
    assert len(dead.calls) == mod.ATTEMPTS


def test_no_matching_scene_is_an_error_not_an_empty_dataset():
    with pytest.raises(LookupError, match="no Sentinel-2"):
        mod.load_sentinel2(_bbox(), "2024-06-15", "2024-06-25", ["red"], catalog=FakeCatalog([]))


def test_band_names_accept_sentinel_names_and_reject_unknown_ones():
    assert mod.band_names(["B04", "b8a", "red", "SCL", "B04"]) == ["red", "nir08", "scl"]
    with pytest.raises(ValueError):
        mod.band_names(["B13"])
    with pytest.raises(ValueError):
        mod.band_names([])


def test_level_1c_is_refused_with_the_reason():
    with pytest.raises(NotImplementedError, match="requester-pays"):
        mod.load_sentinel2(_bbox(), "2024-06-15", "2024-06-25", ["red"], level="L1C")


def test_a_non_network_error_is_raised_at_once_not_retried():
    class Broken:
        calls = 0

        def search(self, **kwargs):
            Broken.calls += 1
            raise ValueError("bad request")

    with pytest.raises(ValueError, match="bad request"):
        mod.search_items(_bbox(), "2024-06-15", "2024-06-25", catalog=Broken())
    assert Broken.calls == 1


def _centre(ds):
    return ds.red.isel(y=ds.sizes["y"] // 2, x=ds.sizes["x"] // 2)


def test_scenes_sharing_a_timestamp_each_keep_their_own_scale_and_offset(tmp_path):
    when = datetime.datetime(2024, 6, 19, 10, 27, tzinfo=datetime.timezone.utc)
    items = [
        _item(tmp_path, "zz", when, 2000, offset=-0.1),
        _item(tmp_path, "aa", when, 3000, offset=0.0, baseline="03.00"),
        _item(tmp_path, "mm", when, 4000, offset=-0.1),
    ]
    ds = mod.load_sentinel2(
        _bbox(), "2024-06-19", "2024-06-19", ["red"], reflectance=True, catalog=FakeCatalog(items)
    )
    assert list(ds.stac_item.values) == ["aa", "mm", "zz"]
    assert len(set(ds.time.values)) == 1 and ds.sizes["time"] == 3
    assert np.allclose(_centre(ds).values, [3000 * 1e-4, 4000 * 1e-4 - 0.1, 2000 * 1e-4 - 0.1])


def test_scenes_in_different_utm_zones_land_on_one_grid(tmp_path):
    when = datetime.datetime(2024, 6, 19, 10, 27, tzinfo=datetime.timezone.utc)
    items = [
        _item(tmp_path, "a", when, 2000, epsg=EPSG),
        _item(tmp_path, "b", when + datetime.timedelta(minutes=1), 3000, epsg=32633),
        _item(tmp_path, "c", when + datetime.timedelta(minutes=2), 4000, epsg=EPSG),
    ]
    ds = mod.load_sentinel2(
        _bbox(), "2024-06-19", "2024-06-19", ["red"], reflectance=True, catalog=FakeCatalog(items)
    )
    assert ds.sizes["time"] == 3 and ds.spatial_ref.attrs  # one common CRS
    assert np.allclose(
        _centre(ds).values, [2000 * 1e-4 - 0.1, 3000 * 1e-4 - 0.1, 4000 * 1e-4 - 0.1]
    )


def test_lazy_reflectance_matches_eager_and_leaves_global_gdal_config_alone(catalog, monkeypatch):
    import odc.stac
    from rasterio._env import get_gdal_config

    def forbidden(**kwargs):
        raise AssertionError("no process-wide GDAL configuration may be set")

    monkeypatch.setattr(odc.stac, "configure_rio", forbidden)
    keys = ("AWS_NO_SIGN_REQUEST", "GDAL_HTTP_MAX_RETRY", "CPL_VSIL_CURL_ALLOWED_EXTENSIONS")
    before = {key: get_gdal_config(key) for key in keys}
    args = (_bbox(), "2024-06-15", "2024-06-25", ["red"])
    lazy = mod.load_sentinel2(*args, reflectance=True, lazy=True, catalog=catalog)
    assert lazy.red.chunks is not None
    eager = mod.load_sentinel2(*args, reflectance=True, catalog=catalog)
    with mod.gdal_env():
        computed = lazy.red.values
    assert np.allclose(computed, eager.red.values, equal_nan=True)
    assert {key: get_gdal_config(key) for key in keys} == before
    assert not get_gdal_config("AWS_NO_SIGN_REQUEST")


def test_s3_hrefs_are_turned_into_public_https_urls(tmp_path):
    when = datetime.datetime(2024, 6, 19, tzinfo=datetime.timezone.utc)
    item = _item(tmp_path, "x", when, 2000)
    item.assets["red"].href = "s3://sentinel-cogs/sentinel-s2-l2a-cogs/32/U/PU/B04.tif"
    kept = str(item.assets["scl"].href)
    (out,) = mod._https_hrefs([item])
    assert out.assets["red"].href == (
        "https://sentinel-cogs.s3.us-west-2.amazonaws.com/sentinel-s2-l2a-cogs/32/U/PU/B04.tif"
    )
    assert out.assets["scl"].href == kept


def test_an_eager_result_over_the_size_limit_is_refused(catalog):
    with pytest.raises(ValueError, match="lazy=True"):
        mod.load_sentinel2(
            _bbox(), "2024-06-15", "2024-06-25", ["red"], max_bytes=1000, catalog=catalog
        )
    assert mod.load_sentinel2(
        _bbox(), "2024-06-15", "2024-06-25", ["red"], max_bytes=1000, lazy=True, catalog=catalog
    )


def test_time_ranges_are_utc_and_a_date_only_end_includes_the_day():
    assert mod._interval("2024-06-19", "2024-06-19") == "2024-06-19T00:00:00Z/2024-06-19T23:59:59Z"
    aware = pd.Timestamp("2024-06-19 12:00", tz="Europe/Berlin")
    assert mod._interval(aware, aware) == "2024-06-19T10:00:00Z/2024-06-19T10:00:00Z"
    assert mod._interval(pd.Timestamp("2024-06-19 03:00"), "2024-06-20T06:30:00") == (
        "2024-06-19T03:00:00Z/2024-06-20T06:30:00Z"
    )
