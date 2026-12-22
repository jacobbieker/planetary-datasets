"""Offline tests for the Landsat ST store: fake STAC pages and tiny UTM GeoTIFFs."""

from __future__ import annotations

import datetime as dt

import numpy as np
import pytest
import rasterio

from helpers import read_store
from planetary_datasets.providers import landsat_st as ls

BBOX = (-0.12, 51.50, -0.08, 51.52)


def fake_tif(path, area, value):
    arr = np.full((area.height + 6, area.width + 6), value, dtype="uint16")
    with rasterio.open(
        path, "w", driver="GTiff", height=arr.shape[0], width=arr.shape[1], count=1, dtype="uint16",
        crs=f"EPSG:{area.epsg}", transform=rasterio.transform.from_origin(area.x0 - 90, area.y0 + 90, 30, 30),
    ) as f:  # fmt: skip
        f.write(arr, 1)


def test_area_is_snapped_to_30m_utm():
    a = ls.make_area("t", BBOX)
    assert a.epsg == 32630 and a.x0 % 30 == 0 and a.y0 % 30 == 0
    assert a.width > 90 and a.height > 50


def test_clear_mask_flags_cloud_shadow_dilated():
    qa = np.array([0, 1 << 3, 1 << 4, 1 << 1, 1 << 5], dtype="uint16")
    assert list(ls.clear_mask(qa)) == [True, False, False, False, True]


def test_search_picks_lwir_asset_and_follows_next():
    def item(i, key, day):
        return {
            "id": i,
            "properties": {
                "datetime": f"2023-06-{day:02d}T10:00:00Z",
                "platform": "landsat-8",
                "eo:cloud_cover": 5.0,
            },
            "assets": {
                key: {"href": f"https://x/{i}_st.tif"},
                "qa_pixel": {"href": f"https://x/{i}_qa.tif"},
            },
        }

    pages = [
        {"features": [item("b", "lwir11", 20), {"id": "c", "properties": {"datetime": "2023-06-01T00:00:00Z", "platform": "x"}, "assets": {}}],
         "links": [{"rel": "next", "href": "https://next", "body": {"page": 2}}]},
        {"features": [item("a", "lwir", 3)], "links": []},
    ]  # fmt: skip
    it = iter(pages)
    got = ls.search(BBOX, "2023-06-01", "2023-06-30", post=lambda u, b: next(it))
    assert [s.id for s in got] == ["a", "b"] and got[0].st_href.endswith("a_st.tif")


def test_run_appends_skips_known_and_scales(tmp_path, local_config):
    from planetary_datasets.config import get_config

    area = ls.make_area("t", BBOX)
    scenes = []
    for k, (day, dn) in enumerate([(3, 20000), (19, 21000), (27, 22000)]):
        fake_tif(tmp_path / f"s{k}_st.tif", area, dn)
        fake_tif(tmp_path / f"s{k}_qa.tif", area, 0)
        scenes.append(
            ls.Scene(
                f"S{k}",
                dt.datetime(2023, 6, day, 10),
                "landsat-8",
                4.0,
                str(tmp_path / f"s{k}_st.tif"),
                str(tmp_path / f"s{k}_qa.tif"),
            )
        )
    repo = get_config().icechunk_repo(ls.store_prefix("t"))
    assert ls.run(repo, area, scenes[:2], batch=1) == 2
    assert ls.run(repo, area, scenes, batch=2) == 1
    assert ls.run(repo, area, scenes) == 0
    ds = read_store(repo)
    assert ds.sizes["time"] == 3 and list(ds.scene_id.values) == ["S0", "S1", "S2"]
    k = float(ds.st.isel(time=0, y=5, x=5))
    assert k == pytest.approx(20000 * ls.SCALE + ls.OFFSET, abs=0.01)
    assert "public domain" in ds.attrs["license"].lower()
    assert int(ds.qa_pixel.max()) == 0
