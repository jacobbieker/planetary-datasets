"""MTBS burned-area boundaries into the shared fire layout."""

from __future__ import annotations

import datetime as dt
import zipfile

import geopandas as gpd
import numpy as np
from shapely.geometry import box

from planetary_datasets.fire import schema, store
from planetary_datasets.providers.fire import mtbs

NOW = dt.datetime(2026, 12, 14)


def release_zip(tmp_path, rows):
    gdf = gpd.GeoDataFrame(
        {
            "event_id": [r[0] for r in rows],
            "irwinid": [r[1] for r in rows],
            "incid_name": "HELLS HOLLOW",
            "incid_type": "Wildfire",
            "map_id": [r[2] for r in rows],
            "asmnt_type": "Extended",
            "burnbndac": 4756,
            "ig_date": "2012-10-04",
            "pre_id": "503803120110722",
            "post_id": [r[3] for r in rows],
            "perim_id": [r[4] for r in rows],
        },
        geometry=[box(-111.5, 41.7, -111.4, 41.8)] * len(rows),
        crs=4269,
    )
    folder = tmp_path / "release"
    folder.mkdir(exist_ok=True)
    gdf.to_file(folder / "mtbs_perims_DD.shp")
    path = tmp_path / "mtbs.zip"
    with zipfile.ZipFile(path, "w") as zf:
        for member in folder.iterdir():
            zf.write(member, member.name)
    return path


def test_scene_dates_read_landsat_and_sentinel_ids():
    dates = mtbs.scene_dates(["504203519960708", "A15SVS20180330_30m", None, "junk"], NOW)
    assert dates[0] == np.datetime64("1996-07-08") and dates[1] == np.datetime64("2018-03-30")
    assert np.isnat(dates[2:]).all()


def test_releases_add_only_new_versions(local_config, tmp_path):
    repo = store.repo("perimeters", "mtbs", local_config)
    first = release_zip(
        tmp_path,
        [
            ("UT4176411148820121004", None, 414, "803803120130609", "703803120121020"),
            ("WA4796812059020120908", "{abc-1}", 441, "804502720130813", None),
        ],
    )
    assert mtbs.copy_file(first, repo, NOW) == 2
    # A later release remaps the first fire (new map and scene) and keeps the second.
    second = release_zip(
        tmp_path,
        [
            ("UT4176411148820121004", None, 999, "803803120140609", None),
            ("WA4796812059020120908", "{abc-1}", 441, "804502720130813", None),
        ],
    )
    assert mtbs.copy_file(second, repo, NOW) == 1
    ds = store.open_layer(repo)
    assert list(ds["fire_id"].values) == [
        "UT4176411148820121004",
        "ABC-1",
        "UT4176411148820121004",
    ]
    # Drawn on the perimeter scene where there is one, else on the post-fire scene.
    assert list(ds["time"].values) == [
        np.datetime64("2012-10-20", "ns"),
        np.datetime64("2013-08-13", "ns"),
        np.datetime64("2014-06-09", "ns"),
    ]
    assert (ds["time_start"].values == np.datetime64("2012-10-04", "ns")).all()
    assert (ds["kind"].values == schema.PERIMETER_KINDS["final"]).all()
    assert np.allclose(ds["area_km2_reported"].values, 4756 * 0.0040468564224)
