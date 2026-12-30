"""The Edinburgh morphology heights writer and production driver, on synthetic local data."""

from __future__ import annotations

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import box

from planetary_datasets.common.vector_archive import AlreadyArchived
from planetary_datasets.config import Config
from planetary_datasets.providers.virtualized import uk_city_morphology as ucm
from planetary_datasets.providers.virtualized import uk_city_morphology_run as run


def _tif(path, array):
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=array.shape[0],
        width=array.shape[1],
        count=1,
        dtype="float32",
        crs="EPSG:27700",
        transform=from_origin(325000.0, 675000.0, 1.0, 1.0),
        nodata=-9999.0,
    ) as dst:
        dst.write(array.astype("float32"), 1)


def _tiles(tmp_path, phase, rise):
    dtm = np.full((20, 20), 50.0)
    dsm = dtm.copy()
    dsm[4:8, 4:8] = 50.0 + rise
    _tif(tmp_path / f"dsm{phase}.tif", dsm)
    _tif(tmp_path / f"dtm{phase}.tif", dtm)
    return pd.DataFrame(
        {
            "phase": phase,
            "product": ["dsm", "dtm"],
            "tile": "NT27SE",
            "uri": [str(tmp_path / f"dsm{phase}.tif"), str(tmp_path / f"dtm{phase}.tif")],
            "xmin": 325000.0,
            "ymin": 670000.0,
            "xmax": 330000.0,
            "ymax": 675000.0,
            "size_bytes": 1,
            "resolution_m": 1.0,
        }
    )


def _gdf():
    boxes = [box(325004, 674992, 325008, 674996), box(325012, 674982, 325016, 674986)]
    gdf = gpd.GeoDataFrame({"ID": ["a", "b"]}, geometry=boxes, crs="EPSG:27700")
    gdf["FEATCODE"] = 15014
    return gdf


def _heights():
    return pd.DataFrame(
        {
            "ID": ["a", "b"],
            "phase": np.array([5, 0], dtype="int8"),
            "height_pctl_m": [10.0, np.nan],
            "height_median_m": [10.0, np.nan],
            "height_max_m": [10.0, np.nan],
            "n_pixels": [16, 0],
            "n_negative_pixels": [0, 0],
        }
    )


def test_write_heights_round_trip_never_overwrites_and_rejects_bad_tables(tmp_path):
    """Heights read back equal (NaN included); a second write, duplicates and gaps are refused."""
    config = Config(icechunk_local_path=tmp_path / "bucket")
    path = ucm.write_heights(_heights(), "h.parquet", config)
    assert path.endswith("h.parquet")
    ucm.readback_heights(_heights(), "h.parquet", config)
    with pytest.raises(AlreadyArchived):
        ucm.write_heights(_heights(), "h.parquet", config)
    dup = pd.concat([_heights(), _heights()])
    with pytest.raises(ucm.DuplicateIds):
        ucm.write_heights(dup, "d.parquet", config)
    with pytest.raises(ValueError, match="lack columns"):
        ucm.write_heights(_heights().drop(columns="phase"), "m.parquet", config)
    changed = _heights()
    changed.loc[0, "height_pctl_m"] = 11.0
    with pytest.raises(AssertionError, match="height_pctl_m"):
        ucm.readback_heights(changed, "h.parquet", config)


def test_compute_heights_newest_phase_wins_and_caches(tmp_path):
    """A building measured by the newest phase is not re-read from an older one."""
    tiles = pd.concat([_tiles(tmp_path, 3, 4.0), _tiles(tmp_path, 5, 10.0)], ignore_index=True)
    gdf = _gdf().iloc[:1].reset_index(drop=True)
    heights, skipped = run.compute_heights(gdf, tiles, str(tmp_path))
    assert skipped == [] and heights["phase"].tolist() == [5]
    assert heights["height_pctl_m"].tolist() == [10.0]
    again, _ = run.compute_heights(gdf, tiles, str(tmp_path))
    pd.testing.assert_frame_equal(heights, again)
    assert (tmp_path / "heights_phase5.parquet").exists()
    assert not (tmp_path / "heights_phase3.parquet").exists()


def test_compute_heights_falls_back_to_older_phase_and_reports_skips(tmp_path):
    """Buildings outside the newest tiles use an older phase; misaligned tiles are listed."""
    old = _tiles(tmp_path, 3, 4.0)
    new = _tiles(tmp_path, 5, 10.0)
    new["tile"] = "NT27NE"
    new[["xmin", "xmax", "ymin", "ymax"]] = [[335000.0, 340000.0, 675000.0, 680000.0]] * 2
    heights, skipped = run.compute_heights(_gdf(), pd.concat([old, new]), str(tmp_path))
    assert skipped == [] and set(heights["phase"]) == {3}
    assert heights["height_pctl_m"].tolist() == [4.0, 0.0]


def test_run_end_to_end_is_idempotent_and_refuses_second_heights(tmp_path, monkeypatch):
    """The driver writes footprints, tiles and heights, and a re-run only fails on heights."""
    import icechunk

    config = Config(icechunk_local_path=tmp_path / "bucket")
    tiles = _tiles(tmp_path, 5, 10.0)
    storage = icechunk.local_filesystem_storage(str(tmp_path / "idx"))
    repo = icechunk.Repository.create(storage)
    monkeypatch.setattr(ucm, "download_area", lambda area, directory: "unused.zip")
    monkeypatch.setattr(ucm, "footprints", lambda path: _gdf())
    monkeypatch.setattr(ucm, "list_tiles", lambda fs=None: tiles)
    monkeypatch.setattr(Config, "icechunk_repo", lambda self, prefix: repo)
    scratch = str(tmp_path / "scratch")
    counts = run.run(scratch, config=config)
    assert counts["buildings"] == 2 and counts["tiles_added"] == 2
    assert counts["heights_written"] == 2 and counts["buildings_with_height"] == 2
    assert counts["skipped_tiles"] == []
    with pytest.raises(AlreadyArchived):
        run.run(scratch, config=config)
    assert ucm.stored_uris(repo) == set(tiles["uri"])
