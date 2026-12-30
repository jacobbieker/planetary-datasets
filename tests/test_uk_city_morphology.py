"""The UK city morphology index, footprint reader and in-place heights, on synthetic local data."""

from __future__ import annotations

import zipfile

import geopandas as gpd
import numpy as np
import pandas as pd
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import box

from planetary_datasets.providers.odim.pvol import WriterError, claim_writer
from planetary_datasets.providers.virtualized import uk_city_morphology as ucm


class FakeFs:
    """A listing of two phases of tiles, one outside the box."""

    def __init__(self, listing):
        """Hold a mapping of root to ``(name, size)`` entries."""
        self.listing = listing

    def ls(self, root, detail=True):
        """Entries under ``root``; unknown roots raise like S3."""
        if root not in self.listing:
            raise FileNotFoundError(root)
        return [{"name": f"{root}/{n}", "size": s} for n, s in self.listing[root]]


def _fs():
    base = f"{ucm.BUCKET}/lidar"
    return FakeFs(
        {
            f"{base}/phase-3/dsm/27700/gridded": [
                ("NT27SE_50CM_DSM_PHASE3.tif", 10),
                ("NT27NW_50CM_DSM_PHASE3.tif", 11),
                ("NH27SE_50CM_DSM_PHASE3.tif", 12),
                ("notes.txt", 1),
            ],
            f"{base}/phase-5/dsm/27700/gridded": [("NT27SE_50CM_DSM_PHASE5.tif", 20)],
            f"{base}/phase-5/dtm/27700/gridded": [("NT27SE_50CM_DTM_PHASE5.tif", 21)],
            f"{base}/phase-1/dsm/27700/gridded": [("NT27_1M_DSM_PHASE1.tif", 5)],
        }
    )


def test_os_grid_bounds_known_tiles():
    """Tile names decode to the bounds GDAL reports for the real files."""
    assert ucm.os_grid_bounds("NT27SE_50CM_DSM_PHASE5") == (325000, 670000, 330000, 675000)
    assert ucm.os_grid_bounds("NT27") == (320000, 670000, 330000, 680000)
    assert ucm.os_grid_bounds("SV00NW") == (0.0, 5000.0, 5000.0, 10000.0)
    assert ucm.os_grid_bounds("TA11")[0] == 510000.0
    with pytest.raises(ValueError):
        ucm.os_grid_bounds("bad")


def test_list_tiles_filters_by_box_and_sorts():
    """Only tiles meeting the box, only .tif files, sorted by phase, product and tile."""
    frame = ucm.list_tiles(fs=_fs())
    assert frame["tile"].tolist() == ["NT27", "NT27NW", "NT27SE", "NT27SE", "NT27SE"]
    assert frame["phase"].tolist() == [1, 3, 3, 5, 5]
    assert frame["resolution_m"].tolist() == [1.0, 0.5, 0.5, 0.5, 0.5]
    assert frame["uri"].iloc[0].startswith("s3://srsp-open-data/lidar/phase-1/dsm")


@pytest.fixture
def repo(tmp_path):
    """A local Icechunk repository."""
    import icechunk

    return icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "r")))


def test_append_readback_idempotent_and_ordered(repo):
    """Append, read back equal, re-append adds nothing, an older phase is refused."""
    frame = ucm.list_tiles(fs=_fs())
    late = frame[frame["phase"] == 5]
    early = frame[frame["phase"] < 5]
    assert ucm.append_tiles(repo, late, "w1") == 2
    assert ucm.append_tiles(repo, late, "w1") == 0
    with pytest.raises(ucm.OutOfOrder):
        ucm.append_tiles(repo, early, "w1")
    ucm.readback(repo, late)
    assert ucm.stored_uris(repo) == set(late["uri"])


def test_writer_claim_blocks_second_writer_and_is_released(repo):
    """A held claim stops another writer; append releases its own claim."""
    frame = ucm.list_tiles(fs=_fs())
    claim_writer(repo, "other")
    with pytest.raises(WriterError):
        ucm.append_tiles(repo, frame, "mine")
    import zarr

    from planetary_datasets.providers.odim.pvol import release_writer

    release_writer(repo, "other")
    assert ucm.append_tiles(repo, frame, "mine") == len(frame)
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert not root.attrs.get("writer")


def test_readback_detects_a_difference(repo):
    """A frame that differs from the store fails the readback."""
    frame = ucm.list_tiles(fs=_fs())
    ucm.append_tiles(repo, frame, "w")
    changed = frame.copy()
    changed.loc[0, "size_bytes"] += 1
    with pytest.raises(AssertionError, match="size_bytes"):
        ucm.readback(repo, changed)


def _write_tif(path, array, west=325000.0, north=675000.0):
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=array.shape[0],
        width=array.shape[1],
        count=1,
        dtype="float32",
        crs="EPSG:27700",
        transform=from_origin(west, north, 1.0, 1.0),
        nodata=ucm.NODATA,
    ) as dst:
        dst.write(array.astype("float32"), 1)


def test_building_heights_from_dsm_minus_dtm(tmp_path):
    """A 10 m building of 4 x 4 pixels on flat ground reads as height 10; nodata is ignored."""
    dtm = np.full((20, 20), 50.0)
    dsm = dtm.copy()
    dsm[4:8, 4:8] = 60.0
    dsm[5, 5] = ucm.NODATA
    _write_tif(tmp_path / "dsm.tif", dsm)
    _write_tif(tmp_path / "dtm.tif", dtm)
    tiles = pd.DataFrame(
        {
            "phase": 5,
            "product": ["dsm", "dtm"],
            "tile": "NT27SE",
            "uri": [str(tmp_path / "dsm.tif"), str(tmp_path / "dtm.tif")],
            "xmin": 325000.0,
            "ymin": 670000.0,
            "xmax": 330000.0,
            "ymax": 675000.0,
        }
    )
    gdf = gpd.GeoDataFrame(
        {"ID": ["a", "b"]},
        geometry=[box(325004, 674992, 325008, 674996), box(325012, 674980, 325014, 674982)],
        crs="EPSG:27700",
    )
    out = ucm.building_heights(gdf, tiles)
    assert out["ID"].tolist() == ["a", "b"]
    assert out.loc[0, "height_max_m"] == 10.0 and out.loc[0, "n_pixels"] == 15
    assert out.loc[1, "height_max_m"] == 0.0
    with pytest.raises(ValueError):
        ucm.building_heights(gdf, pd.concat([tiles, tiles.assign(phase=4)]))


def test_footprints_reads_the_building_layer_in_box(tmp_path):
    """The Building layer of an area zip is read and cut to the box."""
    src = tmp_path / "src"
    src.mkdir()
    gdf = gpd.GeoDataFrame(
        {"ID": ["in", "out"], "FEATCODE": [15014, 15014]},
        geometry=[box(320000, 670000, 320010, 670010), box(100000, 100000, 100010, 100010)],
        crs="EPSG:27700",
    )
    gdf.to_file(src / "NT_Building.shp")
    zpath = tmp_path / "nt.zip"
    with zipfile.ZipFile(zpath, "w") as z:
        for f in src.iterdir():
            z.write(f, f"data/{f.name}")
    got = ucm.footprints(str(zpath))
    assert got["ID"].tolist() == ["in"] and got.crs.to_epsg() == 27700
    with zipfile.ZipFile(tmp_path / "empty.zip", "w"):
        pass
    with pytest.raises(ValueError):
        ucm.footprints(str(tmp_path / "empty.zip"))
