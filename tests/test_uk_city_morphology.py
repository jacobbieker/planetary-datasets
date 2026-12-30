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


NODATA = -9999.0


def _write_tif(path, array, west=325000.0, north=675000.0, nodata=NODATA, epsg=27700, res=1.0):
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=array.shape[0],
        width=array.shape[1],
        count=1,
        dtype="float32",
        crs=f"EPSG:{epsg}",
        transform=from_origin(west, north, res, res),
        nodata=nodata,
    ) as dst:
        dst.write(array.astype("float32"), 1)


def _tiles(tmp_path, dsm="dsm.tif", dtm="dtm.tif", tile="NT27SE", xmin=325000.0):
    return pd.DataFrame(
        {
            "phase": 5,
            "product": ["dsm", "dtm"],
            "tile": tile,
            "uri": [str(tmp_path / dsm), str(tmp_path / dtm)],
            "xmin": xmin,
            "ymin": 670000.0,
            "xmax": xmin + 5000.0,
            "ymax": 675000.0,
        }
    )


def _gdf(boxes, ids=None):
    return gpd.GeoDataFrame(
        {"ID": ids or [str(i) for i in range(len(boxes))]}, geometry=boxes, crs="EPSG:27700"
    )


def _flat(tmp_path, building=None, nodata=NODATA, dsm_extra=None):
    dtm = np.full((20, 20), 50.0)
    dsm = dtm.copy()
    dsm[4:8, 4:8] = 60.0
    if building is not None:
        building(dsm)
    _write_tif(tmp_path / "dsm.tif", dsm, nodata=nodata)
    _write_tif(tmp_path / "dtm.tif", dtm, nodata=nodata)


def test_building_heights_nodata_and_statistics(tmp_path):
    """A 10 m block reads as 10 m; the file's nodata pixel and an empty pair are ignored."""
    _flat(tmp_path, lambda dsm: dsm.__setitem__((5, 5), NODATA))
    gdf = _gdf([box(325004, 674992, 325008, 674996), box(325012, 674980, 325014, 674982)])
    out = ucm.building_heights(gdf, _tiles(tmp_path))
    assert out["ID"].tolist() == ["0", "1"]
    assert out.loc[0, "height_max_m"] == 10.0 and out.loc[0, "n_pixels"] == 15
    assert out.loc[0, "height_median_m"] == 10.0 and out.loc[0, "height_pctl_m"] == 10.0
    assert out.loc[1, "height_max_m"] == 0.0 and out.loc[1, "n_negative_pixels"] == 0
    with pytest.raises(ValueError):
        ucm.building_heights(gdf, pd.concat([_tiles(tmp_path), _tiles(tmp_path).assign(phase=4)]))


def test_building_heights_other_nodata_and_nan(tmp_path):
    """The raster's own nodata value (-32768) and NaN pixels are ignored, not the constant."""
    _flat(tmp_path, lambda dsm: dsm.__setitem__((5, 5), -32768.0), nodata=-32768.0)
    gdf = _gdf([box(325004, 674992, 325008, 674996)])
    out = ucm.building_heights(gdf, _tiles(tmp_path))
    assert out.loc[0, "n_pixels"] == 15 and out.loc[0, "height_max_m"] == 10.0
    _flat(tmp_path, lambda dsm: dsm.__setitem__((6, 6), np.nan), nodata=None)
    out = ucm.building_heights(gdf, _tiles(tmp_path))
    assert out.loc[0, "n_pixels"] == 15
    _flat(tmp_path, lambda dsm: dsm.__setitem__((6, 6), -9999.0), nodata=-32768.0)
    out = ucm.building_heights(gdf, _tiles(tmp_path))
    assert out.loc[0, "n_pixels"] == 16 and out.loc[0, "n_negative_pixels"] == 1


def test_building_heights_clips_negative_and_keeps_count(tmp_path):
    """Negative DSM - DTM is counted and clipped to 0 in the statistics."""
    _flat(tmp_path, lambda dsm: dsm.__setitem__((slice(4, 8), slice(4, 8)), 48.0))
    out = ucm.building_heights(_gdf([box(325004, 674992, 325008, 674996)]), _tiles(tmp_path))
    assert out.loc[0, "n_negative_pixels"] == 16 and out.loc[0, "height_max_m"] == 0.0


def test_building_heights_percentile_and_median(tmp_path):
    """Percentile and median come from the clipped values of the pixels inside."""

    def ramp(dsm):
        dsm[4:8, 4:8] = 50.0 + np.arange(16).reshape(4, 4)

    _flat(tmp_path, ramp)
    gdf = _gdf([box(325004, 674992, 325008, 674996)])
    out = ucm.building_heights(gdf, _tiles(tmp_path), percentile=100.0)
    assert out.loc[0, "height_pctl_m"] == 15.0 and out.loc[0, "height_median_m"] == 7.5


def test_building_heights_edge_crossing_empty_and_sub_pixel(tmp_path):
    """A footprint over the raster edge uses the part inside; tiny ones use touched pixels."""
    _flat(tmp_path)
    gdf = _gdf(
        [
            box(325016, 674990, 325024, 674996),
            box(325004.2, 674992.2, 325004.4, 674992.4),
            box(325100, 674000, 325101, 674001),
        ]
    )
    out = ucm.building_heights(gdf, _tiles(tmp_path))
    assert out.loc[0, "n_pixels"] == 24 and out.loc[0, "height_max_m"] == 0.0
    assert out.loc[1, "n_pixels"] == 1 and out.loc[1, "height_max_m"] == 10.0
    assert out.loc[2, "n_pixels"] == 0 and np.isnan(out.loc[2, "height_pctl_m"])


def test_building_heights_skips_misaligned_tiles(tmp_path):
    """A DTM with another grid or CRS is skipped with NaN heights and listed."""
    _flat(tmp_path)
    _write_tif(tmp_path / "dtm.tif", np.zeros((20, 20)), west=325001.0)
    gdf = _gdf([box(325004, 674992, 325008, 674996)])
    out = ucm.building_heights(gdf, _tiles(tmp_path))
    assert np.isnan(out.loc[0, "height_pctl_m"]) and out.attrs["skipped_tiles"] == ["NT27SE"]
    _write_tif(tmp_path / "dtm.tif", np.zeros((20, 20)), epsg=3857)
    out = ucm.building_heights(gdf, _tiles(tmp_path))
    assert out.attrs["skipped_tiles"] == ["NT27SE"]
    with pytest.raises(ValueError):
        ucm.building_heights(gdf.set_crs(4326, allow_override=True), _tiles(tmp_path))


def test_dataset_refuses_to_truncate_strings():
    """A URI longer than its column raises instead of being cut."""
    frame = ucm.list_tiles(fs=_fs()).iloc[:1].copy()
    frame["uri"] = "s3://" + "x" * 200
    with pytest.raises(ValueError, match="uri longer"):
        ucm._dataset(frame)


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


def test_write_footprints_round_trip_and_never_overwrites(tmp_path):
    """The archive reads back with its GeoParquet metadata and a second write is refused."""
    import geopandas as gpd
    import pyarrow as pa

    from planetary_datasets.common.vector_archive import AlreadyArchived, read_archive
    from planetary_datasets.config import Config

    config = Config(icechunk_local_path=tmp_path / "bucket")
    gdf = _gdf([box(0, 0, 1, 1), box(2, 2, 3, 3)], ids=["a", "b"])
    gdf["FEATCODE"] = 15014
    path = ucm.write_footprints(gdf, "b.parquet", config)
    table, attrs = read_archive(ucm.FOOTPRINT_PREFIX, "b.parquet", config)
    assert isinstance(table, pa.Table) and table.num_rows == 2 and b"geo" in table.schema.metadata
    assert attrs["license"].startswith("OS OpenData") and path.endswith("b.parquet")
    back = gpd.GeoDataFrame.from_arrow(table)
    assert back.crs.to_epsg() == 27700 and back["ID"].tolist() == ["a", "b"]
    with pytest.raises(AlreadyArchived):
        ucm.write_footprints(gdf, "b.parquet", config)


class _Response:
    def __init__(self, payload=None, content=b""):
        self.payload, self.content = payload, content

    def raise_for_status(self):
        """No error."""

    def json(self):
        """The listing."""
        return self.payload

    def iter_content(self, size):
        """The body in one block."""
        yield self.content

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _listing(content, md5=None, name="../x/opmplc_essh_nt.zip"):
    import hashlib

    return [
        {
            "area": "NT",
            "format": "ESRI Shapefile",
            "fileName": name,
            "url": "https://example.invalid/nt.zip",
            "md5": md5 or hashlib.md5(content).hexdigest(),
        }
    ]


def test_download_area_reuse_mismatch_and_schema(tmp_path, monkeypatch):
    """A matching file is reused, a bad md5 removes the part file, a bad listing raises."""
    import requests

    body = b"zipbytes"
    calls = []

    def fake_get(url, **kwargs):
        calls.append(url)
        if "downloads?" in url or url == ucm.OS_DOWNLOAD_URL:
            return _Response(listing[0])
        return _Response(content=body)

    listing = [_listing(body)]
    monkeypatch.setattr(requests, "get", fake_get)
    path = ucm.download_area("NT", str(tmp_path))
    assert (
        path == str(tmp_path / "opmplc_essh_nt.zip")
        and (tmp_path / "opmplc_essh_nt.zip").read_bytes() == body
    )
    n = len(calls)
    assert ucm.download_area("NT", str(tmp_path)) == path and len(calls) == n + 1
    (tmp_path / "opmplc_essh_nt.zip").unlink()
    listing[0] = _listing(body, md5="0" * 32)
    with pytest.raises(OSError, match="md5"):
        ucm.download_area("NT", str(tmp_path))
    assert not list(tmp_path.iterdir())
    listing[0] = [{"area": "NT"}]
    with pytest.raises(ValueError, match="unexpected"):
        ucm.download_area("NT", str(tmp_path))
    listing[0] = _listing(body)
    with pytest.raises(ValueError, match="no OS OpenMap"):
        ucm.download_area("ZZ", str(tmp_path))
