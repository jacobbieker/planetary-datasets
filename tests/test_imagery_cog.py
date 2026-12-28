"""Shared imagery helpers: boxes, paths, index reading and window merging, offline."""

from __future__ import annotations

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import rasterio
from rasterio.transform import from_origin

from planetary_datasets.providers.imagery import _cog


def tile(path, west, value):
    with rasterio.open(
        path, "w", driver="GTiff", width=10, height=10, count=1, dtype="int16", crs="EPSG:32630",
        transform=from_origin(west, 5700100.0, 10.0, 10.0), nodata=-1,
    ) as dst:  # fmt: skip
        dst.write(np.full((1, 10, 10), value, dtype="int16"))


def test_check_bbox_and_gdal_path():
    _cog.check_bbox((0.0, 0.0, 1.0, 1.0))
    with pytest.raises(ValueError, match="west, south, east, north"):
        _cog.check_bbox((1.0, 0.0, 0.0, 1.0))
    assert _cog.gdal_path("https://x/a.tif") == "/vsicurl/https://x/a.tif"
    assert _cog.gdal_path("/tmp/a.tif") == "/tmp/a.tif"


def test_query_bounds_densifies_the_edges():
    box = (-8.0, 49.0, 2.0, 61.0)
    left, bottom, right, top = _cog.query_bounds(box, "EPSG:27700")
    corners_only = rasterio.warp.transform_bounds("EPSG:4326", "EPSG:27700", *box, densify_pts=0)
    sizes = [
        (right - left, top - bottom),
        (corners_only[2] - corners_only[0], corners_only[3] - corners_only[1]),
    ]
    assert sizes[0][0] >= sizes[1][0] and sizes[0][1] >= sizes[1][1]
    assert sizes[0] != sizes[1]


def test_read_index_local_columns(tmp_path):
    path = tmp_path / "i.parquet"
    pq.write_table(pa.table({"a": [1, 2], "b": ["x", "y"]}), path)
    assert _cog.read_index(path, ["b"]).column_names == ["b"]


def test_read_window_merges_files_and_closes_them_when_one_fails(tmp_path):
    left, right = tmp_path / "l.tif", tmp_path / "r.tif"
    tile(left, 500000.0, 1)
    tile(right, 500100.0, 2)
    data, transform = _cog.read_window(
        [str(left), str(right)],
        (500050.0, 5700000.0, 500150.0, 5700100.0),
        nodata=-1,
        dtype="int16",
    )
    assert data.shape == (1, 10, 10) and set(np.unique(data)) == {1, 2}
    y, x = _cog.grid(transform, 10, 10)
    assert float(y[0]) > float(y[-1]) and float(x[1] - x[0]) == 10.0
    with pytest.raises(rasterio.errors.RasterioIOError):
        _cog.read_window(
            [str(left), str(tmp_path / "missing.tif")],
            (500000.0, 5700000.0, 500100.0, 5700100.0),
            nodata=-1,
            dtype="int16",
        )


def test_read_index_filters_prune_row_groups_and_rows(tmp_path, monkeypatch):
    zones = ["A"] * 3 + ["B"] * 3 + ["C"] * 3
    table = pa.table({"zone": zones, "n": list(range(9)), "x": [float(i) for i in range(9)]})
    pq.write_table(table, tmp_path / "i.parquet", row_group_size=3)
    read = []
    original = pq.ParquetFile.read_row_groups

    def spy(self, row_groups, *args, **kwargs):
        read.append(list(row_groups))
        return original(self, row_groups, *args, **kwargs)

    monkeypatch.setattr(pq.ParquetFile, "read_row_groups", spy)
    got = _cog.read_index(
        tmp_path / "i.parquet", ["x"], filters=[("zone", "in", ["B"]), ("n", ">=", 4)]
    )
    assert read == [[1]]
    assert got.column_names == ["x"] and got["x"].to_pylist() == [4.0, 5.0]
    read.clear()
    assert (
        _cog.read_index(tmp_path / "i.parquet", ["x"], filters=[("zone", "in", ["Z"])]).num_rows
        == 0
    )
    assert read == []
    assert _cog.read_index(tmp_path / "i.parquet", ["x"]).num_rows == 9
