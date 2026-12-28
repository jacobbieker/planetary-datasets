"""Satellogic EarthView reader: index filtering, URLs, window reads, offline."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import rasterio
import shapely
from pyproj import Transformer
from rasterio.transform import from_origin

from planetary_datasets.providers.imagery import satellogic as sat

ZONE = "EPSG:32630"
WEST, NORTH = 500000.0, 5700500.0
JSON = (
    "data/json/zone=30N/region=500000_5700500/date=2022-09-15/"
    "20220915_100014_SN20_30N_500000_5700500_metadata.json"
)


def footprint(west, north, size=384.0):
    to_wgs = Transformer.from_crs(ZONE, "EPSG:4326", always_xy=True)
    lon, lat = to_wgs.transform([west, west + size], [north - size, north])
    return shapely.box(min(lon), min(lat), max(lon), max(lat))


def write_index(path):
    rows = [
        (JSON, "30N", "2022-09-15", "500000_5700500"),
        (JSON.replace("500000_5700500", "500384_5700500"), "30N", "2022-09-15", "500384_5700500"),
        (JSON.replace("2022-09-15", "2022-11-01"), "30N", "2022-11-01", "500000_5700500"),
        (JSON.replace("30N", "31N"), "31N", "2022-09-15", "500000_5700500"),
    ]
    table = pa.table(
        {
            "json_path": [r[0] for r in rows],
            "zone": [r[1] for r in rows],
            "region": [r[3] for r in rows],
            "date": pa.array([pd.Timestamp(r[2]) for r in rows], pa.timestamp("ns")),
            "geometry": [b"unused"] * len(rows),
        }
    )
    pq.write_table(table, path, row_group_size=2)


def test_zone_and_href():
    assert sat.epsg_of_zone("04N") == "EPSG:32604" and sat.epsg_of_zone("33S") == "EPSG:32733"
    with pytest.raises(ValueError):
        sat.epsg_of_zone("99N")
    assert sat.tile_href(JSON).endswith(
        "/data/tif/zone=30N/region=500000_5700500/date=2022-09-15/"
        "20220915_100014_SN20_30N_500000_5700500_TOA.tif"
    )
    with pytest.raises(ValueError):
        sat.tile_href(JSON, "RAW")


def test_zones_for_includes_neighbours_and_hemispheres():
    assert sat.zones_for((-0.5, 51.0, 0.5, 52.0)) == ["29N", "30N", "31N", "32N"]
    assert sat.zones_for((-0.5, -1.0, 0.5, 1.0))[:2] == ["29N", "29S"]


def test_search_filters_by_box_and_dates(tmp_path):
    write_index(tmp_path / "i.parquet")
    sat._SLICES.clear()
    inside = footprint(WEST + 100, NORTH - 100, 50).bounds
    rows = sat.search(inside, "2022-09-01", "2022-09-30", index=str(tmp_path / "i.parquet"))
    assert len(rows) == 1 and rows.loc[0, "crs"] == ZONE
    both = sat.search(inside, "2022-09-01", "2022-12-31", index=str(tmp_path / "i.parquet"))
    assert len(both) == 2
    assert sat.search(inside, "2023-01-01", "2023-02-01", index=str(tmp_path / "i.parquet")).empty
    with pytest.raises(ValueError):
        sat.search((2.0, 1.0, 1.0, 2.0), "2022-09-01", "2022-09-30")


def test_repeat_search_uses_the_in_process_cache(tmp_path, monkeypatch):
    write_index(tmp_path / "i.parquet")
    sat._SLICES.clear()
    inside = footprint(WEST + 100, NORTH - 100, 50).bounds
    first = sat.search(inside, "2022-09-01", "2022-09-30", index=str(tmp_path / "i.parquet"))

    def fail(*args, **kwargs):
        raise AssertionError("index read again")

    monkeypatch.setattr(sat._cog, "read_index", fail)
    again = sat.search(inside, "2022-09-01", "2022-09-30", index=str(tmp_path / "i.parquet"))
    assert first.equals(again)


def test_read_merges_tiles_masks_nodata_and_scales(tmp_path):
    hrefs = []
    for i, value in enumerate((1000, 3000)):
        path = tmp_path / f"t{i}.tif"
        data = np.full((4, 384, 384), value, dtype="uint16")
        data[:, 0, 0] = 0
        with rasterio.open(
            path, "w", driver="GTiff", width=384, height=384, count=4, dtype="uint16",
            crs=ZONE, transform=from_origin(WEST + 384 * i, NORTH, 1.0, 1.0), nodata=0,
        ) as dst:  # fmt: skip
            dst.write(data)
        hrefs.append(str(path))
    tiles = pd.DataFrame({"crs": [ZONE, ZONE], "href_toa": hrefs, "date": ["2022-09-15"] * 2})
    box = footprint(WEST + 300, NORTH - 100, 168).bounds
    array = sat.read(box, tiles)
    assert array.dims == ("band", "y", "x") and list(array.band.values) == list(sat.BANDS)
    assert float(array.x[1] - array.x[0]) == 1.0
    values = np.unique(array.values[~np.isnan(array.values)])
    assert {round(float(v), 4) for v in values} == {0.1, 0.3}
    assert array.attrs["attribution"].startswith("Satellogic EarthView (CC BY 4.0)")
    with pytest.raises(ValueError, match="several UTM zones"):
        mixed = pd.DataFrame({"crs": [ZONE, "EPSG:32631"], "href_toa": hrefs, "date": [1, 2]})
        sat.read(box, mixed)
    with pytest.raises(ValueError, match="no tiles"):
        sat.read(box, tiles.iloc[:0])
