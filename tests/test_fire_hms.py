"""NOAA HMS fire points and smoke polygons into the shared fire layout."""

from __future__ import annotations

import datetime as dt
import pathlib
import zipfile

import geopandas as gpd
import numpy as np
from shapely.geometry import box

from planetary_datasets.fire import schema, store
from planetary_datasets.providers.fire import hms

DAY = dt.date(2024, 1, 1)
FIRE = b"""        Lon,        Lat, YearDay, Time,       Satellite,           Method, Ecosystem,        FRP
 -76.739235,  37.548000, 2024001, 0641,         NOAA 20,            VIIRS,        24,      1.548
 -89.794058,  35.818020, 2024001, 0646,       GOES-EAST,         ANALYSIS,        57,   -999.000
 -90.439829,  30.955602, 2024001, 1646,       SUOMI NPP,            VIIRS,        27,     12.000
"""


def smoke_zip(tmp_path: pathlib.Path) -> bytes:
    gdf = gpd.GeoDataFrame(
        {
            "Satellite": ["GOES-EAST", "GOES-WEST"],
            "Start": ["2024001 1200", "2024001 1300"],
            "End": ["2024001 1400", "2024001 1500"],
            "Density": ["Light", "Heavy"],
        },
        geometry=[box(-100, 30, -99, 31), box(-120, 40, -119, 41)],
        crs=4326,
    )
    folder = tmp_path / "s"
    folder.mkdir()
    gdf.to_file(folder / "hms_smoke20240101.shp")
    path = tmp_path / "s.zip"
    with zipfile.ZipFile(path, "w") as zf:
        for member in folder.iterdir():
            zf.write(member, member.name)
    return path.read_bytes()


def test_fire_points_read_platform_frp_and_time():
    rows = hms.parse_fire(FIRE)
    assert rows["time"][0] == np.datetime64("2024-01-01T06:41")
    assert list(rows["platform"]) == [schema.PLATFORMS["noaa_20"], 0, schema.PLATFORMS["suomi_npp"]]
    assert np.isnan(rows["frp"][1]) and rows["frp"][2] == 12
    assert list(rows["src_method"]) == ["VIIRS", "ANALYSIS", "VIIRS"]


def test_fire_day_is_written_once(local_config):
    repo = store.repo("detections", hms.FIRE_SOURCE, local_config)
    assert hms.write_fire({DAY: FIRE}, repo) == 3
    assert hms.write_fire({DAY: FIRE}, repo) is None
    ds = store.open_layer(repo)
    assert ds.sizes["detection"] == 3


def test_smoke_polygons_round_trip(local_config, tmp_path):
    repo = store.repo("smoke", hms.SMOKE_SOURCE, local_config)
    assert hms.write_smoke({DAY: smoke_zip(tmp_path)}, repo) == 2
    ds = store.open_layer(repo)
    assert list(ds["src_density"].values) == [1, 3]
    assert list(ds["fire_id"].values) == ["20240101-0", "20240101-1"]
    assert ds.attrs["fire_schema"] == "smoke"
    assert (ds["area_km2"].values > 5000).all()


def test_a_clock_of_2400_is_midnight_of_the_next_day():
    body = b"""        Lon,        Lat, YearDay, Time,       Satellite,           Method, Ecosystem,        FRP
-120.330000,  50.890000, 2018332, 0008,   AVHRR NOAA-19,            FIMMA,        22,   -999.000
-115.106000,  32.202000, 2018332, 2400,   AVHRR NOAA-19,         ANALYSIS,        37,   -999.000
-120.377000,  38.370000, 2018365, 2400,   AVHRR NOAA-19,         ANALYSIS,        24,   -999.000
"""
    rows = hms.parse_fire(body)
    assert rows["time"].astype(str).tolist() == [
        "2018-11-28 00:08:00",
        "2018-11-29 00:00:00",
        "2019-01-01 00:00:00",
    ]


def test_smoke_stamps_accept_2400():
    import pandas as pd

    out = hms._stamp(pd.Series(["2024001 1200", " 2024001 2400"]))
    assert out.astype(str).tolist() == [
        "2024-01-01 12:00:00",
        "2024-01-02 00:00:00",
    ]


def test_rows_with_a_truncated_yearday_are_dropped():
    body = b"""        Lon,        Lat, YearDay, Time,       Satellite,           Method, Ecosystem,        FRP
 -95.630000,   34.347000,     645, 0012,         UNKNOWN,         ANALYSIS,        24,   -999.000
-101.124000,   34.733000,     745, 0012,         UNKNOWN,         ANALYSIS,        38,   -999.000
-120.330000,   50.890000, 2016050, 0008,   AVHRR NOAA-19,            FIMMA,        22,   -999.000
"""
    rows = hms.parse_fire(body)
    assert len(rows) == 1
    assert rows["time"].astype(str).tolist() == ["2016-02-19 00:08:00"]


def test_smoke_stamps_of_an_empty_day_are_empty():
    import pandas as pd

    stamps = hms._stamp(pd.Series([], dtype=object))
    assert len(stamps) == 0


def unclosed_ring_zip(tmp_path: pathlib.Path) -> bytes:
    """The smoke zip with the first ring's last vertex moved to the middle of its last edge.

    The ring stays simple (the missing half edge is the closing segment) and only fails to
    close.
    """
    import struct

    folder = tmp_path / "s"
    smoke_zip(tmp_path)
    shp = folder / "hms_smoke20240101.shp"
    data = bytearray(shp.read_bytes())
    # 100 B header, 8 B record header, type, box (4 doubles), parts, points, one part index,
    # then 5 points of 16 B: the last one closes the ring
    first = 100 + 8 + 4 + 32 + 4 + 4 + 4
    x3, y3 = struct.unpack_from("<2d", data, first + 3 * 16)
    x0, y0 = struct.unpack_from("<2d", data, first)
    struct.pack_into("<2d", data, first + 4 * 16, (x3 + x0) / 2, (y3 + y0) / 2)
    shp.write_bytes(bytes(data))
    path = tmp_path / "unclosed.zip"
    with zipfile.ZipFile(path, "w") as zf:
        for member in folder.iterdir():
            zf.write(member, member.name)
    return path.read_bytes()


def test_unclosed_rings_are_repaired_and_valid_polygons_are_unchanged(tmp_path):
    import pyogrio
    import pytest
    from loguru import logger

    path = tmp_path / "hms_smoke20240101.zip"
    path.write_bytes(unclosed_ring_zip(tmp_path))
    with pytest.raises(Exception) as raised:
        pyogrio.read_dataframe(f"/vsizip/{path}")
    assert "Points of LinearRing do not form a closed linestring" in str(raised.value)
    messages = []
    sink = logger.add(messages.append, level="WARNING")
    try:
        rows, shapes = hms.parse_smoke(path, DAY)
    finally:
        logger.remove(sink)
    assert len(rows) == len(shapes) == 2
    repaired, untouched = shapes
    assert repaired.is_valid and repaired.geom_type == "Polygon"
    assert repaired.bounds == (-100.0, 30.0, -99.0, 31.0)
    assert repaired.area == pytest.approx(1.0)
    assert untouched.equals(box(-120, 40, -119, 41))
    assert any("1 geometries unreadable before repair" in str(m) for m in messages)


def test_a_clean_smoke_day_is_read_once_without_a_warning(tmp_path):
    from loguru import logger

    path = tmp_path / "hms_smoke20240101.zip"
    path.write_bytes(smoke_zip(tmp_path))
    messages = []
    sink = logger.add(messages.append, level="WARNING")
    try:
        hms.parse_smoke(path, DAY)
    finally:
        logger.remove(sink)
    assert not [m for m in messages if "unreadable" in str(m)]
