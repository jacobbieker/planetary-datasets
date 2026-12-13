"""FIRMS active-fire detections into the shared detections layout."""

from __future__ import annotations

import datetime as dt
import io
import shutil
import zipfile

import numpy as np
import pandas as pd

from planetary_datasets.fire import schema, store
from planetary_datasets.providers.fire import firms

MODIS_ARCHIVE = """\
latitude,longitude,brightness,scan,track,acq_date,acq_time,satellite,instrument,confidence,version,bright_t31,frp,daynight,type
38.5422,-78.3047,304.8,2.8,1.6,2020-11-01,0250,Terra,MODIS,23,6.2,280.9,40.3,N,0
19.4116,-155.2973,330.6,1,1,2020-11-03,0033,Aqua,MODIS,81,61.03,301.4,20.3,D,1
"""
VIIRS_NRT = """\
latitude,longitude,bright_ti4,scan,track,acq_date,acq_time,satellite,confidence,version,bright_ti5,frp,daynight
51.88194,54.75852,367,0.78,0.78,2026-12-06,0013,N20,high,2.0NRT,251.5,11.96,N
-19.99562,-158.10759,333.99,0.41,0.37,2026-12-07,1217,N20,nominal,2.0NRT,299.62,3.02,D
-19.9,-158.1,330.0,0.41,0.37,2026-12-08,0217,N20,l,2.0NRT,299.0,1.5,N
"""
LANDSAT_NRT = """\
latitude,longitude,path,row,scan,track,acq_date,acq_time,satellite,confidence,daynight
36.74429,-76.3847,111,209,946,1290,2026-12-06,0250,L8,medium,D
36.8,-76.4,111,209,946,1290,2026-12-07,1550,L9,high,D
"""


def test_modis_archive_rows_map_onto_the_shared_variables():
    rows = firms.to_detections(
        firms.read_csv(MODIS_ARCHIVE.encode()), firms.PRODUCTS["firms_modis"]
    )
    assert list(rows["time"]) == [
        pd.Timestamp("2020-11-01 02:50"),
        pd.Timestamp("2020-11-03 00:33"),
    ]
    assert list(rows["platform"]) == [schema.PLATFORMS["terra"], schema.PLATFORMS["aqua"]]
    assert list(rows["confidence"]) == [schema.CONFIDENCE["low"], schema.CONFIDENCE["high"]]
    assert list(rows["confidence_native"]) == [23, 81]
    assert list(rows["day_night"]) == [0, 1]
    assert list(rows["src_type"]) == [0, 1]
    assert list(rows["src_nrt"]) == [0, 0]
    np.testing.assert_allclose(rows["pixel_width_km"], [2.8, 1.0])
    np.testing.assert_allclose(rows["brightness_temperature"], [304.8, 330.6])
    np.testing.assert_allclose(rows["src_brightness_temperature_11um"], [280.9, 301.4])


def test_viirs_and_landsat_categories():
    viirs = firms.to_detections(
        firms.read_csv(VIIRS_NRT.encode()), firms.PRODUCTS["firms_viirs_noaa20"]
    )
    assert list(viirs["confidence"]) == [2, 1, 0]
    assert set(viirs["platform"]) == {schema.PLATFORMS["noaa_20"]}
    assert list(viirs["src_nrt"]) == [1, 1, 1] and list(viirs["src_type"]) == [-1, -1, -1]
    landsat = firms.to_detections(
        firms.read_csv(LANDSAT_NRT.encode()), firms.PRODUCTS["firms_landsat"]
    )
    assert list(landsat["confidence"]) == [1, 2]
    assert list(landsat["platform"]) == [
        schema.PLATFORMS["landsat_8"],
        schema.PLATFORMS["landsat_9"],
    ]
    assert (landsat["pixel_width_km"] == np.float32(0.03)).all()
    assert "frp" not in landsat


def test_an_archive_year_writes_every_day_including_days_without_fires(
    local_config, tmp_path, monkeypatch
):
    product = firms.PRODUCTS["firms_modis"]
    path = tmp_path / "modis_2020_all_countries.zip"
    with zipfile.ZipFile(path, "w") as zf:
        lines = MODIS_ARCHIVE.splitlines()
        zf.writestr("modis/2020/modis_2020_A.csv", "\n".join(lines[:2]) + "\n")
        zf.writestr("modis/2020/modis_2020_B.csv", "\n".join([lines[0], lines[2]]) + "\n")
        zf.writestr("modis/2020/AttributesReadme.txt", "x")
    repo = store.repo("detections", product.source, local_config)
    done: set[str] = set()
    monkeypatch.setattr(firms, "download_one", lambda url, dest, timeout: shutil.copy(path, dest))
    assert firms.write_archive_year(product, 2020, repo, done, tmp_path) == 2
    assert store.written(repo) == {"2020-11-01", "2020-11-02", "2020-11-03"}
    ds = store.open_layer(repo).load()
    assert ds.sizes["detection"] == 2
    assert ds["confidence"].dtype == np.int8 and ds["src_type"].dtype == np.int8
    assert ds.attrs["source"] == "firms_modis"
    # The archive ends at its last day with data; written days are not offered again.
    assert firms.write_archive_year(product, 2020, repo, done, tmp_path) == 0


def test_a_day_with_no_fires_never_creates_the_store(local_config):
    product = firms.PRODUCTS["firms_modis"]
    repo = store.repo("detections", product.source, local_config)
    empty = firms.to_detections(firms.read_csv(MODIS_ARCHIVE.encode()).iloc[:0], product)
    assert firms.write_days(product, empty, [dt.date(2020, 11, 2)], repo, set(), "test") == 0
    assert store.written(repo) == set()


class _Response:
    def __init__(self, body: bytes, modified: str | None):
        self.content = body
        self.status_code = 200
        self.headers = {"Last-Modified": modified} if modified else {}

    def raise_for_status(self):
        pass


class _Session:
    def __init__(self, bodies: dict[str, str], modified: str | None = None):
        self.bodies = bodies
        self.modified = modified

    def get(self, url, timeout=None):
        body = next(b for k, b in self.bodies.items() if url.endswith(k))
        return _Response(body.encode(), self.modified)


def test_near_real_time_days_follow_the_files_update_time(local_config):
    product = firms.PRODUCTS["firms_viirs_noaa20"]
    repo = store.repo("detections", product.source, local_config)
    done: set[str] = set()
    # Updated 12-09 05:00: the window is 12-03..12-09, and 12-08 settles at 12-09 06:00.
    session = _Session({"J1_VIIRS_C2_Global_7d.csv": VIIRS_NRT}, "Wed, 09 Dec 2026 05:00:00 GMT")
    assert firms.run_nrt(product, repo, done, dt.datetime(2026, 12, 9, 5), session) == 2
    # One commit for the window, its days without fires included.
    assert store.written(repo) == {f"2026-12-0{d}" for d in range(3, 8)}
    session.modified = "Wed, 09 Dec 2026 07:00:00 GMT"
    assert firms.run_nrt(product, repo, done, dt.datetime(2026, 12, 9, 7), session) == 1
    assert store.written(repo) == {f"2026-12-0{d}" for d in range(3, 9)}


def test_a_region_without_fires_still_covers_its_days():
    product = firms.PRODUCTS["firms_landsat"]
    header = LANDSAT_NRT.splitlines()[0] + "\n"
    session = _Session(
        {
            "LANDSAT_USA_contiguous_and_Hawaii_7d.csv": LANDSAT_NRT,
            "LANDSAT_Alaska_7d.csv": header,
            "LANDSAT_Canada_7d.csv": LANDSAT_NRT,
        },
        "Wed, 09 Dec 2026 07:00:00 GMT",
    )
    rows, dates = firms.nrt_rows(product, dt.datetime(2026, 12, 9, 7), session)
    assert len(rows) == 4
    assert dates == list(pd.date_range("2026-12-03", "2026-12-08").date)


def test_a_stale_empty_file_covers_nothing():
    """S-NPP's file stopped updating, empty, on 2026-11-12."""
    product = firms.PRODUCTS["firms_viirs_snpp"]
    header = VIIRS_NRT.splitlines()[0] + "\n"
    session = _Session({"SUOMI_VIIRS_C2_Global_7d.csv": header}, "Thu, 12 Nov 2026 15:49:30 GMT")
    assert firms.nrt_rows(product, dt.datetime(2026, 12, 13), session)[1] == []


def test_the_api_plan_prefers_standard_processing_and_skips_written_days():
    product = firms.PRODUCTS["firms_viirs_noaa20"]
    available = {
        "VIIRS_NOAA20_SP": (dt.date(2018, 4, 1), dt.date(2026, 9, 30)),
        "VIIRS_NOAA20_NRT": (dt.date(2026, 9, 1), dt.date(2026, 12, 13)),
    }
    done = {"2026-10-02"}
    plan = dict(firms.api_plan(product, available, done, dt.date(2026, 10, 4)))
    assert plan[dt.date(2026, 9, 30)] == "VIIRS_NOAA20_SP"
    assert plan[dt.date(2026, 10, 1)] == "VIIRS_NOAA20_NRT"
    assert dt.date(2026, 10, 2) not in plan and dt.date(2026, 10, 4) not in plan
    assert min(plan) == dt.date(2018, 4, 1)


def test_csv_with_bom_free_io_object_reads():
    frame = firms.read_csv(io.BytesIO(VIIRS_NRT.encode()))
    assert len(frame) == 3 and frame["confidence"].tolist() == ["high", "nominal", "l"]
