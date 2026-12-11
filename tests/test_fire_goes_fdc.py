"""GOES ABI fire pixels to the shared detections layout."""

from __future__ import annotations

import datetime as dt
import io

import h5py
import numpy as np
import pandas as pd
import pytest

from planetary_datasets.fire import schema, store
from planetary_datasets.providers.fire import goes_fdc

KEY = (
    "ABI-L2-FDCF/2026/343/12/"
    "OR_ABI-L2-FDCF-M6_G19_s20263431200206_e20263431209514_c20263431210096.nc"
)
MID = pd.Timestamp("2026-12-09 12:05:00")


def fdc_file(codes: dict[tuple[int, int], int]) -> bytes:
    """A 4x4 FDC file near the sub-satellite point (75.2 W) laid out like NOAA's."""
    buf = io.BytesIO()
    scale = 5.6e-05
    with h5py.File(buf, "w") as f:
        mask = np.full((4, 4), 150, dtype="int16")  # processed, no fire
        for (r, c), code in codes.items():
            mask[r, c] = code
        f["Mask"] = mask
        f["Mask"].attrs["_FillValue"] = np.int16(-99)
        power = np.full((4, 4), -9.0, dtype="float32")
        power[0, 0] = 120.5
        f["Power"] = power
        f["Power"].attrs["_FillValue"] = np.float32(-9.0)
        temp = np.full((4, 4), 65535, dtype="uint16")
        temp[0, 0] = 1000
        f["Temp"] = temp
        f["Temp"].attrs.update(
            _FillValue=np.uint16(65535),
            scale_factor=np.float32(0.05493667),
            add_offset=np.float32(400.0),
        )
        f["Area"] = np.full((4, 4), 65535, dtype="uint16")
        f["Area"].attrs.update(
            _FillValue=np.uint16(65535), scale_factor=np.float32(60.98), add_offset=np.float32(4000)
        )
        f["x"] = np.arange(4, dtype="int16")
        f["x"].attrs.update(scale_factor=np.float32(scale), add_offset=np.float32(-2 * scale))
        f["y"] = np.arange(4, dtype="int16")
        f["y"].attrs.update(scale_factor=np.float32(-scale), add_offset=np.float32(2 * scale))
        seconds = (MID - pd.Timestamp("2000-01-01 12:00:00")).total_seconds()
        f["t"] = np.float64(seconds)
        f["goes_imager_projection"] = np.int32(0)
        f["goes_imager_projection"].attrs.update(
            perspective_point_height=35786023.0,
            semi_major_axis=6378137.0,
            semi_minor_axis=6356752.31414,
            longitude_of_projection_origin=-75.2,
            sweep_angle_axis=b"x",
        )
    return buf.getvalue()


def test_only_fire_pixels_become_detections_with_common_codes():
    body = fdc_file({(0, 0): 10, (1, 2): 34, (3, 3): 15, (2, 2): 40})  # 40 is off-earth
    frame = goes_fdc.read_file(body, KEY)
    assert len(frame) == 3
    assert (frame["time"] == np.datetime64(MID, "ns")).all()
    row = frame.iloc[0]
    assert row.frp == pytest.approx(120.5)
    assert row.fire_temperature == pytest.approx(400 + 1000 * 0.05493667, rel=1e-5)
    assert np.isnan(row.fire_area)
    assert row.latitude == pytest.approx(0.0, abs=0.1) and row.longitude == pytest.approx(
        -75.2, abs=0.1
    )
    assert row.pixel_width_km == pytest.approx(2.0, rel=0.05)
    assert row.pixel_height_km == pytest.approx(2.0, rel=0.05)
    assert list(frame["confidence"]) == [2, 1, 0]
    assert list(frame["confidence_native"]) == [10, 34, 15]
    assert (frame["platform"] == schema.PLATFORMS["goes_19"]).all()
    assert (frame["day_night"] == 1).all(), "12 UTC is daylight at 75 W"


def test_a_file_without_fire_gives_no_rows():
    assert goes_fdc.read_file(fdc_file({}), KEY).empty


def test_solar_zenith():
    noon = np.datetime64("2026-03-20T12:00")
    assert goes_fdc.solar_zenith(noon, np.array([0.0]), np.array([0.0]))[0] == pytest.approx(
        0, abs=3
    )
    midnight = np.datetime64("2026-03-20T00:00")
    assert goes_fdc.solar_zenith(midnight, np.array([0.0]), np.array([0.0]))[0] == pytest.approx(
        180, abs=3
    )


def test_a_day_is_written_once_in_the_common_layout(local_config, monkeypatch):
    files = {KEY: fdc_file({(0, 0): 10}), KEY.replace("s2026343120", "s2026343121"): fdc_file({})}
    monkeypatch.setattr(goes_fdc, "_day_keys", lambda src, sat, sector, day: list(files))

    class Body:
        def __init__(self, data):
            self.data = data

        def bytes(self):
            return self.data

    monkeypatch.setattr("obstore.get", lambda src, key: Body(files[key]))
    repo = store.repo("detections", "goes19_fdc_f", local_config)
    assert goes_fdc.write_day(19, "F", dt.date(2026, 12, 9), repo, src=object()) == 1
    assert goes_fdc.write_day(19, "F", dt.date(2026, 12, 9), repo, src=object()) == 0
    ds = store.open_layer(repo)
    assert ds.sizes["detection"] == 1 and ds.attrs["files_read"] == 2
    assert ds["frp"].dtype == np.float32 and ds["brightness_temperature"].dtype == np.float32
