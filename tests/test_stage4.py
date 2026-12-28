"""Offline tests for the Stage IV provider.

A synthetic polar stereographic GRIB2 stands in for the NOMADS files, and the download is
replaced by a copy of it.
"""

from __future__ import annotations

import shutil

import numpy as np
import pandas as pd
import pytest

from helpers import read_store as stored
from planetary_datasets.providers import stage4


def write_stage4(path, acc_hours=24, data_date=20261220, data_time=1200, ni=6, nj=5):
    """A tiny Stage IV-like GRIB2 whose accumulation ends ``acc_hours`` after the data time."""
    import eccodes

    h = eccodes.codes_grib_new_from_samples("polar_stereographic_sfc_grib2")
    for key, value in dict(
        Ni=ni,
        Nj=nj,
        DxInMetres=4762.5,
        DyInMetres=4762.5,
        latitudeOfFirstGridPointInDegrees=23.117,
        longitudeOfFirstGridPointInDegrees=240.977,
        LaDInDegrees=60.0,
        orientationOfTheGridInDegrees=255.0,
        jScansPositively=1,
        productDefinitionTemplateNumber=8,
        dataDate=data_date,
        dataTime=data_time,
        lengthOfTimeRange=acc_hours,
        indicatorOfUnitForTimeRange=1,
        stepRange=f"0-{acc_hours}",
    ).items():
        eccodes.codes_set(h, key, value)
    eccodes.codes_set_values(h, np.arange(ni * nj, dtype=float))
    with open(path, "wb") as out:
        eccodes.codes_write(h, out)
    eccodes.codes_release(h)


def test_url_names_the_valid_hour_directory():
    url = stage4.stage4_url(pd.Timestamp("2026-12-21 06:00"), 6)
    assert url.endswith("pcpanl.20261221/st4_conus.2026122106.06h.grb2")


def test_valid_times_follow_each_products_cadence():
    lo, hi = pd.Timestamp("2026-12-20"), pd.Timestamp("2026-12-21 23:00")
    assert len(stage4.Stage4Provider(1).valid_times(lo, hi)) == 48
    assert list(stage4.Stage4Provider(6).valid_times(lo, hi).hour[:4]) == [0, 6, 12, 18]
    assert list(stage4.Stage4Provider(24).valid_times(lo, hi)) == [
        pd.Timestamp("2026-12-20 12:00"),
        pd.Timestamp("2026-12-21 12:00"),
    ]


def test_read_grib_end_of_accumulation_axes_and_attrs(tmp_path):
    path = tmp_path / "a.grb2"
    write_stage4(path)
    ds = stage4.read_grib(path, 24)
    assert ds.time.values[0] == np.datetime64("2026-12-21T12:00")
    assert ds.precip_24h.shape == (1, 5, 6)
    assert ds.precip_24h.attrs["units"] == "kg m-2"
    np.testing.assert_allclose(np.diff(ds.x.values), 4762.5)
    np.testing.assert_allclose(np.diff(ds.y.values), 4762.5)
    assert 23 < float(ds.latitude[0, 0]) < 24 and -120 < float(ds.longitude[0, 0]) < -118
    assert "public domain" in ds.attrs["license"]


def test_read_grib_refuses_the_wrong_accumulation(tmp_path):
    path = tmp_path / "a.grb2"
    write_stage4(path, acc_hours=6)
    with pytest.raises(ValueError, match="6 h"):
        stage4.read_grib(path, 24)


def test_run_partition_round_trip(tmp_path, local_config, monkeypatch):
    src = tmp_path / "src.grb2"
    write_stage4(src, acc_hours=24)

    def fake_download(url, dest, **kw):
        shutil.copy(src, dest)
        return dest

    monkeypatch.setattr(stage4, "download_one", fake_download)
    provider = stage4.Stage4Provider(24)
    when = pd.Timestamp("2026-12-21 12:00")
    assert provider.run_partition(when)
    assert not provider.run_partition(when)  # already stored
    ds = stored(provider)
    assert ds.precip_24h.shape == (1, 5, 6)
    assert provider.store_prefix == "bkr/precipradar/stage4_conus_24h.icechunk"


def test_off_cadence_hour_and_missing_file_are_nothing_to_do(tmp_path, monkeypatch):
    monkeypatch.setattr(stage4, "download_one", lambda *a, **k: None)
    provider = stage4.Stage4Provider(24)
    assert provider.fetch(pd.Timestamp("2026-12-21 13:00"), temp_dir=tmp_path) == []
    assert provider.fetch(pd.Timestamp("2026-12-21 12:00"), temp_dir=tmp_path) == []


def test_bad_accumulation_rejected():
    with pytest.raises(ValueError):
        stage4.Stage4Provider(3)
