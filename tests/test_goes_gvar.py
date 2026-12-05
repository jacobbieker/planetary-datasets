"""GVAR imager scans from CLASS NetCDF files placed on the canvas and written to a store.

The files are synthetic, in the layout CLASS delivers (a McIDAS AREA converted to
NetCDF: ``data(time, yc, xc)``, 2-D ``lat``/``lon`` and the image scalars). The canvas is
shrunk so the test stays small.
"""

from __future__ import annotations

import pathlib
import tarfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers.geo import goes_gvar
from planetary_datasets.providers.geo.goes_gvar import COUNT_FILL, GoesGvarImagerProvider


@pytest.fixture(autouse=True)
def small_canvas(monkeypatch):
    """A 64 x 128 canvas (lines 1-256, elements 1-512 at resolution 4)."""
    monkeypatch.setattr(goes_gvar, "CANVAS_LINES", 256)
    monkeypatch.setattr(goes_gvar, "CANVAS_ELEMENTS", 512)
    monkeypatch.setattr(goes_gvar, "CHUNKS", (32, 64))


def write_band(
    directory: pathlib.Path,
    when: str,
    band: int,
    *,
    start=(41, 81),
    shape=(10, 20),
    res=(4, 4),
    satellite: int = 13,
) -> str:
    """One band file of one scan, as CLASS names and lays it out."""
    t = pd.Timestamp(when)
    rng = np.random.default_rng(band)
    data = rng.integers(0, 1024, size=(1, *shape)).astype("float32") * 32
    lat = np.linspace(-60, 60, shape[0] * shape[1], dtype="float32").reshape(shape)
    lat[0, 0] = 2.14e9  # off the Earth
    ds = xr.Dataset(
        {
            "data": (("time", "yc", "xc"), data),
            "lat": (("yc", "xc"), lat),
            "lon": (("yc", "xc"), lat - 75),
            # CCYYDDD, as in the real CLASS NetCDF.
            "imageDate": ((), np.int32(t.year * 1000 + t.dayofyear)),
            "imageTime": ((), np.int32(t.hour * 10000 + t.minute * 100 + t.second)),
            "startLine": ((), np.int32(start[0])),
            "startElem": ((), np.int32(start[1])),
            "lineRes": ((), np.int32(res[0])),
            "elemRes": ((), np.int32(res[1])),
            "bands": ((), np.int32(band)),
        }
    )
    name = f"goes{satellite:02d}.{t:%Y.%j.%H%M%S}.BAND_{band:02d}.nc"
    path = directory / name
    ds.to_netcdf(path)
    return str(path)


def test_scans_are_placed_on_the_canvas_by_image_coordinates(tmp_path):
    """Each band lands at its start line/element; navigation is NaN off the Earth."""
    files = [
        write_band(tmp_path, "2010-06-01T02:45:18", 1),
        write_band(tmp_path, "2010-06-01T02:45:18", 4),
        write_band(tmp_path, "2010-06-01T05:45:18", 1, start=(45, 85)),
        write_band(tmp_path, "2010-06-01T05:45:18", 4, start=(45, 85)),
    ]
    ds = GoesGvarImagerProvider(13).process(files, pd.Timestamp("2010-06-01")).compute()

    assert list(ds.time.values) == list(
        pd.to_datetime(["2010-06-01T02:45:18", "2010-06-01T05:45:18"])
    )
    assert ds.sizes == {"time": 2, "line": 64, "element": 128}
    assert ds.band_01.dtype == np.uint16
    # Start line 41 -> row 10, element 81 -> column 20; the next scan one row/column on.
    with xr.open_dataset(files[0]) as src:
        expected = src["data"].values[0].astype("uint16")
    np.testing.assert_array_equal(ds.band_01[0, 10:20, 20:40].values, expected)
    assert (ds.band_01[0, :10].values == COUNT_FILL).all()
    assert ds.line.values[10] == 41 and ds.element.values[20] == 81
    np.testing.assert_array_equal(ds.start_line.values, [41, 45])
    assert np.isnan(ds.latitude[0, 10, 20].values)  # the off-Earth marker
    assert ds.latitude[0, 10, 21].values == pytest.approx(-60 + 120 / 199)
    assert np.isnan(ds.latitude[0, 0, 0].values)


def test_a_band_missing_from_one_scan_is_fill(tmp_path):
    """Bands are the union over the day; a scan without one gets fill."""
    files = [
        write_band(tmp_path, "2010-06-01T02:45:18", 1),
        write_band(tmp_path, "2010-06-01T02:45:18", 6),
        write_band(tmp_path, "2010-06-01T05:45:18", 1),
    ]
    ds = GoesGvarImagerProvider(13).process(files, pd.Timestamp("2010-06-01")).compute()
    assert (ds.band_06[1].values == COUNT_FILL).all()
    assert (ds.band_06[0].values != COUNT_FILL).any()


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"res": (1, 1)}, "resolution"),
        ({"start": (250, 81)}, "off the canvas"),
    ],
)
def test_a_scan_that_does_not_fit_is_refused(tmp_path, kwargs, message):
    """Wrong resolution or a scan reaching off the canvas raises; nothing is cropped."""
    files = [write_band(tmp_path, "2010-06-01T02:45:18", 1, **kwargs)]
    with pytest.raises(ValueError, match=message):
        GoesGvarImagerProvider(13).process(files, pd.Timestamp("2010-06-01"))


def test_bands_of_different_scans_under_one_name_are_refused(tmp_path):
    """Band files of one scan name must agree on their placement."""
    files = [
        write_band(tmp_path, "2010-06-01T02:45:18", 1),
        write_band(tmp_path, "2010-06-01T02:45:18", 2, start=(45, 81)),
    ]
    with pytest.raises(ValueError, match="not the same scan"):
        GoesGvarImagerProvider(13).process(files, pd.Timestamp("2010-06-01"))


def test_a_day_is_written_to_the_satellites_store(local_config, tmp_path, monkeypatch):
    """run_partition writes a day's scans; the day is then no longer missing."""
    provider = GoesGvarImagerProvider(15)
    assert provider.store_prefix == "bkr/geo/gvar/goes15_imager_fd.icechunk"
    assert provider.search_criteria() == {"Satellite": ["G15"], "Coverage": ["FD"]}
    files = [
        write_band(tmp_path, "2012-03-01T00:00:00", 1, satellite=15),
        write_band(tmp_path, "2012-03-01T03:00:00", 1, satellite=15),
    ]
    monkeypatch.setattr(provider, "fetch", lambda it, temp_dir=None, **kw: files)
    day = pd.Timestamp("2012-03-01")
    assert provider.run_partition(day)
    assert provider.missing_timesteps(pd.DatetimeIndex([day])) == []
    stored = xr.open_zarr(provider.get_icechunk_repo().readonly_session("main").store)
    assert stored.sizes["time"] == 2
    assert stored.band_01.encoding["chunks"] == (1, 32, 64)
    assert int(stored.band_01.isel(time=0, line=0, element=0)) == COUNT_FILL


def test_only_this_satellites_full_disks_are_wanted():
    """A result row for another satellite or coverage is not ordered."""
    from planetary_datasets.common.noaa_class import Granule

    provider = GoesGvarImagerProvider(13)
    t = pd.Timestamp("2010-06-01").to_pydatetime()
    fd = Granule("u", "1", t, t, {"Satellite": "G13", "Coverage": "Full Disk (FD)"})
    conus = Granule("u", "2", t, t, {"Satellite": "G13", "Coverage": "Continental (CONUS)"})
    other = Granule("u", "3", t, t, {"Satellite": "G12", "Coverage": "Full Disk (FD)"})
    assert [provider.wanted(g) for g in (fd, conus, other)] == [True, False, False]
    with pytest.raises(ValueError):
        GoesGvarImagerProvider(16)


def test_a_scan_delivered_as_a_tar_is_unpacked(tmp_path):
    """CLASS delivers each scan as one tar of band files; process reads what is inside."""
    staging = tmp_path / "staging"
    staging.mkdir()
    bands = [write_band(staging, "2010-06-01T02:45:18", b) for b in (1, 4)]
    delivered = tmp_path / "goes13.2010.152.024518.tar"
    with tarfile.open(delivered, "w") as tar:
        for band in bands:
            tar.add(band, arcname=pathlib.Path(band).name)
    files = goes_gvar.unpack([str(delivered)])
    assert [pathlib.Path(f).name for f in files] == [pathlib.Path(b).name for b in bands]
    assert not delivered.exists()
    ds = GoesGvarImagerProvider(13).process(files, pd.Timestamp("2010-06-01"))
    assert set(ds.data_vars) >= {"band_01", "band_04"}


@pytest.mark.parametrize("date", [2010152, 110152])
def test_image_time_reads_both_date_forms(date):
    """CLASS NetCDF has CCYYDDD dates; McIDAS AREA headers have CYYDDD."""
    ds = xr.Dataset({"imageDate": ((), np.int32(date)), "imageTime": ((), np.int32(24500))})
    assert goes_gvar.image_time(ds) == pd.Timestamp("2010-06-01T02:45:00")
