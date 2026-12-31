"""Materialised SEVIRI stores: window placement, listing, and one store across a move."""

from __future__ import annotations

import datetime as dt
import os
from types import SimpleNamespace

import numpy as np
import pytest

from planetary_datasets.providers.geo import materialized as M
from planetary_datasets.providers.geo import seviri as S
from planetary_datasets.providers.virtualized.geo_res import FileInfo, to_seconds


# -----------------------------------------------------------------------------
# Turning satpy's un-padded arrays north up, west left
# -----------------------------------------------------------------------------
def test_fes_hrv_windows_land_north_up_and_west_left():
    n = 12
    # satpy rows: lines 1..12 (south to north); each window's columns from east to west.
    values = np.arange(n * 4, dtype="f4").reshape(n, 4)
    acq = 1000.0 + np.arange(n)
    windows = [(1, 8, 1, 4), (9, 12, 5, 8)]  # lower: east columns 1-4, upper: 5-8
    data, line, (y0, x0) = S.assemble(values, acq, windows, True, n, (n, n))
    # Bounding box: stored columns n-8 .. n-1 (file columns 8 .. 1), all rows.
    assert (y0, x0) == (0, n - 8)
    assert data.shape == (n, 8)
    # Stored row 0 is file line 12 (north); its west-most file column (8) is stored first.
    assert data[0, 0] == values[11, 3] and data[0, 3] == values[11, 0]
    assert np.isnan(data[0, 4:]).all()  # the upper window has no data at file columns 1-4
    # Stored row 11 is file line 1, in the lower window (file columns 1-4, stored last).
    assert data[11, 4] == values[0, 3] and data[11, 7] == values[0, 0]
    assert np.isnan(data[11, :4]).all()
    np.testing.assert_array_equal(line, acq[::-1])


def test_rss_strip_is_the_top_of_the_store():
    n = 12
    values = np.arange(4 * n, dtype="f4").reshape(4, n)  # lines 9..12 only
    acq = np.array([1.0, 2.0, np.nan, 4.0])
    data, line, (y0, x0) = S.assemble(values, acq, [(9, 12, 1, n)], False, n, (4, n))
    assert (y0, x0) == (0, 0)
    np.testing.assert_array_equal(data, values[::-1, ::-1])
    np.testing.assert_array_equal(line, acq[::-1])
    # A strip that reaches further south than the stored grid does not fit.
    with pytest.raises(ValueError, match="do not fit"):
        S.assemble(np.zeros((5, n), "f4"), np.zeros(5), [(8, 12, 1, n)], False, n, (4, n))


def test_every_satellite_and_mode_has_one_store_per_resolution():
    names = sorted(S.MISSIONS)
    assert names == [f"meteosat{s}_{m}" for s in (10, 11, 8, 9) for m in ("fes", "rss")]
    m = M.get_mission("meteosat8_fes")
    assert m.store_prefix("3km") == "bkr/geo/materialized/meteosat8_seviri_fes_3km.icechunk"
    assert m.store_prefix("1km") == "bkr/geo/materialized/meteosat8_seviri_fes_1km.icechunk"
    # 0 degrees and then the Indian Ocean: one store, spans only steer the search.
    assert {s.product for s in m.spans} == {S.COLLECTIONS["fes"], S.COLLECTIONS["iodc"]}
    spans = M.get_mission("meteosat9_fes").spans
    assert spans[-1].end is None and spans[-1].product == S.COLLECTIONS["iodc"]
    assert all(a.end <= b.start for a, b in zip(spans, spans[1:]))
    assert M.get_mission("meteosat11_rss").grid == {"3km": (1392, 3712), "1km": (4176, 11136)}


class _Product(str):
    def __new__(cls, pid: str, start: dt.datetime) -> _Product:
        obj = str.__new__(cls, pid)
        obj.sensing_start = start
        obj.size = 180000
        return obj


def test_listing_gives_every_band_of_each_slot_and_the_latest_copy():
    m = S.SeviriMat(10, "fes")
    day = dt.datetime(2026, 12, 20)
    products = [
        _Product(
            "MSG3-SEVI-MSG15-0100-NA-20261220001241.874000000Z-NA", day + dt.timedelta(seconds=8)
        ),
        _Product(
            "MSG3-SEVI-MSG15-0100-NA-20261220001242.000000000Z-NA", day + dt.timedelta(seconds=9)
        ),
        _Product(
            "MSG3-SEVI-MSG15-0100-NA-20261220002741.681000000Z-NA",
            day + dt.timedelta(minutes=15, seconds=8),
        ),
        _Product("MSG2-SEVI-MSG15-0100-NA-20261220002741.681000000Z-NA", day),  # other satellite
    ]
    seen = {}

    class _Col:
        def search(self, **kw):
            seen.update(kw)
            return products

    store = SimpleNamespace(collection=lambda cid: _Col())
    (prefix,) = m.day_prefixes(day.date(), m.spans[-1])
    files = m.list_files(store, [prefix])
    assert seen["sat"] == "MSG3"
    slots = sorted({f.slot for f in files})
    assert slots == [to_seconds(day), to_seconds(day + dt.timedelta(minutes=15))]
    assert len(files) == 2 * len(m.bands())
    first = {f.path for f in files if f.slot == slots[0]}
    assert first == {f"{S.COLLECTIONS['fes']}/{products[1]}"}


# -----------------------------------------------------------------------------
# One store across a move, an RSS-like offset and a missing band
# -----------------------------------------------------------------------------
class _Fake(S.SeviriMat):
    """A small SEVIRI mission whose 'files' are made up in read()."""

    def __init__(self) -> None:
        super().__init__(8, "fes")
        self.name = "meteosat8_fes_test"
        self.resolutions = {"3km": ("IR_108", "VIS006"), "1km": ("HRV",)}
        self.grid = {"3km": (6, 6), "1km": (18, 18)}

    def keepbits(self, band: str) -> tuple[int, bool]:
        return 12, True

    def read(self, store, band, files, scratch):
        lon = 0.0 if files[0].path.endswith("a") else 41.5
        hrv = band == "HRV"
        n = 18 if hrv else 6
        # HRV: a narrower box (columns 4..15) to exercise the valid offset.
        x0, nx = (4, 12) if hrv else (0, n)
        step = 2.8e-5 if hrv else 8.4e-5
        nav = {
            "longitude_of_projection_origin": lon,
            "latitude_of_projection_origin": 0.0,
            "perspective_point_height": 35785831.0,
            "semi_major_axis": 6378169.0,
            "semi_minor_axis": 6356583.8,
            "sweep_angle_axis": 1,
            "subsatellite_lon": lon,
            "subsatellite_lat": 0.0,
            "satellite_actual_lon": lon + 0.1,
            "satellite_actual_lat": 1.0,
            "satellite_actual_distance": 42164000.0,
            "x_scale_factor": step,
            "x_add_offset": (x0 - (n - 1) / 2) * step,
            "y_scale_factor": -step,
            "y_add_offset": (n - 1) / 2 * step,
            "valid_ny": n,
            "valid_nx": nx,
            "valid_y0": 0,
            "valid_x0": x0,
        }
        values = np.full((n, nx), 280.0 + lon, dtype="f4")
        x = nav["x_add_offset"] + np.arange(nx) * step
        y = nav["y_add_offset"] - np.arange(n) * step
        start = float(files[0].slot + 10)
        line = np.linspace(700.0, 0.0, n).astype("f4")  # south to north: last row first
        scalars = {"cal_slope": 0.2, "cal_offset": -10.0, "radiance_type": 2.0}
        if hrv:
            scalars.update({"lower_south_line": 1.0, "lower_north_line": 12.0})
        return M.BandData({band: values}, nav, x, y, start, start + 720.0, line, scalars)


def test_one_store_across_a_move_with_a_band_missing(tmp_path):
    import icechunk
    import xarray as xr

    m = _Fake()
    lane = M.Lane(
        m,
        processes=1,
        scratch=str(tmp_path / "scratch"),
        storage_for=lambda p: icechunk.local_filesystem_storage(str(tmp_path / p.rsplit("/")[-1])),
        ledger_dir=tmp_path / "ledger",
    )
    s0 = to_seconds(dt.datetime(2016, 5, 1, 12))
    s1 = to_seconds(dt.datetime(2017, 3, 1, 12))
    files = [FileInfo(b, s0, "p/a", 1) for b in ("IR_108", "VIS006", "HRV")]
    files += [FileInfo(b, s1, "p/b", 1) for b in ("IR_108", "HRV")]  # VIS006 missing
    assert lane.write(files) == {"3km": 2, "1km": 2}
    lane.close()

    def open_(res):
        repo = icechunk.Repository.open(
            icechunk.local_filesystem_storage(
                str(tmp_path / f"meteosat8_seviri_fes_{res}.icechunk")
            )
        )
        return xr.open_zarr(repo.readonly_session("main").store, consolidated=False)

    ds = open_("3km")
    assert ds.sizes == {"t": 2, "y": 6, "x": 6}
    i0, i1 = (int(np.where(ds.t.values == np.datetime64(s, "s"))[0][0]) for s in (s0, s1))
    np.testing.assert_array_equal(ds["longitude_of_projection_origin"].values[[i0, i1]], [0, 41.5])
    assert M.scan_projection(ds, i1)["longitude_of_projection_origin"] == 41.5
    assert M.scan_projection(ds, i0)["sweep_angle_axis"] == "y"
    assert np.isnan(ds["VIS006"].isel(t=i1)).all()
    assert np.isfinite(ds["VIS006_time_start"].values[i0]) and np.isnan(
        ds["VIS006_time_start"].values[i1]
    )
    assert float(ds["IR_108"].isel(t=i1, y=0, x=0)) == pytest.approx(321.5)
    # Line times: the southern row (last) was scanned first.
    times = M.pixel_times(ds, i0, "IR_108").values
    assert times[-1] < times[0]
    assert (times[0] - times[-1]) / np.timedelta64(1, "s") == pytest.approx(700.0, abs=1e-3)

    hrv = open_("1km")
    c = M.scan_coordinates(hrv, 0)
    assert c["valid"] == (0, 4, 18, 12)
    assert np.isnan(c["x"].values[:4]).all() and np.isfinite(c["x"].values[4:16]).all()
    assert np.isnan(hrv["HRV"].isel(t=0).values[:, :4]).all()
    assert hrv["HRV_lower_north_line"].values[0] == 12
    assert np.isnan(hrv["HRV_upper_north_line"].values[0])


# -----------------------------------------------------------------------------
# A real RSS scan against satpy
# -----------------------------------------------------------------------------
@pytest.mark.integration
@pytest.mark.skipif(
    not os.environ.get("RUN_INTEGRATION"),
    reason="downloads from the EUMETSAT Data Store; set RUN_INTEGRATION=1 and the API key",
)
def test_a_real_rss_scan_matches_satpy(tmp_path):
    from satpy import Scene

    from planetary_datasets import config

    # The autouse fixture hides the developer's environment; load the key from the .env
    # (or the file PLANETARY_DATASETS_DOTENV names) for this test only.
    dotenv = os.environ.get("PLANETARY_DATASETS_DOTENV", str(config.REPO_ROOT / ".env"))
    config.load_config(env_file=dotenv)
    config.reset_config_cache()

    m = S.SeviriMat(11, "rss")
    store = m.source_store()
    day = dt.date(2026, 12, 20)
    files = m.list_files(store, m.day_prefixes(day, m.spans[-1]))
    first = min(f.slot for f in files)
    info = next(f for f in files if f.slot == first and f.band == "IR_108")
    nat = m.fetch(store, info.path, str(tmp_path))
    for band in ("IR_108", "HRV"):
        res = "1km" if band == "HRV" else "3km"
        d = S.read_native(nat, band, "rss", m.grid[res])
        scene = Scene([str(nat)], reader="seviri_l1b_native", reader_kwargs={"fill_disk": True})
        scene.load([band])
        ref = scene[band].values[::-1, ::-1][: m.grid[res][0]]
        y0, x0 = int(d.nav["valid_y0"]), int(d.nav["valid_x0"])
        ny, nx = d.arrays[band].shape
        np.testing.assert_array_equal(d.arrays[band], ref[y0 : y0 + ny, x0 : x0 + nx])
        xs, _ = scene[band].attrs["area"].get_proj_vectors()
        h = d.nav["perspective_point_height"]
        np.testing.assert_allclose(d.x, (xs[::-1] / h)[x0 : x0 + nx], rtol=0, atol=1e-8)
        assert np.isfinite(d.line_time).sum() > 0.8 * ny  # off-disk northern lines have none
