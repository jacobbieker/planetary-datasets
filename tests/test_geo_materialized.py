"""Materialised per-resolution geostationary stores: layout, navigation, timing, holes."""

from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Any

import icechunk
import numpy as np
import pytest
import xarray as xr

from planetary_datasets.common.store import bitround
from planetary_datasets.providers.geo import keepbits as kb
from planetary_datasets.providers.geo import materialized as M
from planetary_datasets.providers.virtualized.geo_res import FileInfo, Generation, to_seconds

DAY0 = dt.datetime(2026, 1, 1)
NY, NX = 8, 10


class FakeMission(M.MatMission):
    """Two bands at "2km" on an 8 x 10 grid, from a dict of synthetic scans."""

    name = "goes19"  # keepbits family abi: provisional
    store_name = "fake_imager"
    title = "fake imager"
    platform = "FAKE-1"
    instrument = "FAKE"
    resolutions = {"2km": ("B1", "B2")}
    grid = {"2km": (NY, NX)}
    spans = (Generation(DAY0, None, "", "P/"),)
    projection_name = "fake_projection"
    line_times = True
    line_time_method = "exact per line (synthetic)"
    band_scalars = {"gain": {"units": "1"}}

    def __init__(self, scans: dict[int, dict[str, dict[str, Any]]]) -> None:
        self.scans = scans
        self.bucket = "fake"

    def source_store(self) -> Any:
        return None

    def band_attrs(self, band: str) -> dict[str, Any]:
        return {"units": "K", "long_name": f"band {band}"}

    def nominal_nav(self, res: str) -> dict[str, float]:
        return dict(self._nav(0.0, NY, NX, 0, 0))

    @staticmethod
    def _nav(lon: float, ny: int, nx: int, y0: int, x0: int) -> dict[str, float]:
        return {
            "longitude_of_projection_origin": lon,
            "perspective_point_height": 35786023.0,
            "semi_major_axis": 6378137.0,
            "semi_minor_axis": 6356752.31414,
            "sweep_angle_axis": 1,
            "subsatellite_lon": lon + 0.01,
            "subsatellite_lat": 0.02,
            "cfac": 1000.0,
            "lfac": -1000.0,
            "coff": nx / 2 + 0.5,
            "loff": ny / 2 + 0.5,
            "valid_ny": ny,
            "valid_nx": nx,
            "valid_y0": y0,
            "valid_x0": x0,
        }

    def coordinates(self, res: str, nav: dict[str, float]) -> tuple[np.ndarray, np.ndarray]:
        x = M.cgms_angles(int(nav["valid_nx"]), nav["coff"], nav["cfac"])
        y = M.cgms_angles(int(nav["valid_ny"]), nav["loff"], nav["lfac"])
        return x, y

    def list_files(self, store: Any, prefixes: Any) -> list[FileInfo]:
        return [
            FileInfo(band, slot, f"P/{slot}/{band}", 1)
            for slot, bands in self.scans.items()
            for band in bands
        ]

    def day_prefixes(self, day: dt.date, span: Generation) -> list[str]:
        return ["P/"]

    def read(self, store: Any, band: str, files: list[FileInfo], scratch: str) -> M.BandData:
        spec = self.scans[files[0].slot][band]
        if spec.get("fail"):
            raise ValueError("corrupt file")
        nav = self._nav(spec["lon"], spec["ny"], spec["nx"], spec["y0"], spec["x0"])
        values = spec["values"].astype(np.float32)
        x, y = self.coordinates("2km", nav)
        start = float(files[0].slot + 20)
        return M.BandData(
            {band: values.copy()},
            nav,
            x,
            y,
            start,
            start + 500.0,
            line_time=np.linspace(0, 500, spec["ny"], dtype="float32"),
            scalars={"gain": spec.get("gain", 1.0)},
        )


def _scan(lon=0.0, ny=NY, nx=NX, y0=0, x0=0, seed=0, **kw) -> dict[str, Any]:
    rng = np.random.default_rng(seed)
    return {
        "lon": lon,
        "ny": ny,
        "nx": nx,
        "y0": y0,
        "x0": x0,
        "values": 200 + 100 * rng.random((ny, nx)),
        **kw,
    }


def _slot(minutes: int) -> int:
    return to_seconds(DAY0 + dt.timedelta(minutes=minutes))


def _lane(mission: FakeMission, tmp_path: Path, batch: int = 2) -> M.Lane:
    def storage_for(prefix: str) -> Any:
        return icechunk.local_filesystem_storage(str(tmp_path / prefix.rsplit("/", 1)[-1]))

    return M.Lane(
        mission,
        processes=1,
        scratch=str(tmp_path / "scratch"),
        storage_for=storage_for,
        ledger_dir=tmp_path / "ledger",
        batch_scans=batch,
    )


def _open(tmp_path: Path) -> xr.Dataset:
    repo = icechunk.Repository.open(
        icechunk.local_filesystem_storage(str(tmp_path / "fake_imager_2km.icechunk"))
    )
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False)


def test_one_store_through_a_move_a_grid_change_and_a_band_set_change(tmp_path):
    scans = {
        _slot(0): {"B1": _scan(seed=1), "B2": _scan(seed=2)},
        # The satellite moved: same store, its own projection origin.
        _slot(10): {"B1": _scan(lon=9.5, seed=3), "B2": _scan(lon=9.5, seed=4)},
        # A narrower grid one column in: padded with NaN, valid shape and offset recorded.
        _slot(20): {"B1": _scan(nx=NX - 2, x0=1, seed=5), "B2": _scan(nx=NX - 2, x0=1, seed=6)},
        # B2 is not in this era's band set.
        _slot(30): {"B1": _scan(seed=7)},
    }
    mission = FakeMission(scans)
    lane = _lane(mission, tmp_path)
    assert lane.write(mission.list_files(None, [])) == {"2km": 4}
    ds = _open(tmp_path)
    order = np.argsort(ds.t.values)
    ds = ds.isel(t=order)
    assert ds["B1"].shape == (4, NY, NX)
    assert ds["B1"].encoding["chunks"] == (1, NY, NX)
    assert ds["B1"].attrs["bitround_keepbits"] == kb.PROVISIONAL_KEEPBITS
    assert ds["B1"].attrs["bitround_provisional"] is True

    # Values are the source's, bit-rounded.
    want = bitround(scans[_slot(0)]["B1"]["values"].astype("f4"), kb.PROVISIONAL_KEEPBITS)
    np.testing.assert_array_equal(ds["B1"].isel(t=0).values, want)

    # The move: per-scan projection.
    assert ds["longitude_of_projection_origin"].values.tolist() == [0.0, 9.5, 0.0, 0.0]
    assert M.scan_projection(ds, 1)["longitude_of_projection_origin"] == 9.5
    assert M.scan_projection(ds, 1)["sweep_angle_axis"] == "y"

    # The grid change: padded, with the valid region and its own coordinates.
    narrow = ds["B1"].isel(t=2).values
    assert np.isnan(narrow[:, 0]).all() and np.isnan(narrow[:, -1]).all()
    np.testing.assert_array_equal(
        narrow[:, 1:-1],
        bitround(scans[_slot(20)]["B1"]["values"].astype("f4"), kb.PROVISIONAL_KEEPBITS),
    )
    assert int(ds["valid_nx"][2]) == NX - 2 and int(ds["valid_x0"][2]) == 1
    c = M.scan_coordinates(ds, 2)
    assert np.isnan(c["x"].values[0]) and np.isnan(c["x"].values[-1])
    np.testing.assert_allclose(c["x"].values[1:-1], M.cgms_angles(NX - 2, (NX - 2) / 2 + 0.5, 1000))
    # Elsewhere the scan's coordinates are the nominal ones.
    np.testing.assert_allclose(M.scan_coordinates(ds, 0)["x"].values, ds["x"].values)

    # The band-set change: B2 is NaN there, and its timing says it is absent.
    assert np.isnan(ds["B2"].isel(t=3).values).all()
    assert np.isnat(ds["B2_time_start"].values[3])
    assert np.isfinite(ds["B2_gain"].values[:3]).all() and np.isnan(ds["B2_gain"].values[3])


def test_timing_and_pixel_times(tmp_path):
    scans = {_slot(0): {"B1": _scan(), "B2": _scan(seed=2)}}
    mission = FakeMission(scans)
    _lane(mission, tmp_path).write(mission.list_files(None, []))
    ds = _open(tmp_path)
    start = np.datetime64(DAY0 + dt.timedelta(seconds=20), "ns")
    assert ds["B1_time_start"].values[0] == start
    assert ds["time_start"].values[0] == start
    assert ds["time_end"].values[0] == start + np.timedelta64(500, "s")
    times = M.pixel_times(ds, 0, "B1")
    assert times.dims == ("y",)
    assert times.values[0] == start
    assert times.values[-1] == start + np.timedelta64(500, "s")
    per_pixel = M.pixel_times(ds, 0, "B1", per_pixel=True)
    assert per_pixel.shape == (NY, NX) and per_pixel.chunks is not None


def test_pixel_times_interpolate_without_line_times(tmp_path):
    scans = {_slot(0): {"B1": _scan(), "B2": _scan(seed=2)}}
    mission = FakeMission(scans)
    mission.line_times = False
    _lane(mission, tmp_path).write(mission.list_files(None, []))
    ds = _open(tmp_path)
    t = M.pixel_times(ds, 0, "B1").values
    assert (np.diff(t) > np.timedelta64(0, "s")).all()
    start = np.datetime64(DAY0 + dt.timedelta(seconds=20), "ns")
    assert start < t[0] < t[-1] < start + np.timedelta64(500, "s")


def test_failed_scan_is_a_hole_refilled_in_place_and_written_scans_are_skipped(tmp_path):
    scans = {
        _slot(0): {"B1": _scan(fail=True), "B2": _scan(fail=True)},
        _slot(10): {"B1": _scan(seed=3), "B2": _scan(seed=4)},
    }
    mission = FakeMission(scans)
    lane = _lane(mission, tmp_path)
    assert lane.write(mission.list_files(None, [])) == {"2km": 1}
    ledger = (tmp_path / "ledger" / "fake_imager_2km.icechunk.skipped.tsv").read_text()
    assert "corrupt file" in ledger
    ds = _open(tmp_path)
    assert ds.sizes["t"] == 2 and np.isnan(ds["B1"].isel(t=0).values).all()

    # The file is fixed upstream: the next pass refills the same row and adds none.
    scans[_slot(0)] = {"B1": _scan(seed=1), "B2": _scan(seed=2)}
    lane = _lane(mission, tmp_path)
    assert lane.write(mission.list_files(None, [])) == {"2km": 1}
    assert lane.write(mission.list_files(None, [])) == {}
    ds = _open(tmp_path)
    assert ds.sizes["t"] == 2
    row = int(np.flatnonzero(ds.t.values == np.datetime64(DAY0, "ns"))[0])
    assert np.isfinite(ds["B1"].isel(t=row).values).all()


def test_a_band_on_another_grid_than_its_scan_is_not_written(tmp_path):
    scans = {_slot(0): {"B1": _scan(), "B2": _scan(nx=NX - 2, x0=1)}}
    mission = FakeMission(scans)
    _lane(mission, tmp_path).write(mission.list_files(None, []))
    ds = _open(tmp_path)
    # A tie between the two grids: the first band's is the scan's.
    assert np.isfinite(ds["B1"].isel(t=0).values).all()
    assert np.isnan(ds["B2"].isel(t=0).values).all()
    assert np.isnat(ds["B2_time_start"].values[0])
    ledger = (tmp_path / "ledger" / "fake_imager_2km.icechunk.skipped.tsv").read_text()
    assert "differs from the scan's" in ledger


def test_live_waits_for_every_band_until_grace():
    mission = FakeMission({})
    lane = M.Lane.__new__(M.Lane)
    lane.mission = mission
    now = _slot(30)
    scans = {
        _slot(0): {"B1": [1], "B2": [1]},
        _slot(10): {"B1": [1]},
        _slot(20): {"B1": [1], "B2": [1]},
    }
    assert list(lane._ready(scans, "2km", now)) == [_slot(0)]
    late = now + int(mission.grace.total_seconds())
    assert list(lane._ready(scans, "2km", late)) == [_slot(0), _slot(10), _slot(20)]


def test_bitround_rows_matches_bitround_and_bounds_the_error():
    rng = np.random.default_rng(0)
    values = (180 + 150 * rng.random((1500, 37))).astype("f4")
    values[3, 4] = np.nan
    out = M.bitround_rows(values.copy(), 14)
    np.testing.assert_array_equal(out, bitround(values, 14))
    err = np.nanmax(np.abs(out - values))
    assert err <= 330 * 2.0**-15


def test_place_pads_and_refuses_what_does_not_fit():
    a = np.ones((2, 3), "f4")
    out = M.place(a, (4, 5), 1, 2, np.nan)
    assert np.isfinite(out).sum() == 6 and out[1, 2] == 1
    assert M.place(a, (2, 3), 0, 0, np.nan) is a
    with pytest.raises(ValueError):
        M.place(a, (4, 5), 3, 0, np.nan)


def test_abi_coordinates_match_the_l1b_grid():
    g = M.GoesMat(19, (Generation(DAY0),))
    nav = g.nominal_nav("2km")
    x, y = g.coordinates("2km", nav)
    assert len(x) == 5424 and x[0] == pytest.approx(-0.151844) and y[0] == pytest.approx(0.151844)
    assert x[-1] == pytest.approx(0.151844, abs=1e-6)
    assert g.store_prefix("2km") == "bkr/geo/materialized/goes19_abi_radf_2km.icechunk"


def test_keepbits_table_is_all_that_changes(monkeypatch):
    monkeypatch.setitem(kb.KEEPBITS, "abi", {"C13": 13})
    assert kb.keepbits_for("goes19", "C13") == (13, False)
    assert kb.keepbits_for("goes16", "C02") == (kb.PROVISIONAL_KEEPBITS, True)
    assert kb.family("himawari8") == "ahi" and kb.family("gk2a") == "ami"


@pytest.mark.integration
def test_goes19_one_real_scan(tmp_path):
    """One real GOES-19 2 km scan from the NOAA bucket (network)."""
    mission = M.get_mission("goes19")

    def storage_for(prefix: str) -> Any:
        return icechunk.local_filesystem_storage(str(tmp_path / prefix.rsplit("/", 1)[-1]))

    lane = M.Lane(
        mission,
        processes=1,
        scratch=str(tmp_path / "s"),
        storage_for=storage_for,
        resolutions=["2km"],
        max_scans_per_day=1,
    )
    day = dt.date(2026, 12, 26)
    span = next(s for s in mission.spans if s.contains_slot(to_seconds(dt.datetime(2026, 12, 26))))
    assert lane.backfill_day(span, day) == 1
    repo = icechunk.Repository.open(
        icechunk.local_filesystem_storage(str(tmp_path / "goes19_abi_radf_2km.icechunk"))
    )
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    c13 = ds["C13"].isel(t=0).values
    assert np.isfinite(c13).mean() > 0.6
    assert 0 < np.nanmin(c13) < np.nanmax(c13) < 200


def test_mask_space_matches_satpy_geostationary_mask():
    satpy_utils = pytest.importorskip("satpy.readers.core.utils")
    pyresample = pytest.importorskip("pyresample")
    n = 550
    h, a, b = 35785863.0, 6378137.0, 6356752.3
    angles = M.cgms_angles(n, n / 2 + 0.5, 20466275 / 10)
    ext = angles[-1] * h + (angles[1] - angles[0]) * h / 2
    area = pyresample.geometry.AreaDefinition(
        "a",
        "a",
        "a",
        {"proj": "geos", "h": h, "a": a, "b": b, "lon_0": 140.7},
        n,
        n,
        (-ext, -ext, ext, ext),
    )
    want = np.asarray(satpy_utils.get_geostationary_mask(area))
    values = np.ones((n, n), "f4")
    nav = {"semi_major_axis": a, "semi_minor_axis": b, "perspective_point_height": h}
    M.mask_space(values, angles, -angles, nav)
    np.testing.assert_array_equal(np.isfinite(values), want)
