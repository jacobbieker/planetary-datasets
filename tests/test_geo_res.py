"""Offline tests for the per-resolution geostationary virtual stores (geo_res, h5_refs)."""

from __future__ import annotations

import bz2
import datetime as dt
import sys
from pathlib import Path

import numpy as np
import pytest
import xarray as xr

h5py = pytest.importorskip("h5py")
icechunk = pytest.importorskip("icechunk")
from obstore.store import LocalStore  # noqa: E402

from planetary_datasets.providers.virtualized import geo_res, h5_refs  # noqa: E402

N, C = 8, 4  # an 8x8 "full disk" in 4x4 chunks
SCALE, OFFSET = 0.5, -10.0
DAY = dt.datetime(2026, 12, 26, 12, 0)


def _goes_file(
    path: Path,
    rad: np.ndarray,
    *,
    contiguous: bool = False,
    skip_chunk=False,
    kappa0: float = 0.002,
    chunks=(C, C),
    lon: float = -75.0,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    kw = (
        {}
        if contiguous
        else {"chunks": chunks, "shuffle": True, "compression": "gzip", "compression_opts": 1}
    )
    with h5py.File(path, "w") as f:
        d = f.create_dataset("Rad", shape=(N, N), dtype="i2", fillvalue=4095, **kw)
        if skip_chunk:
            d[:C, C:] = rad[:C, C:]
            d[C:, :] = rad[C:, :]  # the top-left chunk is never written
        else:
            d[:] = rad
        d.attrs.update(
            {
                "scale_factor": np.float32(SCALE),
                "add_offset": np.float32(OFFSET),
                "_Unsigned": "true",
                "units": "mW m-2 sr-1 (cm-1)-1",
            }
        )
        q = f.create_dataset("DQF", shape=(N, N), dtype="i1", fillvalue=-1, **kw)
        q[:] = (rad % 3).astype("i1")
        t = f.create_dataset("t", data=np.float64(851558706.97))
        t.attrs["units"] = "seconds since 2000-01-01 12:00:00"
        f.create_dataset("kappa0", data=np.float32(kappa0))
        f.create_dataset("nominal_satellite_subpoint_lon", data=np.float32(lon - 0.2))
        f.create_dataset("nominal_satellite_subpoint_lat", data=np.float32(0.01))
        f.create_dataset("nominal_satellite_height", data=np.float32(35786.023))
        p = f.create_dataset("goes_imager_projection", data=np.int32(-2147483647))
        p.attrs.update(
            {
                "longitude_of_projection_origin": lon,
                "perspective_point_height": 35786023.0,
                "semi_major_axis": 6378137.0,
                "semi_minor_axis": 6356752.31414,
                "sweep_angle_axis": "x",
            }
        )
        for name in ("x", "y"):
            v = f.create_dataset(name, data=np.arange(N, dtype="i2"))
            v.attrs.update({"scale_factor": np.float32(1e-3), "add_offset": np.float32(-0.004)})


def _name(band: str, when: dt.datetime) -> str:
    s = f"{when:%Y%j%H%M}210"
    return (
        f"ABI-L1b-RadF/{when:%Y/%j/%H}/OR_ABI-L1b-RadF-M6{band}_G19_s{s}_e{when:%Y%j%H}"
        f"{when.minute + 9:02d}5290_c{when:%Y%j%H}{when.minute + 9:02d}5600.nc"
    )


class TinyGoes(geo_res.GoesMission):
    def __init__(self, src: Path) -> None:
        super().__init__(
            19, (geo_res.Generation(dt.datetime(2026, 1, 1), product="ABI-L1b-RadF/"),)
        )
        self.resolutions = {"2km": ("C13", "C14")}
        self.src = src
        self._url_prefix = f"file://{src}/"

    def source_store(self):
        return LocalStore(str(self.src))


def _opener(tmp_path: Path, src: Path):
    def open_(prefix: str):
        config = icechunk.RepositoryConfig.default()
        config.set_virtual_chunk_container(
            icechunk.VirtualChunkContainer(
                f"file://{src}/", icechunk.local_filesystem_store(str(src))
            )
        )
        storage = icechunk.local_filesystem_storage(str(tmp_path / prefix.rsplit("/", 1)[-1]))
        return icechunk.Repository.open_or_create(
            storage, config, authorize_virtual_chunk_access={f"file://{src}/": None}
        )

    return open_


def _decode(rad: np.ndarray) -> np.ndarray:
    out = rad.astype("u2").astype("f8") * SCALE + OFFSET
    return np.where(rad == 4095, np.nan, out)


def test_chunk_refs_match_h5py_and_prefetch_the_index(tmp_path):
    rng = np.random.default_rng(1)
    path = tmp_path / "b" / "f.nc"
    big = 256
    path.parent.mkdir()
    with h5py.File(path, "w") as f:
        d = f.create_dataset(
            "v",
            shape=(big, big),
            dtype="i2",
            chunks=(8, 8),
            shuffle=True,
            compression="gzip",
            fillvalue=-1,
        )
        d[:128] = rng.integers(0, 4000, (128, big))  # half the chunks are never written
    store = LocalStore(str(tmp_path / "b"))
    raw, f = h5_refs.open_remote(store, "f.nc", path.stat().st_size, head=4096, block=4096)
    with f:
        assert h5_refs.prefetch_chunk_index(raw, f["v"]) >= 2  # a multi-level B-tree
        refs = h5_refs.chunk_refs(raw, f["v"], prefetch=False)
        sig = h5_refs.signature(f["v"])
    with h5py.File(path, "r") as g:
        seen = {}
        g["v"].id.chunk_iter(lambda c: seen.__setitem__(c.chunk_offset, (c.byte_offset, c.size)))
    grid = big // 8
    assert refs.grid == (grid, grid) and refs.stored == len(seen) == grid * grid // 2
    for (r, c), (off, size) in seen.items():
        i = (r // 8) * grid + c // 8
        assert (refs.offsets[i], refs.lengths[i]) == (off, size)
    assert sig["filters"] == [[2, [2]], [1, [4]]] and sig["chunks"] == [8, 8]


def test_a_dataset_with_no_chunk_written_has_no_refs(tmp_path):
    # GK-2A publishes such files (ir087, 2026-12-28 17:40): the B-tree address is undefined.
    path = tmp_path / "b" / "f.nc"
    path.parent.mkdir()
    with h5py.File(path, "w") as f:
        f.create_dataset("v", shape=(64, 64), dtype="i2", chunks=(8, 8), compression="gzip")
    store = LocalStore(str(tmp_path / "b"))
    raw, f = h5_refs.open_remote(store, "f.nc", path.stat().st_size)
    with f:
        refs = h5_refs.chunk_refs(raw, f["v"])
    assert refs.grid == (8, 8) and refs.stored == 0


def test_remote_file_cache_reads_like_the_bytes_under_any_fetch_order(tmp_path):
    rng = np.random.default_rng(3)
    data = rng.integers(0, 256, 300_000, dtype=np.uint8).tobytes()
    (tmp_path / "f").write_bytes(data)
    raw = h5_refs.RemoteFile(LocalStore(str(tmp_path)), "f", len(data), head=1000, block=700)
    for _ in range(200):
        a = int(rng.integers(0, len(data) - 1))
        b = min(len(data), a + int(rng.integers(1, 20_000)))
        if rng.random() < 0.5:
            raw.fetch([(a, b), (max(0, a - 500), a + 10)])
        pos = int(rng.integers(0, len(data) - 1))
        n = int(rng.integers(1, 5000))
        raw.seek(pos)
        assert raw.read(n) == data[pos : pos + n]
    ends = [s + len(g) for s, g in zip(raw._starts, raw._segments)]
    assert all(e < s for e, s in zip(ends, raw._starts[1:]))  # disjoint, merged segments


def test_goes_scans_share_t_and_decode_like_the_source(tmp_path):
    src = tmp_path / "bucket"
    rng = np.random.default_rng(0)
    rads = {}
    slots = [DAY, DAY + dt.timedelta(minutes=10)]
    for i, when in enumerate(slots):
        for band in ("C13", "C14"):
            if band == "C14" and i == 1:
                continue  # C14 missing from the second scan
            rad = rng.integers(0, 4000, (N, N)).astype("i2")
            _goes_file(src / _name(band, when), rad, skip_chunk=(band == "C13" and i == 0))
            if band == "C13" and i == 0:
                rad[:C, :C] = 4095
            rads[(band, i)] = rad
    mission = TinyGoes(src)
    lane = geo_res.Lane(
        mission,
        processes=0,
        threads=2,
        scratch=str(tmp_path / "scr"),
        repo_opener=_opener(tmp_path / "stores", src),
        ledger_dir=tmp_path / "ledger",
    )
    gen = mission.live
    assert lane.backfill_day(gen, DAY.date()) == 2
    assert lane.backfill_day(gen, DAY.date()) == 0  # nothing new: resumes cleanly
    repo = lane.store("2km", gen).repo
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert list(ds.t.values) == [np.datetime64(s, "ns") for s in slots]
    np.testing.assert_allclose(ds.C13.isel(t=0).values, _decode(rads[("C13", 0)]))
    np.testing.assert_allclose(ds.C13.isel(t=1).values, _decode(rads[("C13", 1)]))
    np.testing.assert_allclose(ds.C14.isel(t=0).values, _decode(rads[("C14", 0)]))
    assert np.isnan(ds.C14.isel(t=1).values).all()
    np.testing.assert_array_equal(ds.C13_DQF.isel(t=1).values, rads[("C13", 1)] % 3)
    assert ds.C13_time.values[0] == np.datetime64("2026-12-26T12:05:06.970", "ms")
    assert np.isnan(ds.C14_kappa0.values[1])
    np.testing.assert_allclose(ds.x.values, np.arange(N) * 1e-3 - 0.004, rtol=1e-6)
    assert ds.C13.attrs["grid_mapping"] == "goes_imager_projection"
    lane.close()


def test_uncompressed_or_recoded_files_are_written_natively(tmp_path):
    src = tmp_path / "bucket"
    rng = np.random.default_rng(3)
    a = rng.integers(0, 4000, (N, N)).astype("i2")
    b = rng.integers(0, 4000, (N, N)).astype("i2")
    _goes_file(src / _name("C13", DAY), a)
    _goes_file(src / _name("C13", DAY + dt.timedelta(minutes=10)), b, contiguous=True)
    mission = TinyGoes(src)
    mission.resolutions = {"2km": ("C13",)}
    lane = geo_res.Lane(
        mission,
        processes=0,
        threads=1,
        scratch=str(tmp_path / "scr"),
        repo_opener=_opener(tmp_path / "stores", src),
    )
    assert lane.backfill_day(mission.live, DAY.date()) == 2
    ds = xr.open_zarr(
        lane.store("2km", mission.live).repo.readonly_session("main").store, consolidated=False
    )
    np.testing.assert_allclose(ds.C13.isel(t=1).values, _decode(b))
    np.testing.assert_allclose(ds.C13.isel(t=0).values, _decode(a))
    assert not list((tmp_path / "scr").glob("*.npy"))
    lane.close()


def test_of_two_copies_of_a_file_the_one_the_store_can_reference_is_written(tmp_path):
    import os

    src = tmp_path / "bucket"
    rng = np.random.default_rng(4)
    a, b, b2 = (rng.integers(0, 4000, (N, N)).astype("i2") for _ in range(3))
    later = DAY + dt.timedelta(minutes=10)
    _goes_file(src / _name("C13", DAY), a)
    _goes_file(src / _name("C13", later), b)
    copy = src / _name("C13", later).replace("_c2026", "_c2027")
    _goes_file(copy, b2, chunks=(2, N))  # the newer copy, in another chunking
    os.utime(copy, (2e9, 2e9))
    mission = TinyGoes(src)
    mission.resolutions = {"2km": ("C13",)}
    lane = geo_res.Lane(
        mission,
        processes=0,
        threads=1,
        scratch=str(tmp_path / "scr"),
        repo_opener=_opener(tmp_path / "stores", src),
    )
    assert lane.backfill_day(mission.live, DAY.date()) == 2
    ds = xr.open_zarr(
        lane.store("2km", mission.live).repo.readonly_session("main").store, consolidated=False
    )
    np.testing.assert_allclose(ds.C13.isel(t=1).values, _decode(b))
    lane.close()


def test_a_scan_on_another_grid_is_skipped_and_ledgered(tmp_path):
    src = tmp_path / "bucket"
    _goes_file(src / _name("C13", DAY), np.ones((N, N), "i2"))
    other = src / _name("C14", DAY)
    _goes_file(other, np.ones((N, N), "i2"))
    with h5py.File(other, "r+") as f:
        f["x"].attrs["scale_factor"] = np.float32(2e-3)
    mission = TinyGoes(src)
    lane = geo_res.Lane(
        mission,
        processes=0,
        threads=1,
        scratch=str(tmp_path / "scr"),
        repo_opener=_opener(tmp_path / "stores", src),
        ledger_dir=tmp_path / "ledger",
    )
    lane.backfill_day(mission.live, DAY.date())
    rows = (tmp_path / "ledger" / "goes19_abi_radf_2km.icechunk.skipped.tsv").read_text()
    # Whichever band started the store, the other one is the one left out.
    assert "navigation" in rows and rows.count("\n") == 1
    lane.close()


def test_live_waits_for_every_band_until_the_grace(tmp_path):
    src = tmp_path / "bucket"
    src.mkdir()
    mission = TinyGoes(src)
    lane = geo_res.Lane(
        mission,
        processes=0,
        threads=1,
        scratch=str(tmp_path / "scr"),
        repo_opener=_opener(tmp_path / "stores", src),
    )
    files = [
        geo_res.FileInfo("C13", geo_res.to_seconds(DAY), "a", 1),
        geo_res.FileInfo("C13", geo_res.to_seconds(DAY) + 600, "b", 1),
        geo_res.FileInfo("C14", geo_res.to_seconds(DAY) + 600, "c", 1),
    ]
    now = geo_res.to_seconds(DAY) + 1200
    # The first scan still lacks C14, so neither is written yet ...
    assert lane._ready(files, "2km", now) == []
    # ... until it is an hour old.
    assert len(lane._ready(files, "2km", now + 3600)) == 3


def test_goes_names_give_the_scan_minute():
    m = geo_res.GoesMission(19, ())
    band, slot, _ = m.parse_name(_name("C02", DAY + dt.timedelta(minutes=20)))
    assert band == "C02" and geo_res.from_seconds(slot) == DAY + dt.timedelta(minutes=20)
    assert m.parse_name(_name("C02", DAY).replace("_G19_", "_G18_")) is None
    g = geo_res.Gk2aMission()
    band, slot, _ = g.parse_name(
        "AMI/L1B/FD/202612/28/12/gk2a_ami_le1b_vi006_fd005ge_202612281210.nc"
    )
    assert band == "vi006" and geo_res.from_seconds(slot) == dt.datetime(2026, 12, 28, 12, 10)
    assert g.res_of("vi006") == "500m" and g.res_of("ir105") == "2km"
    assert g.store_prefix("2km", g.live) == "bkr/geo/virtualized/gk2a_ami_fd_2km.icechunk"


def test_himawari_bands_of_one_resolution_share_a_store(tmp_path, monkeypatch):
    from planetary_datasets.providers.virtualized import himawari_hsd as hh

    sys.path.insert(
        0, str(Path(__file__).resolve().parents[1] / "packages" / "himawari-hsd" / "tests")
    )
    from hsd_fixtures import INFRARED, hsd

    grid = 20
    for b in (13, 14):
        monkeypatch.setitem(hh.BAND_GRID, b, grid)
    monkeypatch.setitem(hh._CFAC, grid, 20466275)
    src = tmp_path / "bucket"
    lines = grid // hh.SEGMENTS
    rng = np.random.default_rng(5)
    expected = {}
    for band in (13, 14):
        slot = src / hh.PRODUCT / f"{DAY:%Y/%m/%d/%H%M}"
        slot.mkdir(parents=True, exist_ok=True)
        counts_all = []
        for seg in range(1, 11):
            if band == 14 and seg == 3:
                counts_all.append(None)
                continue  # one segment never arrived
            counts = rng.integers(100, 4000, (lines, grid)).astype("u2")
            counts_all.append(counts)
            raw = hsd(counts, INFRARED, segment=seg, first_line=1 + (seg - 1) * lines)
            name = f"HS_H09_{DAY:%Y%m%d_%H%M}_B{band:02d}_FLDK_R20_S{seg:02d}10.DAT.bz2"
            (slot / name).write_bytes(bz2.compress(raw))
        expected[band] = counts_all
    mission = geo_res.HimawariMission(
        "himawari9", (geo_res.Generation(dt.datetime(2026, 1, 1), product=hh.PRODUCT),)
    )
    mission.resolutions = {"2km": ("B13", "B14")}
    mission._url_prefix = f"file://{src}/"
    monkeypatch.setattr(mission, "source_store", lambda: LocalStore(str(src)))
    lane = geo_res.Lane(
        mission,
        processes=0,
        threads=1,
        scratch=str(tmp_path / "scr"),
        repo_opener=_opener(tmp_path / "stores", src),
    )
    assert lane.backfill_day(mission.live, DAY.date()) == 1
    ds = xr.open_zarr(
        lane.store("2km", mission.live).repo.readonly_session("main").store, consolidated=False
    )
    assert ds.B13.shape == (1, grid, grid) and ds.B13.attrs["units"] == "K"
    b13 = ds.B13.isel(t=0).values
    assert np.isfinite(b13).all() and 150 < np.nanmin(b13) < np.nanmax(b13) < 400
    b14 = ds.B14.isel(t=0).values
    assert np.isnan(b14[2 * lines : 3 * lines]).all() and np.isfinite(b14[: 2 * lines]).all()
    # The position comes from one segment's header (the fixture fills only block 3's origin).
    assert ds.longitude_of_projection_origin.values.tolist() == [140.7]


def test_himawari8_generation_and_its_ten_segment_files(tmp_path, monkeypatch):
    from planetary_datasets.providers.virtualized import himawari_hsd as hh

    sys.path.insert(
        0, str(Path(__file__).resolve().parents[1] / "packages" / "himawari-hsd" / "tests")
    )
    from hsd_fixtures import INFRARED, hsd

    mission = geo_res.MISSIONS["himawari8"]()
    assert mission.bucket == "noaa-himawari8"
    (gen,) = mission.generations  # retired: one dated generation, none live
    assert gen.suffix == "_2019-12-09"
    assert (gen.start, gen.end) == (dt.datetime(2019, 12, 9, 18, 10), dt.datetime(2025, 11, 27))
    assert gen.days(dt.date(2026, 12, 31))[-1] == dt.date(2025, 11, 26)
    assert (
        mission.store_prefix("500m", gen)
        == "bkr/geo/virtualized/himawari8_ahi_fldk_hsd_500m_2019-12-09.icechunk"
    )

    grid = 20
    monkeypatch.setitem(hh.BAND_GRID, 13, grid)
    monkeypatch.setitem(hh._CFAC, grid, 20466275)
    lines = grid // hh.SEGMENTS
    src = tmp_path / "bucket"
    day = dt.datetime(2019, 12, 9)
    rng = np.random.default_rng(8)
    for hhmm in ("1720", "1810"):
        slot = src / hh.PRODUCT / f"{day:%Y/%m/%d}/{hhmm}"
        slot.mkdir(parents=True)
        for seg in range(1, 11):
            counts = rng.integers(100, 4000, (lines, grid)).astype("u2")
            raw = hsd(counts, INFRARED, segment=seg, first_line=1 + (seg - 1) * lines)
            name = f"HS_H08_{day:%Y%m%d}_{hhmm}_B13_FLDK_R20_S{seg:02d}10.DAT.bz2"
            (slot / name).write_bytes(bz2.compress(raw))
        # The whole-disk archive copy of the same scan, and Himawari-9's name: not this era.
        whole = hsd(np.ones((grid, grid), "u2"), INFRARED, segment=1, first_line=1)
        (slot / f"HS_H08_{day:%Y%m%d}_{hhmm}_B13_FLDK_R20_S0101.DAT.bz2").write_bytes(
            bz2.compress(whole)
        )
        (slot / f"HS_H09_{day:%Y%m%d}_{hhmm}_B13_FLDK_R20_S0110.DAT.bz2").write_bytes(b"")
    mission.resolutions = {"2km": ("B13",)}
    mission._url_prefix = f"file://{src}/"
    monkeypatch.setattr(mission, "source_store", lambda: LocalStore(str(src)))
    lane = _lane(mission, tmp_path, src)
    # 17:20 is before the generation (a partial scan in the bucket); 18:10 is its first.
    assert lane.backfill_day(gen, day.date()) == 1
    ds = xr.open_zarr(
        lane.store("2km", gen).repo.readonly_session("main").store, consolidated=False
    )
    assert ds.t.values.astype("datetime64[ns]").tolist() == [1575915000 * 10**9]  # 18:10
    assert ds.B13.encoding["chunks"] == (1, lines, grid)
    b13 = ds.B13.isel(t=0).values
    assert np.isfinite(b13).all() and 150 < b13.min() < b13.max() < 400
    lane.close()


def _lane(mission, tmp_path, src, **kw):
    return geo_res.Lane(
        mission,
        processes=0,
        threads=1,
        scratch=str(tmp_path / "scr"),
        repo_opener=_opener(tmp_path / "stores", src),
        **kw,
    )


def test_a_move_of_the_satellite_stays_in_one_store_with_each_scans_position(tmp_path):
    src = tmp_path / "bucket"
    rng = np.random.default_rng(6)
    later = DAY + dt.timedelta(minutes=10)
    for when, lon in ((DAY, -89.5), (later, -75.0)):
        for band in ("C13", "C14"):
            _goes_file(src / _name(band, when), rng.integers(0, 4000, (N, N)).astype("i2"), lon=lon)
    mission = TinyGoes(src)
    lane = _lane(mission, tmp_path, src, ledger_dir=tmp_path / "ledger")
    assert lane.backfill_day(mission.live, DAY.date()) == 2
    assert not (tmp_path / "ledger").exists()  # nothing skipped for the move
    ds = xr.open_zarr(
        lane.store("2km", mission.live).repo.readonly_session("main").store, consolidated=False
    )
    np.testing.assert_array_equal(ds.longitude_of_projection_origin.values, [-89.5, -75.0])
    np.testing.assert_allclose(ds.nominal_satellite_subpoint_lon.values, [-89.7, -75.2], atol=1e-5)
    np.testing.assert_allclose(ds.nominal_satellite_height.values, 35786.023, rtol=1e-6)
    assert ds.perspective_point_height.dims == ("t",)
    assert ds.longitude_of_projection_origin.attrs["units"] == "degrees_east"
    proj = ds.goes_imager_projection.attrs
    assert proj["longitude_of_projection_origin"] == -75.0  # the newest scan's
    assert "per-scan" not in proj["comment"] and "longitude_of_projection_origin" in proj["comment"]
    assert geo_res.scan_projection(ds, 0)["longitude_of_projection_origin"] == -89.5
    assert geo_res.scan_projection(ds, 1)["sweep_angle_axis"] == "x"
    lane.close()


def test_rows_written_without_a_position_get_it_filled_from_their_files(tmp_path):
    src = tmp_path / "bucket"
    for when, lon in ((DAY, -89.5), (DAY + dt.timedelta(minutes=10), -75.0)):
        for band in ("C13", "C14"):
            _goes_file(src / _name(band, when), np.ones((N, N), "i2"), lon=lon)

    class Older(TinyGoes):  # the code before positions were kept
        orbit_attrs = {}

    old = _lane(Older(src), tmp_path, src)
    assert old.backfill_day(old.mission.live, DAY.date()) == 2
    old.close()
    mission = TinyGoes(src)
    lane = _lane(mission, tmp_path, src)
    assert lane.store("2km", mission.live).missing_orbits() == {
        geo_res.to_seconds(DAY),
        geo_res.to_seconds(DAY) + 600,
    }
    assert lane.fill_orbits(mission.live) == 2
    assert lane.fill_orbits(mission.live) == 0
    ds = xr.open_zarr(
        lane.store("2km", mission.live).repo.readonly_session("main").store, consolidated=False
    )
    np.testing.assert_array_equal(ds.longitude_of_projection_origin.values, [-89.5, -75.0])
    assert ds.goes_imager_projection.attrs["longitude_of_projection_origin"] == -75.0
    lane.close()


def test_a_codec_change_still_needs_its_own_generation(tmp_path):
    src = tmp_path / "bucket"
    rng = np.random.default_rng(7)
    for k in range(geo_res.MAX_RECODED + 2):
        when = DAY + dt.timedelta(minutes=10 * k)
        _goes_file(
            src / _name("C13", when),
            rng.integers(0, 4000, (N, N)).astype("i2"),
            chunks=(C, C) if k == 0 else (2, N),
        )
    mission = TinyGoes(src)
    mission.resolutions = {"2km": ("C13",)}
    lane = _lane(mission, tmp_path, src)
    with pytest.raises(geo_res.GenerationMismatch):
        lane.backfill_day(mission.live, DAY.date())
    lane.close()
    # The archive's own splits: codecs, chunk shapes and Reproc stay; position-only ones went.
    suffixes = {
        name: [g.suffix for g in geo_res.MISSIONS[name]().generations]
        for name in ("goes16", "goes17", "goes18", "goes19")
    }
    assert suffixes == {
        "goes16": ["_2017-02-28", "_2017-12-17", "_2025-01-01"],
        "goes17": ["_2018-08-28", "_2019-02-14", "_2022-01-01"],
        "goes18": ["_2022-07-28", "_2023-03-27", "_2026-07-09", ""],
        "goes19": ["_2024-10-10", "_2026-07-09", ""],
    }


def test_hsd_headers_give_the_scan_position():
    import struct

    from planetary_datasets.providers.virtualized import himawari_hsd as hh

    _blocks = hh._codec()._blocks
    sys.path.insert(
        0, str(Path(__file__).resolve().parents[1] / "packages" / "himawari-hsd" / "tests")
    )
    from hsd_fixtures import INFRARED, hsd

    raw = bytearray(hsd(np.ones((2, 4), "u2"), INFRARED, segment=1, first_line=1))
    endian = ">" if raw[5] == 1 else "<"
    blocks = _blocks(bytes(raw), endian)
    struct.pack_into(endian + "ddd", raw, blocks[3][0] + 27, 42164.0, 6378.137, 6356.7523)
    struct.pack_into(endian + "ddddd", raw, blocks[4][0] + 11, 140.69, 0.02, 42165.5, 140.68, 0.03)
    orbit = geo_res.hsd_orbit(bytes(raw))
    assert orbit["longitude_of_projection_origin"] == 140.7
    assert orbit["perspective_point_height"] == pytest.approx(35785863.0)
    assert orbit["semi_minor_axis"] == pytest.approx(6356752.3)
    assert orbit["satellite_subpoint_lon"] == 140.69
    assert orbit["satellite_distance_from_earth_center"] == pytest.approx(42165500.0)
    assert orbit["nadir_lat"] == 0.03


def test_gk2a_y_runs_north_to_south_like_the_file_rows():
    """Line 1 of a GK-2A file is the northern edge (LFAC < 0); lines count from 1."""
    from types import SimpleNamespace

    g = geo_res.Gk2aMission()
    n = 5500
    parsed = SimpleNamespace(
        scalars={
            "nav_cfac": 20425338.90333935,
            "nav_coff": 2750.5,
            "nav_lfac": -20425338.90333935,
            "nav_loff": 2750.5,
        },
        navigation={
            "n": n,
            "earth_equatorial_radius": 6378137.0,
            "earth_polar_radius": 6356752.3,
            "nominal_satellite_height": 42164000.0,
            "sub_longitude": np.deg2rad(128.2),
        },
    )
    c = g.coords("2km", parsed, None)
    y, x = c["y"][0], c["x"][0]
    assert y[0] > 0 > y[-1] and np.all(np.diff(y) < 0)
    assert x[0] < 0 < x[-1]
    np.testing.assert_allclose(y, -x, rtol=0, atol=1e-12)
    # Lines count from 1: the grid is symmetric, and its edge pixel centres match satpy's
    # (gk2a_2000m: +-5510020.9 m; within 10 m, the height used here is rounded).
    np.testing.assert_allclose(y, -y[::-1], rtol=0, atol=1e-12)
    np.testing.assert_allclose(x[-1] * 35785831.0, 5510020.9, rtol=0, atol=10.0)
