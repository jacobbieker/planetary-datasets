"""MTG-I FCI L1c in the materialised geostationary stores, with stubbed Data Store files."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import h5py
import icechunk
import numpy as np
import pytest
import xarray as xr

from planetary_datasets.providers.geo import fci
from planetary_datasets.providers.geo import materialized as M

N = 8  # rows = columns of the tiny 2 km test grid
SCALE, OFFSET = np.float32(0.05), np.float32(-10.0)
VC, A, B, C1, C2 = 952.0, 0.9995, 0.2, 1.19104e-5, 1.43877
T0 = 851601600.0  # 2026-12-26 12:00:00, seconds since 2000-01-01


def product_id(slot: dt.datetime, processed: str = "20261226120251", env: str = "OPE") -> str:
    rc = slot.hour * 6 + slot.minute // 10 + 1
    s = slot + dt.timedelta(seconds=3)
    return (
        "W_XX-EUMETSAT-Darmstadt,IMG+SAT,MTI1+FCI-1C-RRAD-FDHSI-FD--x-x---x_C_EUMT_"
        f"{processed}_IDPFI_{env}_{s:%Y%m%d%H%M%S}_{s + dt.timedelta(minutes=9):%Y%m%d%H%M%S}"
        f"_N__O_{rc:04d}_0000"
    )


def write_chunk(
    path: Path, rows: tuple[int, int], counts: np.ndarray, t0: float, ssp_lon: float = -0.2
) -> None:
    """A two-band FCI L1c chunk (ir_105 on the 2 km grid), rows 1-based from the south."""
    with h5py.File(path, "w") as f:
        proj = f.create_dataset("data/mtg_geos_projection", data=0)
        for k, v in {
            "longitude_of_projection_origin": 0.0,
            "latitude_of_projection_origin": 0.0,
            "perspective_point_height": 35786400.0,
            "semi_major_axis": 6378137.0,
            "semi_minor_axis": 6356752.31424518,
        }.items():
            proj.attrs[k] = np.array([v])
        proj.attrs["sweep_angle_axis"] = np.array(["y"], dtype=object)
        nvec = 4
        f["index"] = np.arange(100, 100 + nvec, dtype="u2")
        f["time"] = t0 + np.arange(nvec, dtype="f8") * 10.0
        f["state/platform/subsatellite_longitude"] = np.full(nvec, ssp_lon, "f4")
        f["state/platform/subsatellite_latitude"] = np.zeros(nvec, "f4")
        f["state/platform/platform_altitude"] = np.full(nvec, 35795440.0, "f4")
        f["state/celestial/earth_sun_distance"] = np.full(nvec, 149597870.7, "f4")
        f["data/ir_105/central_wavelength_actual"] = np.float32(10.5)
        g = f.create_group("data/ir_105/measured")
        er = g.create_dataset("effective_radiance", data=counts.astype("u2"))
        er.attrs["scale_factor"] = np.array([SCALE])
        er.attrs["add_offset"] = np.array([OFFSET])
        er.attrs["valid_range"] = np.array([0, 4095], dtype="u2")
        er.attrs["_FillValue"] = np.array([65535], dtype="u2")
        g["start_position_row"] = np.uint16(rows[0])
        g["end_position_row"] = np.uint16(rows[1])
        g["start_position_column"] = np.uint16(1)
        g["end_position_column"] = np.uint16(N)
        sx = -0.1 / N
        x = g.create_dataset("x", data=np.arange(1, N + 1, dtype="i2"))
        x.attrs["scale_factor"] = np.array([sx])
        x.attrs["add_offset"] = np.array([0.05 - sx / 2])
        y = g.create_dataset("y", data=np.arange(rows[0], rows[1] + 1, dtype="i2"))
        y.attrs["scale_factor"] = np.array([-sx])
        y.attrs["add_offset"] = np.array([-0.05 + sx / 2])
        # Row r of the chunk was seen at vector r % nvec (whole row at once).
        imap = (100 + (np.arange(counts.shape[0]) % nvec))[:, None].repeat(N, 1)
        g["index_map"] = imap.astype("u2")
        for k, v in {
            "radiance_to_bt_conversion_coefficient_wavenumber": VC,
            "radiance_to_bt_conversion_coefficient_a": A,
            "radiance_to_bt_conversion_coefficient_b": B,
            "radiance_to_bt_conversion_constant_c1": C1,
            "radiance_to_bt_conversion_constant_c2": C2,
            "radiance_unit_conversion_coefficient": 0.09,
            "channel_effective_solar_irradiance": 9.96921e36,
        }.items():
            g[k] = np.float32(v)


def bt(counts: np.ndarray) -> np.ndarray:
    rad = counts.astype("f4") * SCALE + OFFSET
    return np.float32(C2 * VC) / (
        np.float32(A) * np.log(1 + np.float32(C1) * np.float32(VC) ** 3 / rad)
    ) - np.float32(B / A)


@pytest.fixture
def mission(monkeypatch) -> fci.FciMat:
    monkeypatch.setitem(fci.FCI_GRID, "2km", (N, -0.1 / N, 0.05 + 0.1 / N / 2))
    m = fci.FciMat(1, "fdhsi")
    m.resolutions = {"2km": ("ir_105",)}
    m.grid = {"2km": (N, N)}
    return m


def disk(seed: int = 0) -> np.ndarray:
    """Counts for the whole test disk, file order (row 0 = southern edge)."""
    rng = np.random.default_rng(seed)
    return rng.integers(1000, 4000, size=(N, N))


def write_product(root: Path, counts: np.ndarray, t0: float = T0, **kw) -> list[Path]:
    root.mkdir(parents=True, exist_ok=True)
    paths = []
    for i, (r0, r1) in enumerate(((1, 4), (5, N))):
        p = root / f"x-CHK-BODY-x_{i + 1:04d}.nc"
        write_chunk(p, (r0, r1), counts[r0 - 1 : r1], t0 + 40 * i, **kw)
        paths.append(p)
    return paths


def test_product_ids_give_the_nominal_slot_and_mode():
    p = fci.parse_product(product_id(dt.datetime(2026, 12, 26, 12, 0)))
    assert p["mode"] == "fdhsi" and p["satellite"] == 1
    assert M.from_seconds(p["slot"]) == dt.datetime(2026, 12, 26, 12, 0)
    # The 23:50 cycle is the day's 144th.
    p = fci.parse_product(product_id(dt.datetime(2026, 12, 26, 23, 50)))
    assert M.from_seconds(p["slot"]) == dt.datetime(2026, 12, 26, 23, 50)
    rss = product_id(dt.datetime(2026, 12, 26)).replace("-FD--", "-Q4--")
    assert fci.parse_product(rss) is None


def test_decode_flips_to_north_up_and_calibrates_like_satpy(mission, tmp_path):
    counts = disk()
    counts[0, 0] = 65535  # fill
    paths = write_product(tmp_path / "p", counts)
    b = mission.decode("ir_105", paths)
    v = b.arrays["ir_105"]
    expect = bt(counts.clip(0, 4095))
    expect[0, 0] = np.nan
    # Stored row 0 is the file's last (northernmost) row.
    np.testing.assert_allclose(v, expect[::-1], rtol=1e-6)
    assert np.isnan(v[-1, 0])
    # x positive east (the file's azimuth negated), y positive north, row 0 north.
    assert b.x[0] < 0 < b.x[-1] and b.y[0] > 0 > b.y[-1]
    np.testing.assert_allclose(b.x[0], -0.05 + 0.1 / N / 2, atol=1e-12)
    np.testing.assert_allclose(b.y[0], 0.05 - 0.1 / N / 2, atol=1e-12)
    # Times: chunk 1 (south) at T0 + 0..30 s, chunk 2 (north) 40 s later.
    assert b.time_start == pytest.approx(T0 + fci.FCI_EPOCH_UNIX)
    assert b.time_end == pytest.approx(T0 + 40 + 30 + fci.FCI_EPOCH_UNIX)
    file_row_times = np.r_[np.arange(4) * 10.0, 40 + np.arange(4) * 10.0]
    np.testing.assert_allclose(b.line_time, file_row_times[::-1])
    assert b.nav["subsatellite_lon"] == pytest.approx(-0.2)
    assert b.nav["sweep_angle_axis"] == 1
    assert b.scalars["radiance_to_bt_conversion_coefficient_a"] == pytest.approx(A)
    assert np.isnan(b.scalars["channel_effective_solar_irradiance"])


def test_listing_keeps_the_newest_operational_full_disk(mission):
    slot = dt.datetime(2026, 12, 26, 12, 0)

    class Product:
        def __init__(self, name: str) -> None:
            self.name, self.size = name, 1000.0

        def __str__(self) -> str:
            return self.name

    class Store:
        def search(self, collection, lo, hi):
            assert collection == "EO:EUM:DAT:0662"
            return [
                Product(product_id(slot, "20261226120251")),
                Product(product_id(slot, "20261226130000")),  # re-published
                Product(product_id(slot, "20261226140000", env="TEST")),
                Product(product_id(slot).replace("-FD--", "-Q4--")),
            ]

    files = mission.list_files(Store(), mission.day_prefixes(slot.date(), mission.spans[0]))
    assert [(f.band, M.from_seconds(f.slot)) for f in files] == [("ir_105", slot)]
    assert "_C_EUMT_20261226130000_" in files[0].path
    assert files[0].size == 1024000


def test_lane_writes_scans_with_their_own_position_and_line_times(mission, tmp_path, monkeypatch):
    slots = [dt.datetime(2026, 12, 26, 12, 0), dt.datetime(2026, 12, 26, 12, 10)]
    products = {}
    for i, s in enumerate(slots):
        pid = product_id(s)
        products[pid] = write_product(
            tmp_path / "src" / str(i), disk(i), T0 + 600 * i, ssp_lon=-0.2 + 0.5 * i
        )

    monkeypatch.setattr(fci.FciMat, "fetch", lambda self, store, pid, scratch: products[pid])
    monkeypatch.setattr(fci.FciMat, "source_store", lambda self: None)
    files = [
        M.FileInfo("ir_105", fci.parse_product(pid)["slot"], pid, 1, dt.datetime(2026, 1, 1))
        for pid in products
    ]
    lane = M.Lane(
        mission,
        processes=1,
        scratch=str(tmp_path / "scr"),
        storage_for=lambda prefix: icechunk.local_filesystem_storage(
            str(tmp_path / "stores" / prefix.rsplit("/", 1)[-1])
        ),
        ledger_dir=tmp_path / "ledger",
    )
    assert lane.write(files) == {"2km": 2}
    assert mission.store_prefix("2km") == "bkr/geo/materialized/mtgi1_fci_fdhsi_2km.icechunk"
    repo = icechunk.Repository.open(
        icechunk.local_filesystem_storage(str(tmp_path / "stores/mtgi1_fci_fdhsi_2km.icechunk"))
    )
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    order = np.argsort(ds.t.values)
    for k, i in enumerate(order):
        v = ds["ir_105"].isel(t=int(i)).values
        expect = bt(disk(k))[::-1]
        bits = ds["ir_105"].attrs["bitround_keepbits"]
        np.testing.assert_allclose(v, expect, rtol=2.0 ** -(bits + 1), atol=0)
        assert float(ds["subsatellite_lon"].values[i]) == pytest.approx(-0.2 + 0.5 * k)
        times = M.pixel_times(ds, int(i), "ir_105").values
        assert times[0] > times[-1]  # FCI scans south to north
        assert ds.attrs["scan_direction"] == "south_to_north"
    c = M.scan_coordinates(ds, 0)
    assert c["projection"]["sweep_angle_axis"] == "y"
    assert c["valid"] == (0, 0, N, N)


def test_registered_in_the_framework():
    names = M.missions()
    assert {"mtgi1_fdhsi", "mtgi1_hrfi"} <= set(names)
    hr = M.get_mission("mtgi1_hrfi")
    assert hr.grid == {"500m": (22272, 22272), "1km": (11136, 11136)}
    assert hr.store_prefix("500m") == "bkr/geo/materialized/mtgi1_fci_hrfi_500m.icechunk"
    assert hr.group("vis_06") == "data/vis_06_hr/measured"


@pytest.mark.integration
def test_real_repeat_cycle_lists_and_decodes(tmp_path, monkeypatch):
    """One real FDHSI repeat cycle from the Data Store.

    Needs EUMETSAT credentials in the repository's ``.env`` (or the dotenv file named by
    ``PD_INTEGRATION_ENV_FILE``); downloads about 1.1 GB.
    """
    import os

    from dotenv import dotenv_values

    from planetary_datasets import config as config_module

    env_file = os.environ.get("PD_INTEGRATION_ENV_FILE") or config_module.REPO_ROOT / ".env"
    values = dotenv_values(env_file) if Path(env_file).is_file() else {}
    for name in ("EUMETSAT_CONSUMER_KEY", "EUMETSAT_CONSUMER_SECRET"):
        if not values.get(name):
            pytest.skip("no EUMETSAT credentials")
        monkeypatch.setenv(name, values[name])
    config_module.reset_config_cache()
    m = M.get_mission("mtgi1_fdhsi")
    store = m.source_store()
    day = dt.date(2026, 12, 26)
    files = m.list_files(store, [f"{day}T12:00:00/{day}T12:10:00"])
    ir = [f for f in files if f.band == "ir_105"]
    assert ir and M.from_seconds(ir[0].slot) == dt.datetime(2026, 12, 26, 12, 0)
    b = m.read(store, "ir_105", ir[:1], str(tmp_path))
    v = b.arrays["ir_105"]
    assert v.shape == (5568, 5568)
    assert 150 < np.nanmin(v) and np.nanmax(v) < 340
    assert 0.5 < np.isfinite(v).mean() < 0.9
    lt = b.line_time[np.isfinite(b.line_time)]
    assert lt[0] > lt[-1] and 500 < lt[0] < 600  # south to north, ~9 min


def test_a_product_that_does_not_decode_is_downloaded_again_once(mission, tmp_path, monkeypatch):
    pid = product_id(dt.datetime(2026, 12, 26, 12, 0))
    downloads = []

    def download(self, store, product_id, root):
        downloads.append(product_id)
        write_product(root, disk())

    monkeypatch.setattr(fci.FciMat, "_download", download)
    calls = {"n": 0}
    real = fci.FciMat.decode

    def flaky(self, band, chunks):
        calls["n"] += 1
        if calls["n"] == 1:
            raise OSError("Can't synchronously read data (filter returned failure during read)")
        return real(self, band, chunks)

    monkeypatch.setattr(fci.FciMat, "decode", flaky)
    info = M.FileInfo("ir_105", fci.parse_product(pid)["slot"], pid, 1)
    with pytest.raises(OSError):
        mission.read(None, "ir_105", [info], str(tmp_path))
    b = mission.read(None, "ir_105", [info], str(tmp_path))
    assert b.arrays["ir_105"].shape == (N, N)
    assert len(downloads) == 2
    # The last band of the product removed its directory.
    assert not list((tmp_path / "fci").iterdir())
