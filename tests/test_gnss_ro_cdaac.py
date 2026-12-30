from __future__ import annotations

import io
import pathlib
import tarfile
import tempfile

import netCDF4
import numpy as np
import pandas as pd
import pytest
from helpers import read_store

from planetary_datasets.providers.observations import gnss_ro_cdaac as mod
from planetary_datasets.providers.observations.gnss_ro_cdaac import GnssRoCdaacProvider


def _atm_prf(stamp, irs=1, levels=60, hour=3, minute=7, day=27, directory=None):
    """A CDAAC ``atmPrf`` NetCDF, top-down like the real files, as bytes."""
    path = str(directory or tempfile.mkdtemp()) + "/p.nc"
    with netCDF4.Dataset(path, "w") as nc:
        for key, value in dict(
            year=2026, month=12, day=day, hour=hour, minute=minute, irs=irs
        ).items():
            nc.setncattr(key, np.int32(value))
        nc.second = 20.5
        nc.rfict = 6366.5
        nc.rgeoid = -0.04
        nc.lat = 14.5
        nc.lon = -124.5
        nc.fileStamp = stamp
        nc.createDimension("MSL_alt", levels)
        top_down = np.linspace(80.0, 0.5, levels)
        for name, values in {
            "MSL_alt": top_down,
            "Impact_height": top_down,
            "Lat": np.full(levels, 14.0),
            "Lon": np.full(levels, -124.0),
            "Ref": np.linspace(1.0, 300.0, levels),
            "Pres": np.linspace(0.5, 990.0, levels),
            "Bend_ang": np.linspace(1e-7, 2e-2, levels),
            "Bend_ang_stdv": np.full(levels, 1e-8),
        }.items():
            nc.createVariable(name, "f8", ("MSL_alt",))[:] = values
    return pathlib.Path(path).read_bytes()


def _tar(path, members):
    with tarfile.open(path, "w:gz") as tar:
        for name, raw in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(raw)
            tar.addfile(info, io.BytesIO(raw))


def test_receiver_names():
    assert mod.receiver_of("C2E3.2026.361.00.00.E27", "cosmic2") == ("cosmic2e3", "E27")
    assert mod.receiver_of("MTPB.2026.239.00.48.G17", "metop") == ("metopb", "G17")
    assert mod.receiver_of("YM08.2026.361.00.01.E27", "planetiq") == ("planetiqym08", "E27")
    with pytest.raises(ValueError):
        mod.receiver_of("bad", "cosmic2")


def test_profile_columns_follow_aws_layout():
    out = mod.read_cdaac_profile(_atm_prf("C2E1.2026.361.03.07.G05", irs=-1), 0, "nrt", "cosmic2")
    cols, meta = out["columns"], out["meta"]
    assert out["time"] == pd.Timestamp("2026-12-27 03:07:20")
    # post-Abel columns run bottom-up, bending angle top-down against them
    assert cols["altitude"][0] == pytest.approx(500.0) and cols["altitude"][-1] == pytest.approx(
        80000.0
    )
    assert cols["bending_angle"][0] == pytest.approx(1e-7)
    assert cols["impact_parameter"][0] - meta["radius_of_curvature"] - meta["geoid_undulation"] == (
        pytest.approx(80000.0)
    )
    assert cols["dry_pressure"][-1] == pytest.approx(0.5 * 100.0)
    assert meta["setting"] == 0 and meta["receiver"] == "cosmic2e1"
    assert meta["profile_id"] == "cdaac_cosmic2_ucar_nrt_C2E1.2026.361.03.07.G05"
    assert np.isnan(cols["quality"]).all()


def test_thinning_keeps_one_level_per_bin():
    raw = _atm_prf("C2E1.2026.361.03.07.G05", levels=400)
    thin = mod.read_cdaac_profile(raw, 1000.0, "nrt", "cosmic2")["columns"]["altitude"]
    assert 70 <= thin.size <= 81 and (np.diff(thin) > 0).all()


def test_provider_appends_day_and_clips(tmp_path, monkeypatch):
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "store"))
    provider = GnssRoCdaacProvider()
    tarball = tmp_path / "t.tar.gz"
    _tar(
        tarball,
        {
            "a_nc": _atm_prf("C2E1.2026.361.03.07.G05"),
            "b_nc": _atm_prf("C2E2.2026.361.01.00.E01", irs=-1, hour=1, minute=0),
            "c_nc": _atm_prf("C2E2.2026.361.23.59.E01", hour=0, minute=1, day=28),
        },
    )
    monkeypatch.setattr(mod, "url_status", lambda url: 200 if "cosmic2/nrt" in url else 404)
    monkeypatch.setattr(
        mod, "download_ranged", lambda url, dest, **kw: __import__("shutil").copy(tarball, dest)
    )
    day = pd.Timestamp("2026-12-27")
    assert provider.run_partition(day)
    ds = read_store(provider)
    assert set(ds.mission.values) == {"cosmic2"}
    assert len(set(ds.profile_id.values)) == 2  # the 12-28 profile is clipped away
    assert (np.diff(ds.time.values.astype("int64")) >= 0).all()
    assert provider.run_partition(pd.Timestamp("2026-12-28"))  # second append keeps the encoding
    ds = read_store(provider)
    assert ds.sizes["observation"] == 180 and (np.diff(ds.time.values.astype("int64")) >= 0).all()
    assert ds.time.values[-1] == np.datetime64("2026-12-28T00:01:20")
    assert provider.fetch(pd.Timestamp("2025-07-29")) == []
    assert ds.attrs["planetiq_noisy_window"] == "2024-09-18/2025-09-18"
    assert "artificial noise" in ds.attrs["planetiq_noisy_note"]


def _serve(monkeypatch, tarball, available):
    monkeypatch.setattr(
        mod, "url_status", lambda url: 200 if any(a in url for a in available) else 404
    )
    monkeypatch.setattr(
        mod, "download_ranged", lambda url, dest, **kw: __import__("shutil").copy(tarball, dest)
    )


def test_access_errors_are_not_missing_days(monkeypatch):
    monkeypatch.setattr(mod, "url_status", lambda url: 403)
    with pytest.raises(RuntimeError, match="HTTP 403"):
        GnssRoCdaacProvider().fetch(pd.Timestamp("2026-12-27"))


def test_missing_product_is_skipped_not_an_error(monkeypatch):
    monkeypatch.setattr(mod, "url_status", lambda url: 404)
    assert GnssRoCdaacProvider().fetch(pd.Timestamp("2026-12-27")) == []


def test_planetiq_noisy_window_is_flagged_per_profile():
    noisy = mod.read_cdaac_profile(_atm_prf("GN04.2026.361.03.07.G05"), 0, "nrt", "planetiq")
    assert "artificial noise" not in noisy["meta"]["data_use_license"]  # 2026 is after the window
    raw = _atm_prf("GN04.2025.100.03.07.G05")
    path = pathlib.Path(tempfile.mkdtemp()) / "x.nc"
    path.write_bytes(raw)
    with netCDF4.Dataset(path, "a") as nc:
        nc.year = np.int32(2025)
        nc.month = np.int32(1)
    flagged = mod.read_cdaac_profile(path.read_bytes(), 0, "nrt", "planetiq")
    assert "artificial noise" in flagged["meta"]["data_use_license"]
    other = mod.read_cdaac_profile(path.read_bytes(), 0, "nrt", "cosmic2")
    assert "artificial noise" not in other["meta"]["data_use_license"]


def test_metop_refresh_appends_in_order_dedups_and_stops_at_a_gap(tmp_path, monkeypatch):
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "store"))
    monkeypatch.setattr(mod, "START", pd.Timestamp("2026-12-26"))
    tarball = tmp_path / "t.tar.gz"
    stamp = "MTPB.2026.360.03.07.G05"
    _tar(tarball, {"a_nc": _atm_prf(stamp, day=26), "dup_nc": _atm_prf(stamp, day=26)})
    _serve(monkeypatch, tarball, ["2026/360", "2026/361"])
    provider = mod.GnssRoCdaacMetopProvider()
    monkeypatch.setattr(
        provider, "complete", lambda day, today=None: day < pd.Timestamp("2026-12-27")
    )
    assert mod.refresh_metop(pd.Timestamp("2026-12-28"), provider) == [pd.Timestamp("2026-12-26")]
    ds = read_store(provider)
    assert len(set(ds.profile_id.values)) == 1 and set(ds.mission.values) == {"metop"}
    assert provider.get_icechunk_repo()  # the same store again
    assert mod.refresh_metop(pd.Timestamp("2026-12-28"), provider) == []  # nothing new, no rewrite
    assert mod._last_day(provider) == pd.Timestamp("2026-12-26")
    monkeypatch.setattr(provider, "complete", lambda day, today=None: True)
    _tar(tarball, {"a_nc": _atm_prf("MTPB.2026.361.03.07.G05", day=27)})
    # the next call continues after the last day, never rewrites 12-26
    monkeypatch.setattr(mod, "url_status", lambda url: 200 if "2026/361" in url else 404)
    assert mod.refresh_metop(pd.Timestamp("2026-12-27"), provider) == [pd.Timestamp("2026-12-27")]
    ledger = provider.get_icechunk_repo()
    import zarr

    root = zarr.open_group(ledger.readonly_session("main").store, mode="r")
    assert set(root.attrs[mod.LEDGER_ATTR]) == {"2026-12-26", "2026-12-27"}


def test_only_404_and_410_on_every_product_is_a_gap(monkeypatch):
    provider = mod.GnssRoCdaacMetopProvider()
    today, old, recent = (
        pd.Timestamp("2026-12-28"),
        pd.Timestamp("2025-09-30"),
        pd.Timestamp("2026-12-20"),
    )
    gap = {"metopb_postproc": 404, "metopc_postproc": 410}
    assert provider.never_published(old, gap, today)
    assert not provider.never_published(recent, gap, today)
    assert not provider.never_published(
        old, {"metopb_postproc": 200, "metopc_postproc": 404}, today
    )
    for bad in (403, 429, 500, None):
        with pytest.raises(RuntimeError):
            provider.never_published(old, {"metopb_postproc": 404, "metopc_postproc": bad}, today)
        with pytest.raises(RuntimeError):
            provider.complete(old, {"metopb_postproc": 200, "metopc_postproc": bad}, today)


def test_refresh_metop_passes_over_a_404_day_records_it_and_writes_the_next(tmp_path, monkeypatch):
    import zarr

    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "store"))
    monkeypatch.setattr(mod, "START", pd.Timestamp("2026-12-20"))
    monkeypatch.setattr(mod, "STALE_DAYS", 1)
    tarball = tmp_path / "t.tar.gz"
    served = {"2026/354": 200, "2026/355": 404, "2026/356": 200}  # 12-20, 12-21, 12-22
    monkeypatch.setattr(
        mod, "url_status", lambda url: next(v for k, v in served.items() if k in url)
    )
    monkeypatch.setattr(
        mod, "download_ranged", lambda url, dest, **kw: __import__("shutil").copy(tarball, dest)
    )
    provider = mod.GnssRoCdaacMetopProvider()
    _tar(tarball, {"a_nc": _atm_prf("MTPB.2026.354.03.07.G05", day=20)})
    assert mod.refresh_metop(pd.Timestamp("2026-12-21"), provider) == [pd.Timestamp("2026-12-20")]
    _tar(tarball, {"a_nc": _atm_prf("MTPB.2026.356.03.07.G05", day=22)})
    assert mod.refresh_metop(pd.Timestamp("2026-12-22"), provider) == [pd.Timestamp("2026-12-22")]
    repo = provider.get_icechunk_repo()
    skips = mod._skips(repo)
    assert skips["2026-12-21"]["statuses"] == {"metopb_postproc": 404, "metopc_postproc": 404}
    assert "checked" in skips["2026-12-21"]
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert "2026-12-21" in root.attrs[mod.SKIPS_ATTR]
    assert set(root.attrs[mod.LEDGER_ATTR]) == {"2026-12-20", "2026-12-22"}


def test_a_403_day_stops_the_refresh_instead_of_being_skipped(tmp_path, monkeypatch):
    monkeypatch.setenv("ICECHUNK_LOCAL_PATH", str(tmp_path / "store"))
    monkeypatch.setattr(mod, "START", pd.Timestamp("2025-09-30"))
    monkeypatch.setattr(mod, "url_status", lambda url: 403)
    provider = mod.GnssRoCdaacMetopProvider()
    with pytest.raises(RuntimeError, match="HTTP 403"):
        mod.refresh_metop(pd.Timestamp("2025-10-02"), provider)
    assert mod._last_day(provider) is None
