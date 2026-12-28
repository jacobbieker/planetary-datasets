"""Offline tests for the GNSS TEC providers (GloTEC and IGS GIM)."""

from __future__ import annotations

import gzip

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from helpers import read_store
from planetary_datasets.providers.observations import gnss_tec
from planetary_datasets.providers.observations.gnss_tec import (
    GloTECProvider,
    IGSGimProvider,
    gunzip_text,
    ionex_to_dataset,
)

LATS = [87.5, 85.0, 82.5]
LONS = [-180.0, -175.0, -170.0]


def header(label_value: str, label: str) -> str:
    return f"{label_value:<60}{label}"


def make_ionex(day: str, hours=(0, 2, 4), with_rms=True) -> str:
    """A tiny IONEX file with a 3x3 grid; TEC = 10 * epoch index + row, RMS = 1."""
    d = pd.Timestamp(day)
    out = [
        header("     1.0            IONOSPHERE MAPS     MIX", "IONEX VERSION / TYPE"),
        header("    87.5  82.5  -2.5", "LAT1 / LAT2 / DLAT"),
        header("  -180.0 -170.0   5.0", "LON1 / LON2 / DLON"),
        header("    -1", "EXPONENT"),
        header("", "END OF HEADER"),
    ]
    for kind, field in (("TEC", 10), ("RMS", 1)):
        if kind == "RMS" and not with_rms:
            continue
        for n, h in enumerate(hours, 1):
            t = d + pd.Timedelta(hours=int(h))
            out.append(header(f"{n:6d}", f"START OF {kind} MAP"))
            out.append(
                header(
                    f"{t.year:6d}{t.month:6d}{t.day:6d}{t.hour:6d}     0     0",
                    "EPOCH OF CURRENT MAP",
                )
            )
            for r, lat in enumerate(LATS):
                out.append(header(f"{lat:8.1f}-180.0-170.0   5.0 450.0", "LAT/LON1/LON2/DLON/H"))
                vals = [field * (n - 1) * 10 + r if kind == "TEC" else 1] * 3
                if kind == "TEC" and r == 2:
                    vals[1] = 9999
                out.append("".join(f"{v:5d}" for v in vals))
            out.append(header(f"{n:6d}", f"END OF {kind} MAP"))
    out.append(header("", "END OF FILE"))
    return "\n".join(out) + "\n"


def test_ionex_parse_scales_orders_and_masks():
    ds = ionex_to_dataset(make_ionex("2024-04-09", hours=(0, 2, 24)), pd.Timestamp("2024-04-09"))
    assert ds.sizes["time"] == 2  # closing midnight belongs to the next day
    assert list(ds.lat.values) == sorted(LATS)
    assert float(ds.tec.isel(time=1).sel(lat=87.5).values[0]) == pytest.approx(10.0)
    assert np.isnan(ds.tec.isel(time=0).sel(lat=82.5).values[1])
    assert float(ds.tec_rms.max()) == pytest.approx(0.1)


def test_ionex_without_rms():
    ds = ionex_to_dataset(make_ionex("2024-04-09", with_rms=False), pd.Timestamp("2024-04-09"))
    assert "tec_rms" not in ds


def test_gunzip_text(tmp_path):
    p = tmp_path / "x.INX.gz"
    p.write_bytes(gzip.compress(b"hello"))
    assert gunzip_text(p) == "hello"


def test_igs_candidates_cover_naming_eras():
    c = IGSGimProvider.candidates(pd.Timestamp("2005-04-10"))
    assert "2005/100" in c[1]
    assert c[0].endswith("IGS0OPSFIN_20051000000_01D_02H_GIM.INX.gz")
    assert c[1].endswith("igsg1000.05i.Z") and "OPSRAP" in c[2]


def test_igs_roundtrip_and_skip(local_config, tmp_path, monkeypatch):
    src = tmp_path / "IGS0OPSFIN_20240990000_01D_02H_GIM.INX.gz"
    src.write_bytes(gzip.compress(make_ionex("2024-04-08").encode()))

    def fake(url, dest, **kw):
        if url.endswith("02H_GIM.INX.gz"):
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(src.read_bytes())
            return dest
        return None

    monkeypatch.setattr(gnss_tec, "download_one", fake)
    p = IGSGimProvider()
    day = pd.Timestamp("2024-04-08")
    assert p.run_partition(day) is True
    assert p.run_partition(day) is False  # already stored
    ds = read_store(p)
    assert ds.sizes["time"] == 3 and "tec_rms" in ds
    assert ds.attrs["license"].startswith("IGS")
    assert list(ds["final"].values) == [1, 1, 1]


def test_glotec_roundtrip(local_config, tmp_path, monkeypatch):
    times = pd.date_range("2025-05-12 00:05", periods=3, freq="5min")
    shape = (3, 4, 4)
    ds = xr.Dataset(
        {
            "TEC": (("time", "latitude", "longitude"), np.full(shape, 12.0, "float32")),
            "NmF2": (("time", "latitude", "longitude"), np.full(shape, 1e11, "float32")),
            "hmF2": (("time", "latitude", "longitude"), np.full(shape, 300.0, "float32")),
            "anomaly": (("time", "latitude", "longitude"), np.zeros(shape, "float32")),
            "quality_flag": (("time", "latitude", "longitude"), np.ones(shape, "int32")),
        },
        coords={
            "time": times,
            "latitude": np.array([75, 25, -25, -75], "float32"),
            "longitude": np.array([-150, -50, 50, 150], "float32"),
        },
    )
    src = tmp_path / "g.nc"
    ds.to_netcdf(src)

    def fake(url, dest, **kw):
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(src.read_bytes())
        return dest

    monkeypatch.setattr(gnss_tec, "download_one", fake)
    p = GloTECProvider()
    day = pd.Timestamp("2025-05-12")
    assert p.run_partition(day) is True
    assert p.run_partition(day) is False  # first epoch is 00:05, still recognised as stored
    out = read_store(p)
    assert out.sizes["time"] == 3 and list(out.lat.values) == [-75, -25, 25, 75]
    assert out.TEC.attrs["units"] == "TECU"
    assert p.fetch(pd.Timestamp.utcnow().tz_localize(None), temp_dir=tmp_path) == []


def test_igs_rapid_fallback_only_for_old_days(tmp_path, monkeypatch):
    seen = []

    def fake(url, dest, **kw):
        seen.append(url)
        if "OPSRAP" in url:
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(b"x")
            return dest
        return None

    monkeypatch.setattr(gnss_tec, "download_one", fake)
    p = IGSGimProvider()
    assert p.fetch(pd.Timestamp.utcnow().tz_localize(None), temp_dir=tmp_path) == []
    assert not any("OPSRAP" in u for u in seen)
    old = pd.Timestamp("2025-02-01")
    assert p.fetch(old, temp_dir=tmp_path)[0].endswith("IGS0OPSRAP_20250320000_01D_02H_GIM.INX.gz")


def test_igs_schedule_asks_for_a_day_old_enough_to_fetch():
    """The newest IGS partition is at least rapid_after_days old, so a scheduled run finds a file."""
    from dags.assets.gnss_tec import igs_gim_tec
    from planetary_datasets.providers.observations.gnss_tec import IGSGimProvider

    newest = pd.Timestamp(igs_gim_tec.partitions_def.get_last_partition_key())
    age = pd.Timestamp.utcnow().tz_localize(None).normalize() - newest
    assert age >= pd.Timedelta(days=IGSGimProvider.rapid_after_days)
