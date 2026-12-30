"""Offline tests for the Himawari HSD virtual stores: listing -> references -> xarray read."""

from __future__ import annotations

import bz2
import datetime as dt
import sys
from pathlib import Path

import numpy as np
import pytest
import xarray as xr
from obstore.store import LocalStore

from planetary_datasets.providers.virtualized import himawari_hsd as hh

icechunk = pytest.importorskip("icechunk")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "packages" / "himawari-hsd" / "tests"))
from hsd_fixtures import INFRARED, hsd  # noqa: E402

BAND = 13
GRID = 20  # a tiny stand-in for 5500: 10 segments of 2 lines


@pytest.fixture
def tiny_grid(monkeypatch):
    monkeypatch.setitem(hh.BAND_GRID, BAND, GRID)
    monkeypatch.setitem(hh._CFAC, GRID, 20466275)


def _write_slot(src: Path, when: dt.datetime, segments=range(1, 11), seed=0):
    rng = np.random.default_rng(seed)
    expected = np.full((GRID, GRID), 65535, dtype="u2")
    slot = src / hh.PRODUCT / f"{when:%Y/%m/%d/%H%M}"
    slot.mkdir(parents=True, exist_ok=True)
    lines = GRID // hh.SEGMENTS
    for seg in segments:
        counts = rng.integers(100, 4000, (lines, GRID)).astype("u2")
        expected[(seg - 1) * lines : seg * lines] = counts
        name = f"HS_H09_{when:%Y%m%d_%H%M}_B{BAND:02d}_FLDK_R20_S{seg:02d}10.DAT.bz2"
        raw = hsd(counts, INFRARED, segment=seg, first_line=1 + (seg - 1) * lines)
        (slot / name).write_bytes(bz2.compress(raw))
    return expected


@pytest.fixture
def source(tmp_path, monkeypatch):
    src = tmp_path / "bucket"
    src.mkdir()
    monkeypatch.setitem(hh.SATELLITE_BUCKET, "himawari9", f"file://{src}")
    return src


def _repo(path: Path, src: Path):
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(f"file://{src}/", icechunk.local_filesystem_store(str(src)))
    )
    storage = icechunk.local_filesystem_storage(str(path))
    return icechunk.Repository.open_or_create(
        storage, config, authorize_virtual_chunk_access={f"file://{src}/": None}
    )


def test_parse_name():
    t, band, seg, sat = hh.parse_name(
        "AHI-L1b-FLDK/2026/12/28/0000/HS_H09_20261228_0000_B03_FLDK_R05_S0510.DAT.bz2"
    )
    assert (str(t), band, seg, sat) == ("2026-12-28T00:00:00.000000000", 3, 5, "H09")
    assert hh.parse_name("HS_H09_20261228_0000_B03_FLDK_R05_S0505.DAT.bz2") is None
    assert hh.parse_name("OR_HFD-020-B13-M1C13-T001_GH9_s2026.nc") is None


def test_scan_angles_are_symmetric_and_match_cgms():
    x = hh.scan_angles(5500)
    np.testing.assert_allclose(x, -x[::-1], atol=1e-12)
    # Column 1 at (1 - 2750.5) * 2**16 / CFAC degrees.
    assert x[0] == pytest.approx(np.deg2rad((1 - 2750.5) * 65536 / 20466275))


def test_ready_slots_wait_for_a_filling_slot_then_give_up_on_it():
    def seg(n):
        return {i: object() for i in range(1, n + 1)}

    t0 = np.datetime64("2026-12-28T00:00", "ns")
    slots = {
        t0: seg(10),
        t0 + np.timedelta64(10, "m"): seg(7),
        t0 + np.timedelta64(20, "m"): seg(10),
    }
    soon = dt.datetime(2026, 12, 28, 0, 40)
    assert list(hh.ready_slots(slots, after=None, now=soon)) == [t0]
    later = dt.datetime(2026, 12, 28, 3, 0)
    assert len(hh.ready_slots(slots, after=None, now=later)) == 3
    assert list(hh.ready_slots(slots, after=t0, now=soon)) == []


def test_latest_prefixes_start_after_the_last_slot():
    now = dt.datetime(2026, 12, 28, 1, 5)
    out = hh.latest_prefixes(np.datetime64("2026-12-28T00:30", "ns"), now, dt.timedelta(hours=3))
    assert out == [f"{hh.PRODUCT}2026/12/28/{hhmm}/" for hhmm in ("0040", "0050", "0100")]


def test_ingest_writes_references_that_xarray_reads(tmp_path, source, tiny_grid):
    hsd_codec = hh._codec()
    day = dt.datetime(2026, 12, 28)
    first = _write_slot(source, day, seed=1)
    second = _write_slot(source, day + dt.timedelta(minutes=10), segments=range(1, 10), seed=2)
    repo_path = tmp_path / "store"

    summary = hh.ingest(
        "himawari9",
        [BAND],
        hh.day_prefixes(day.date(), day.date()),
        repo_for_band=lambda b: _repo(repo_path, source),
        now=day + dt.timedelta(days=1),
        store=LocalStore(str(source)),
    )
    assert summary[BAND]["appended"] == 2 and summary[BAND]["partial"] == 1

    repo = _repo(repo_path, source)
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert ds.sizes == {"t": 2, "y": GRID, "x": GRID}
    assert [str(t)[:16] for t in ds.t.values] == ["2026-12-28T00:00", "2026-12-28T00:10"]
    counts = ds["counts"].values
    np.testing.assert_array_equal(counts[0], first)
    # The missing tenth segment is an absent chunk: the counts fill value.
    np.testing.assert_array_equal(counts[1], second)
    tb = ds["brightness_temperature"].values
    lines = GRID // hh.SEGMENTS
    raw = hsd(first[:lines], INFRARED)
    np.testing.assert_allclose(tb[0, :lines], hsd_codec.decode_hsd(raw, "calibrated"))
    assert np.isnan(tb[1, -lines:]).all()
    assert ds["brightness_temperature"].attrs["units"] == "K"

    # Re-running appends nothing; a new slot appends one more.
    third = _write_slot(source, day + dt.timedelta(minutes=20), seed=3)
    again = hh.ingest(
        "himawari9",
        [BAND],
        hh.day_prefixes(day.date(), day.date()),
        repo_for_band=lambda b: _repo(repo_path, source),
        now=day + dt.timedelta(days=1),
        store=LocalStore(str(source)),
    )
    assert again[BAND]["appended"] == 1
    ds = xr.open_zarr(_repo(repo_path, source).readonly_session("main").store, consolidated=False)
    np.testing.assert_array_equal(ds["counts"].values[2], third)
