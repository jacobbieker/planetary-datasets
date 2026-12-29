"""Offline tests for the SatWeave virtual-store ingest.

Tiny zarr v3 stores in both source layouts (one historical store, one store per NRT hour)
are written under ``tmp_path`` and referenced through a local virtual chunk container.
Values read back through the Icechunk store must equal direct reads of the source zarr.
"""

from __future__ import annotations

import numpy as np
import pytest

pytest.importorskip("icechunk")
import xarray as xr  # noqa: E402
import zarr  # noqa: E402

from planetary_datasets.providers.virtualized import satweave  # noqa: E402

NY, NX = 5, 8
BANDS = satweave.VARIABLES


@pytest.fixture(autouse=True)
def tiny_grid(monkeypatch):
    monkeypatch.setattr(satweave, "NY", NY)
    monkeypatch.setattr(satweave, "NX", NX)


def _write_store(path, n, bands=BANDS, seed=0):
    root = zarr.open_group(str(path), mode="w", zarr_format=3)
    for v in BANDS:
        arr = root.create_array(
            v,
            shape=(n, NY, NX),
            chunks=(1, NY, NX),
            dtype="float32",
            fill_value=float("nan"),
            dimension_names=("time", "latitude", "longitude"),
            attributes={"units": "K", "satellite_sources": "test"},
        )
        if v in bands:
            rng = np.random.default_rng(seed + sum(map(ord, v)))
            arr[:] = rng.random((n, NY, NX), dtype="float32") + 1.0
    zarr.consolidate_metadata(str(path))


@pytest.fixture
def source_dir(tmp_path):
    root = tmp_path / "bucket"
    _write_store(root / satweave.HISTORICAL_STORE, 6)
    return root


def _drop(root, store, var, slot):
    (root / store / var / "c" / str(slot) / "0" / "0").unlink()


def _repo(tmp_path, source_dir):
    return satweave.open_repo("bkr/geo/satweave_test.icechunk", source_url=f"file://{source_dir}")


def _open(repo):
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False)


def _src(source_dir, store, var):
    return zarr.open_array(str(source_dir / store), path=var, mode="r")[:]


def test_slot_roundtrip_and_errors():
    assert satweave.slot_of(np.datetime64("2016-01-01T00:30")) == 1
    assert satweave.slot_of(np.datetime64("2025-12-31T23:30")) == satweave.N_HISTORICAL - 1
    assert satweave.slot_of(np.datetime64("2026-01-01T03:00")) == satweave.N_HISTORICAL + 3
    for s in (0, 7, satweave.N_HISTORICAL - 1, satweave.N_HISTORICAL, satweave.N_HISTORICAL + 99):
        assert satweave.slot_of(satweave.time_of(s)) == s
    with pytest.raises(ValueError):
        satweave.slot_of(np.datetime64("2026-01-01T00:30"))
    with pytest.raises(ValueError):
        satweave.slot_of(np.datetime64("2015-12-31T23:30"))
    assert satweave.stamp_time("20260102T030000") == np.datetime64("2026-01-02T03:00:00")


def test_historical_values_gaps_and_idempotence(local_config, tmp_path, source_dir):
    store = satweave.HISTORICAL_STORE
    for v in BANDS:
        _drop(source_dir, store, v, 2)
    _drop(source_dir, store, BANDS[3], 4)
    repo = _repo(tmp_path, source_dir)
    src = satweave.LocalSource(source_dir)
    rep = satweave.ingest_historical(repo, src, batch=3, source_url=f"file://{source_dir}")
    assert sorted(rep.written) == [0, 1, 3, 4, 5]
    assert rep.gaps == [2]
    assert rep.partial == {4: len(BANDS) - 1}
    assert rep.commits == 2

    ds = _open(repo)
    assert ds.sizes["time"] == 6
    assert str(ds.time.values[1]) == "2016-01-01T00:30:00.000000000"
    assert ds.latitude.size == NY and ds.longitude.size == NX
    assert ds.bands_present.values.tolist() == [17, 17, 0, 17, 16, 17]
    assert ds.mosaic_470_nm.attrs["units"] == "K"
    for v in (BANDS[0], BANDS[-1]):
        np.testing.assert_array_equal(
            ds[v].values[[0, 1, 3, 5]], _src(source_dir, store, v)[[0, 1, 3, 5]]
        )
    assert np.isnan(ds[BANDS[0]].values[2]).all()
    assert np.isnan(ds[BANDS[3]].values[4]).all()

    again = satweave.ingest_historical(repo, src, batch=3, source_url=f"file://{source_dir}")
    assert again.written == [] and again.commits == 0 and again.already_present == 5


def test_nrt_out_of_order_idempotent_and_late_band(local_config, tmp_path, source_dir):
    nrt = source_dir / satweave.NRT_ROOT
    stamps = ["20260101T010000", "20260101T020000", "20260101T040000"]
    for i, st in enumerate(stamps):
        _write_store(nrt / st / "mosaic.zarr", 1, seed=i)
    late = nrt / "20260101T020000" / "mosaic.zarr" / BANDS[5]
    hidden = late.with_name("hidden")
    late.rename(hidden)
    repo = _repo(tmp_path, source_dir)
    src = satweave.LocalSource(source_dir)
    url = f"file://{source_dir}"

    rep = satweave.ingest_nrt(repo, src, start=np.datetime64("2026-01-01T00:00"), source_url=url)
    base = satweave.N_HISTORICAL
    assert sorted(rep.written) == [base + 1, base + 2, base + 4]
    assert rep.partial == {base + 2: len(BANDS) - 1}
    assert rep.gaps == [base + 3]

    # historical backfill into the same store afterwards: older data, same sorted axis
    hist = satweave.ingest_historical(repo, src, source_url=url)
    assert len(hist.written) == 6

    ds = _open(repo)
    assert ds.sizes["time"] == base + 5
    assert ds.time.to_index().is_monotonic_increasing
    assert str(ds.time.values[base + 4]) == "2026-01-01T04:00:00.000000000"
    v = BANDS[2]
    np.testing.assert_array_equal(
        ds[v].isel(time=base + 4).values,
        _src(source_dir, f"{satweave.NRT_ROOT}/20260101T040000/mosaic.zarr", v)[0],
    )
    np.testing.assert_array_equal(
        ds[v].isel(time=3).values, _src(source_dir, satweave.HISTORICAL_STORE, v)[3]
    )
    assert np.isnan(ds[v].isel(time=base + 3).values).all()
    assert ds.bands_present.values[base + 2] == len(BANDS) - 1

    # idempotent, and the late band completes the partial frame
    hidden.rename(late)
    rep2 = satweave.ingest_nrt(repo, src, start=np.datetime64("2026-01-01T00:00"), source_url=url)
    assert rep2.written == [base + 2]
    assert rep2.already_present == 2
    ds = _open(repo)
    assert ds.bands_present.values[base + 2] == len(BANDS)
    np.testing.assert_array_equal(
        ds[BANDS[5]].isel(time=base + 2).values,
        _src(source_dir, f"{satweave.NRT_ROOT}/20260101T020000/mosaic.zarr", BANDS[5])[0],
    )
    rep3 = satweave.ingest_nrt(repo, src, start=np.datetime64("2026-01-01T00:00"), source_url=url)
    assert rep3.written == [] and rep3.commits == 0


def test_a_chunk_object_changed_after_listing_fails_to_read(local_config, tmp_path, source_dir):
    """References carry each object's listed last-modified time as checksum."""
    import os

    store = satweave.HISTORICAL_STORE
    repo = _repo(tmp_path, source_dir)
    src = satweave.LocalSource(source_dir)
    satweave.ingest_historical(repo, src, batch=6, source_url=f"file://{source_dir}")
    chunk = source_dir / store / BANDS[0] / "c" / "1" / "0" / "0"
    later = chunk.stat().st_mtime + 120
    os.utime(chunk, (later, later))
    ds = _open(repo)
    band = ds[BANDS[0]]
    np.testing.assert_array_equal(band.isel(time=0).values, _src(source_dir, store, BANDS[0])[0])
    with pytest.raises(Exception, match="checksum"):
        band.isel(time=1).values


def test_checksum_times_round_up_to_the_second():
    """A sub-second modification time is never above the stored checksum."""
    import datetime as dt

    exact = dt.datetime(2026, 1, 1, 0, 0, 5, tzinfo=dt.timezone.utc)
    assert satweave._checksum_time(exact) == exact
    assert satweave._checksum_time(exact.replace(microsecond=1)) == exact + dt.timedelta(seconds=1)
