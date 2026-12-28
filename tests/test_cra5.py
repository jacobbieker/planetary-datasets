"""CRA5 byte mirror and reader, on synthetic bytes and a local store. No network."""

from __future__ import annotations

import sys

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.providers import cra5
from planetary_datasets.providers.cra5 import Cra5DecoderMissing, Cra5Provider, Cra5Reader

WIDTH = 64
START = pd.Timestamp("1979-01-01T00:00")


def blob(stamp: pd.Timestamp) -> bytes:
    """Deterministic variable-length fake bitstream for an hour."""
    rng = np.random.default_rng(int(stamp.timestamp()))
    return rng.integers(0, 256, size=40 + stamp.hour, dtype=np.uint8).tobytes()


@pytest.fixture
def provider(local_config, monkeypatch):
    monkeypatch.setattr(cra5, "download_hour", lambda stamp, session=None, **kw: blob(stamp))
    return Cra5Provider(config=local_config, hours_per_partition=6, workers=2, width=WIDTH)


def test_hf_path():
    assert cra5.hf_path(pd.Timestamp("2022-01-01T05:00")) == "2022/2022-01-01T05:00:00.bin"


def test_pack_pads_and_records_lengths():
    payload, lengths = cra5.pack([b"abc", b"de"], width=5)
    assert payload.tolist() == [[97, 98, 99, 0, 0], [100, 101, 0, 0, 0]]
    assert lengths.tolist() == [3, 2]
    with pytest.raises(ValueError):
        cra5.pack([b"toolong"], width=3)


def test_partition_is_clipped_to_the_archive(provider):
    assert len(provider.hours(pd.Timestamp("2023-12-31T20:00"))) == 4
    assert len(provider.hours(START)) == 6


def test_round_trip_is_byte_identical(provider, local_config):
    provider.run_range(pd.DatetimeIndex([START, START + pd.Timedelta(hours=6)]))
    reader = Cra5Reader(config=local_config, hf_fallback=False)
    for hour in pd.date_range(START, periods=12, freq="h"):
        assert reader.has(hour)
        assert reader.read_bytes(hour) == blob(hour)


def test_rerun_skips_stored_partitions(provider):
    assert provider.run_range(pd.DatetimeIndex([START])) == 1
    assert provider.run_range(pd.DatetimeIndex([START])) == 0


def test_payload_is_chunked_one_hour_per_chunk(provider):
    provider.run_partition(START)
    store = provider.get_icechunk_repo().readonly_session("main").store
    ds = xr.open_zarr(store, consolidated=False)
    assert ds["payload"].encoding["chunks"] == (1, WIDTH)
    assert "Copernicus" in ds.attrs["attribution"]
    assert "10.57967/hf/8429" in ds.attrs["attribution"]


def test_reader_without_fallback_raises_for_a_missing_hour(local_config):
    with pytest.raises(cra5.Cra5FetchError):
        Cra5Reader(config=local_config, hf_fallback=False).read_bytes(START)


def test_reader_falls_back_to_hf(local_config, monkeypatch):
    monkeypatch.setattr(cra5, "download_hour", lambda stamp, session=None, **kw: b"hf")
    assert Cra5Reader(config=local_config).read_bytes(START) == b"hf"


def test_decode_without_the_authors_package_is_a_clear_error(local_config, monkeypatch):
    monkeypatch.setattr(cra5, "download_hour", lambda stamp, session=None, **kw: b"hf")
    monkeypatch.setitem(sys.modules, "cra5", None)
    with pytest.raises(Cra5DecoderMissing, match="does not ship"):
        Cra5Reader(config=local_config).decode(START)
