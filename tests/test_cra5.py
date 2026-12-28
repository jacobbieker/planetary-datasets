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
    monkeypatch.setattr(cra5, "hf_token", lambda: None)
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
    monkeypatch.setattr(cra5, "hf_token", lambda: None)
    monkeypatch.setattr(cra5, "download_hour", lambda stamp, session=None, **kw: b"hf")
    assert Cra5Reader(config=local_config).read_bytes(START) == b"hf"


def test_decode_without_the_authors_package_is_a_clear_error(local_config, monkeypatch):
    monkeypatch.setattr(cra5, "download_hour", lambda stamp, session=None, **kw: b"hf")
    monkeypatch.setitem(sys.modules, "cra5", None)
    with pytest.raises(Cra5DecoderMissing, match="does not ship"):
        Cra5Reader(config=local_config).decode(START)


class FakeResponse:
    def __init__(self, status, content=b"", headers=None):
        self.status_code = status
        self.content = content
        self.headers = headers or {}


class FakeSession:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = 0

    def get(self, url, **kwargs):
        self.calls += 1
        return self.responses.pop(0)


@pytest.fixture
def sleeps(monkeypatch):
    waited = []
    monkeypatch.setattr(cra5.time, "sleep", waited.append)
    return waited


GOOD = b"x" * 2_400_000


def test_download_retries_429_honouring_retry_after(sleeps):
    session = FakeSession(FakeResponse(429, headers={"Retry-After": "7"}), FakeResponse(200, GOOD))
    assert cra5.download_hour(START, session) == GOOD
    assert sleeps == [7.0]


def test_download_404_is_not_retried(sleeps):
    session = FakeSession(FakeResponse(404))
    with pytest.raises(cra5.Cra5FetchError, match="not in the dataset"):
        cra5.download_hour(START, session)
    assert session.calls == 1


def test_download_403_names_the_access_problem(sleeps):
    with pytest.raises(cra5.Cra5FetchError, match="refused access"):
        cra5.download_hour(START, FakeSession(FakeResponse(403)))


def test_download_gives_up_after_attempts(sleeps):
    session = FakeSession(*[FakeResponse(503)] * 3)
    with pytest.raises(cra5.Cra5FetchError, match="gave up after 3"):
        cra5.download_hour(START, session, attempts=3)
    assert session.calls == 3


def test_download_rejects_an_implausible_size(sleeps):
    with pytest.raises(cra5.Cra5FetchError, match="outside the expected"):
        cra5.download_hour(START, FakeSession(FakeResponse(200, b"<html>")))


def test_download_rejects_hours_outside_the_archive(sleeps):
    with pytest.raises(cra5.Cra5FetchError, match="not an hour in the archive"):
        cra5.download_hour(pd.Timestamp("2024-01-01T00:00"), FakeSession())


def test_unreachable_mirror_error_is_not_hidden_without_fallback(local_config, monkeypatch):
    def boom(self, prefix):
        raise OSError("mirror down")

    monkeypatch.setattr(type(local_config), "icechunk_storage", boom)
    with pytest.raises(OSError, match="mirror down"):
        Cra5Reader(config=local_config, hf_fallback=False).read_bytes(START)


def test_reader_sees_hours_committed_after_its_snapshot(provider, local_config, monkeypatch):
    provider.run_partition(START)
    reader = Cra5Reader(config=local_config, hf_fallback=False)
    later = START + pd.Timedelta(hours=6)
    clock = [1000.0]
    monkeypatch.setattr(cra5.time, "monotonic", lambda: clock[0])
    assert reader.has(START) and not reader.has(later)
    provider.run_partition(later)
    clock[0] += cra5.FAILED_OPEN_BACKOFF_S + 1
    assert reader.read_bytes(later) == blob(later)


def test_refresh_drops_the_snapshot(provider, local_config):
    provider.run_partition(START)
    reader = Cra5Reader(config=local_config, hf_fallback=False)
    assert reader.has(START)
    reader.refresh()
    assert reader._snap is None and reader.has(START)


def test_failed_open_is_not_retried_immediately(local_config, monkeypatch):
    calls = []
    real = type(local_config).icechunk_storage

    def counting(self, prefix):
        calls.append(prefix)
        return real(self, prefix)

    monkeypatch.setattr(type(local_config), "icechunk_storage", counting)
    monkeypatch.setattr(cra5, "hf_token", lambda: None)
    monkeypatch.setattr(cra5, "download_hour", lambda stamp, session=None, **kw: b"hf")
    reader = Cra5Reader(config=local_config)
    reader.read_bytes(START)
    reader.read_bytes(START)
    assert len(calls) == 1


def counting_loader(reader, monkeypatch):
    opens = []
    real = reader._load

    def load():
        opens.append(1)
        return real()

    monkeypatch.setattr(reader, "_load", load)
    return opens


def test_repeated_misses_reopen_the_mirror_at_most_once_per_window(
    provider, local_config, monkeypatch
):
    provider.run_partition(START)
    reader = Cra5Reader(config=local_config, hf_fallback=False)
    opens = counting_loader(reader, monkeypatch)
    clock = [1000.0]
    monkeypatch.setattr(cra5.time, "monotonic", lambda: clock[0])
    absent = START + pd.Timedelta(hours=500)
    for _ in range(5):
        assert not reader.has(absent)
    assert len(opens) == 1
    clock[0] += cra5.FAILED_OPEN_BACKOFF_S + 1
    for _ in range(5):
        assert not reader.has(absent)
    assert len(opens) == 2


def test_out_of_range_stamps_never_reopen(provider, local_config, monkeypatch):
    provider.run_partition(START)
    reader = Cra5Reader(config=local_config, hf_fallback=False)
    assert reader.has(START)
    opens = counting_loader(reader, monkeypatch)
    for _ in range(3):
        assert not reader.has(pd.Timestamp("2030-01-01T00:00"))
    assert opens == []


def test_reopen_window_expires_with_the_clock(provider, local_config, monkeypatch):
    provider.run_partition(START)
    reader = Cra5Reader(config=local_config, hf_fallback=False)
    clock = [1000.0]
    monkeypatch.setattr(cra5.time, "monotonic", lambda: clock[0])
    assert reader.has(START)
    opens = counting_loader(reader, monkeypatch)
    absent = START + pd.Timedelta(hours=500)
    reader.has(absent)
    reader.has(absent)
    assert len(opens) == 0
    clock[0] += cra5.FAILED_OPEN_BACKOFF_S + 1
    reader.has(absent)
    reader.has(absent)
    assert len(opens) == 1


def test_failed_open_backoff_expires_with_the_clock(local_config, monkeypatch):
    monkeypatch.setattr(cra5, "hf_token", lambda: None)
    monkeypatch.setattr(cra5, "download_hour", lambda stamp, session=None, **kw: b"hf")
    reader = Cra5Reader(config=local_config)
    clock = [1000.0]
    monkeypatch.setattr(cra5.time, "monotonic", lambda: clock[0])
    opens = counting_loader(reader, monkeypatch)
    reader.read_bytes(START)
    reader.read_bytes(START)
    assert len(opens) == 1
    clock[0] += cra5.FAILED_OPEN_BACKOFF_S + 1
    reader.read_bytes(START)
    assert len(opens) == 2


def test_failed_reopen_is_rate_limited_and_keeps_the_old_snapshot(
    provider, local_config, monkeypatch
):
    provider.run_partition(START)
    reader = Cra5Reader(config=local_config, hf_fallback=False)
    clock = [1000.0]
    monkeypatch.setattr(cra5.time, "monotonic", lambda: clock[0])
    assert reader.has(START)
    calls = []

    def failing_load():
        calls.append(1)

    monkeypatch.setattr(reader, "_load", failing_load)
    absent = START + pd.Timedelta(hours=500)
    clock[0] += cra5.FAILED_OPEN_BACKOFF_S + 1
    for _ in range(5):
        assert not reader.has(absent)
    assert len(calls) == 1
    assert reader.has(START)
    clock[0] += cra5.FAILED_OPEN_BACKOFF_S + 1
    reader.has(absent)
    assert len(calls) == 2
