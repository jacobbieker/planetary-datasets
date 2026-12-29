"""Where the OPERA downloader reads each frame: EUMETSAT's monthly buckets, then fallbacks."""

from __future__ import annotations

import asyncio
import sys
import types

import pytest

from planetary_datasets.providers import opera_download
from planetary_datasets.providers.opera_download import (
    CLOUDFERRO_ARCHIVE,
    ECMWF_BACKUP,
    LIVE_CACHE,
    mirror_bases,
    read_from_mirrors,
)

KEY = "2026/12/21/OPERA/COMP/OPERA@20261221T1200@0@DBZH.h5"
MONTHLY = "https://s3.r1.cloud.eumetsat.int/openradar-archive-202612"


class FakeStores:
    """Base URL -> {key: bytes}; a key a base lacks raises as obstore_read_range does."""

    def __init__(self, contents: dict[str, dict[str, bytes]], broken: set[str] = frozenset()):
        self.contents = contents
        self.broken = broken
        self.asked: list[str] = []

    def open(self, base: str) -> str:
        return base

    async def read(self, base: str, key: str) -> bytes:
        self.asked.append(base)
        if base in self.broken:
            raise ConnectionError(f"{base} reset the connection")
        try:
            return self.contents.get(base, {})[key]
        except KeyError:
            raise FileNotFoundError(f"{base}/{key}") from None


def fetch(stores: FakeStores, key: str = KEY) -> bytes:
    return asyncio.run(read_from_mirrors(key, stores.open, stores.read))


def test_the_monthly_bucket_is_named_by_the_key_month_and_asked_first():
    assert mirror_bases(KEY) == [MONTHLY, LIVE_CACHE, ECMWF_BACKUP, CLOUDFERRO_ARCHIVE]
    # An accumulation ending at midnight on the 1st is filed under the new month.
    acrr = "2026/12/01/OPERA/COMP/OPERA@20261201T0000@0@ACRR.h5"
    assert mirror_bases(acrr)[0] == MONTHLY


def test_a_frame_in_the_monthly_bucket_is_read_from_there_only():
    stores = FakeStores({MONTHLY: {KEY: b"monthly"}, LIVE_CACHE: {KEY: b"live"}})
    assert fetch(stores) == b"monthly"
    assert stores.asked == [MONTHLY]


def test_a_frame_the_monthly_bucket_lacks_comes_from_the_first_fallback_with_it():
    stores = FakeStores({ECMWF_BACKUP: {KEY: b"backup"}, CLOUDFERRO_ARCHIVE: {KEY: b"old"}})
    assert fetch(stores) == b"backup"
    assert stores.asked == [MONTHLY, LIVE_CACHE, ECMWF_BACKUP]


def test_a_frame_nowhere_is_a_missing_file_so_the_hour_can_be_ledgered():
    stores = FakeStores({})
    with pytest.raises(FileNotFoundError) as caught:
        fetch(stores)
    assert stores.asked == mirror_bases(KEY)
    assert opera_download._not_found(caught.value)


def test_an_error_other_than_a_missing_file_is_raised_for_the_retries():
    stores = FakeStores({LIVE_CACHE: {KEY: b"live"}}, broken={MONTHLY})
    with pytest.raises(ConnectionError):
        fetch(stores)
    assert stores.asked == [MONTHLY]


def test_the_source_reads_earth2studio_keys_through_the_mirrors(monkeypatch):
    """The earth2studio subclass strips its CloudFerro base and decodes what it reads."""
    stores = FakeStores({LIVE_CACHE: {KEY: b"live"}})
    opened: list[str] = []

    class OPERA:
        def __init__(self, cache: bool = True, verbose: bool = True):
            self.store = None
            self._async_workers = 16

        def _decode_odim_h5(self, data: bytes, quantity: str):
            return (data, quantity)

    def store_from_url(base: str, client_options: dict) -> str:
        opened.append((base, client_options.get("allow_http")))
        return base

    data = types.ModuleType("earth2studio.data")
    data.OPERA = OPERA
    e2s_opera = types.ModuleType("earth2studio.data.opera")
    e2s_opera._ARCHIVE_BASE = CLOUDFERRO_ARCHIVE
    utils = types.ModuleType("earth2studio.data.utils")
    utils.obstore_read_range = stores.read
    utils.obstore_store_from_url = store_from_url
    data.opera, data.utils = e2s_opera, utils
    for name, module in {
        "earth2studio": types.ModuleType("earth2studio"),
        "earth2studio.data": data,
        "earth2studio.data.opera": e2s_opera,
        "earth2studio.data.utils": utils,
    }.items():
        monkeypatch.setitem(sys.modules, name, module)

    source = opera_download._opera_source()
    task = types.SimpleNamespace(url=f"{CLOUDFERRO_ARCHIVE}/{KEY}", odim_quantity="DBZH")

    async def run():
        await source._async_init()
        return await source.fetch_array(task)

    assert asyncio.run(run()) == (b"live", "DBZH")
    assert stores.asked == [MONTHLY, LIVE_CACHE]
    # Each base gets one store, however many frames are read through it.
    assert sorted(opened) == sorted({(LIVE_CACHE, None), (MONTHLY, None)})


def test_extra_mirrors_from_the_environment_are_asked_last(monkeypatch):
    local = "http://172.17.0.1:8765"
    monkeypatch.setenv(opera_download.EXTRA_MIRRORS_ENV, f" {local}/ ,")
    assert mirror_bases(KEY)[-2:] == [CLOUDFERRO_ARCHIVE, local]
    stores = FakeStores({local: {KEY: b"kept"}})
    assert fetch(stores) == b"kept"
