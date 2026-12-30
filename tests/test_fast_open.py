"""Offline tests for the shared fast virtual-open helpers (head cache, process pool)."""

from __future__ import annotations

import asyncio
import functools

import numpy as np
import pytest
import xarray as xr
from obspec_utils.registry import ObjectStoreRegistry
from obstore.store import LocalStore, MemoryStore

from planetary_datasets.providers.virtualized import fast_open
from planetary_datasets.providers.virtualized import goes_radf_common as common

BUCKET = "s3://test-bucket"


class CountingStore:
    """Forwards to an obstore store, counting the requests that reach it."""

    def __init__(self, store):
        self._store = store
        self.requests = 0

    def get(self, path, **kw):
        self.requests += 1
        return self._store.get(path, **kw)

    async def get_async(self, path, **kw):
        self.requests += 1
        return await self._store.get_async(path, **kw)

    def get_range(self, path, **kw):
        self.requests += 1
        return self._store.get_range(path, **kw)

    async def get_range_async(self, path, **kw):
        self.requests += 1
        return await self._store.get_range_async(path, **kw)

    def get_ranges(self, path, **kw):
        self.requests += 1
        return self._store.get_ranges(path, **kw)

    async def get_ranges_async(self, path, **kw):
        self.requests += 1
        return await self._store.get_ranges_async(path, **kw)

    def head(self, path):
        return self._store.head(path)

    async def head_async(self, path):
        return await self._store.head_async(path)


def _memory_with(data: bytes, path: str = "obj"):
    mem = MemoryStore()
    mem.put(path, data)
    return CountingStore(mem)


def test_reads_inside_the_head_share_one_request():
    data = bytes(range(256)) * 64
    inner = _memory_with(data)
    store = fast_open.HeadCacheStore(inner, head_bytes=4096)
    assert bytes(store.get_range("obj", start=10, end=20)) == data[10:20]
    assert bytes(store.get_range("obj", start=4000, length=96)) == data[4000:4096]
    out = store.get_ranges("obj", starts=[0, 100], ends=[8, 200])
    assert [bytes(x) for x in out] == [data[0:8], data[100:200]]
    assert inner.requests == 1


def test_reads_past_the_head_go_to_the_store():
    data = bytes(10_000)
    inner = _memory_with(data)
    store = fast_open.HeadCacheStore(inner, head_bytes=1024)
    assert len(bytes(store.get_range("obj", start=1000, end=2000))) == 1000
    out = store.get_ranges("obj", starts=[0, 5000], ends=[10, 5010])
    assert [len(bytes(x)) for x in out] == [10, 10]
    # The head fetch for [0, 10), the pass-through range, and one get_ranges for 5000.
    assert inner.requests == 3


def test_an_object_shorter_than_the_head_is_served_whole():
    data = b"abcdef"
    store = fast_open.HeadCacheStore(_memory_with(data), head_bytes=1 << 20)
    assert bytes(store.get_range("obj", start=2, end=5)) == b"cde"


def test_async_reads_use_the_head_too():
    data = bytes(range(200))
    inner = _memory_with(data)
    store = fast_open.HeadCacheStore(inner, head_bytes=512)

    async def go():
        a = await store.get_range_async("obj", start=0, end=4)
        b = await store.get_ranges_async("obj", starts=[4], ends=[8])
        return bytes(a), [bytes(x) for x in b]

    assert asyncio.run(go()) == (data[0:4], [data[4:8]])
    assert inner.requests == 1


def test_the_head_cache_is_bounded_and_discardable():
    mem = MemoryStore()
    for name in "abc":
        mem.put(name, name.encode() * 10)
    store = fast_open.HeadCacheStore(CountingStore(mem), head_bytes=64, max_objects=2)
    for name in "abc":
        store.get_range(name, start=0, end=1)
    assert list(store._heads) == ["b", "c"]
    store.discard("b")
    assert list(store._heads) == ["c"]


def _write_netcdf(path, t: int) -> None:
    rng = np.random.default_rng(t)
    ds = xr.Dataset(
        {
            "Rad": (("y", "x"), rng.random((40, 40)).astype("f4")),
            "band_id": ((), np.int8(13)),
            "kappa0": ((), np.float32(0.1 * t)),
        },
        coords={"x": np.arange(40.0), "y": np.arange(40.0)},
    )
    encoding = {"Rad": {"chunksizes": (20, 20), "zlib": True}}
    ds.to_netcdf(path, engine="netcdf4", encoding=encoding)


def _preprocess(ds: xr.Dataset) -> xr.Dataset:
    t = int(round(float(ds["kappa0"].values) * 10))
    return ds.expand_dims(t=[t])


@pytest.fixture
def netcdf_dir(tmp_path):
    for t in range(3):
        _write_netcdf(tmp_path / f"f{t}.nc", t)
    return tmp_path


def test_loadable_variables_are_read_from_the_cached_head(netcdf_dir):
    """The parser and the loadable variables share the head: fewer requests than stock."""
    import virtualizarr as vz

    url = f"{BUCKET}/f0.nc"
    counts = {}
    for label, wrap in (("stock", lambda s: s), ("cached", fast_open.HeadCacheStore)):
        inner = CountingStore(LocalStore(str(netcdf_dir)))
        registry = ObjectStoreRegistry({BUCKET: wrap(inner)})
        parser = vz.parsers.HDFParser() if label == "stock" else fast_open.make_parser()
        ds = fast_open.open_one(
            url, registry=registry, parser=parser, loadable_variables=["band_id", "kappa0"]
        )
        assert int(ds["band_id"]) == 13
        counts[label] = inner.requests
    assert counts["cached"] < counts["stock"]


def test_combine_along_t_matches_open_virtual_mfdataset(netcdf_dir):
    import virtualizarr as vz

    registry = fast_open.make_registry(BUCKET, LocalStore(str(netcdf_dir)))
    parser = fast_open.make_parser()
    urls = [f"{BUCKET}/f{t}.nc" for t in range(3)]
    loadable = ["band_id", "kappa0"]
    ours = fast_open.combine_along_t(
        [
            _preprocess(
                fast_open.open_one(u, registry=registry, parser=parser, loadable_variables=loadable)
            )
            for u in urls
        ]
    )
    stock = vz.open_virtual_mfdataset(
        urls,
        registry=registry,
        parser=parser,
        preprocess=_preprocess,
        loadable_variables=loadable,
        **common._COMBINE_KWARGS,
    )
    assert list(ours["t"].values) == list(stock["t"].values) == [0, 1, 2]
    assert ours["Rad"].shape == stock["Rad"].shape == (3, 40, 40)
    np.testing.assert_array_equal(
        ours["Rad"].data.manifest._paths, stock["Rad"].data.manifest._paths
    )
    np.testing.assert_array_equal(
        ours["Rad"].data.manifest._offsets, stock["Rad"].data.manifest._offsets
    )


def test_process_opener_opens_in_workers_and_reports_failures(netcdf_dir):
    opener = fast_open.ProcessOpener(
        BUCKET, 2, store_factory=functools.partial(LocalStore, str(netcdf_dir))
    )
    try:
        urls = [f"{BUCKET}/f{t}.nc" for t in range(3)] + [f"{BUCKET}/missing.nc"]
        opened = opener.open_many(urls, ["band_id", "kappa0"])
        assert all(isinstance(ds, xr.Dataset) for ds in opened[:3])
        assert isinstance(opened[3], Exception)
        combined = opener.open_batch(
            urls[:3], preprocess_fn=_preprocess, loadable_variables=["band_id", "kappa0"]
        )
        assert list(combined["t"].values) == [0, 1, 2]
        with pytest.raises(Exception):
            opener.open_batch(urls, preprocess_fn=_preprocess, loadable_variables=[])
    finally:
        opener.close()


def test_open_processes_reads_the_environment(monkeypatch):
    monkeypatch.delenv("GEO_VIRTUAL_OPEN_PROCESSES", raising=False)
    assert fast_open.open_processes() == fast_open.DEFAULT_OPEN_PROCESSES
    monkeypatch.setenv("GEO_VIRTUAL_OPEN_PROCESSES", "0")
    assert fast_open.open_processes() == 0
    assert fast_open.shared_opener(BUCKET) is None
    monkeypatch.setenv("GEO_VIRTUAL_OPEN_PROCESSES", "nope")
    assert fast_open.open_processes() == fast_open.DEFAULT_OPEN_PROCESSES


def test_scan_cache_opens_each_scan_once(netcdf_dir, monkeypatch):
    """The live era check and the write share one open per scan."""
    registry = fast_open.make_registry(BUCKET, LocalStore(str(netcdf_dir)))
    calls = []
    real = fast_open.open_one

    def counting(url, **kw):
        calls.append(url)
        return real(url, **kw)

    monkeypatch.setattr(fast_open, "open_one", counting)
    cache = common._ScanCache(
        registry=registry,
        parser=fast_open.make_parser(),
        preprocess_fn=_preprocess,
        loadable_variables=["band_id", "kappa0"],
        opener=None,
    )
    urls = [f"{BUCKET}/f{t}.nc" for t in range(3)]
    for u in urls:
        cache.open_one(u)
    combined = cache(urls)
    assert list(combined["t"].values) == [0, 1, 2]
    assert calls == urls
    assert cache.per_file
