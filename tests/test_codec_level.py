"""The opt-in Blosc level for writes (``PLANETARY_DATASETS_ZSTD_CLEVEL``)."""

from __future__ import annotations

import icechunk
import numpy as np
import pytest
import xarray as xr
import zarr

from planetary_datasets.common.codec_level import (
    WRITE_CLEVEL_ENV,
    set_blosc_level,
    set_codecs_zstd_level,
    write_clevel,
)
from planetary_datasets.common.store import build_encoding, write_to_icechunk

LAT = np.linspace(-80.0, 80.0, 32)
LON = np.linspace(-170.0, 170.0, 48)


def step(t: int) -> xr.Dataset:
    rng = np.random.default_rng(t)
    values = rng.normal(size=(1, LAT.size, LON.size)).astype("float32")
    values[0, :4, :4] = np.nan
    return xr.Dataset(
        {
            "t2m": (("time", "latitude", "longitude"), values),
            "wind": (("time", "latitude", "longitude"), values.astype("float16")),
            "orography": (("latitude", "longitude"), values[0] * 0 + 1),
        },
        coords={
            "time": [np.datetime64("2026-12-01T00:00") + np.timedelta64(t, "h")],
            "latitude": LAT,
            "longitude": LON,
        },
    )


def repo_at(path) -> icechunk.Repository:
    return icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))


def blosc_level(repo: icechunk.Repository, name: str) -> int:
    array = zarr.open_array(repo.readonly_session("main").store, path=name, mode="r")
    (blosc,) = [c for c in array.metadata.to_dict()["codecs"] if c["name"] == "blosc"]
    return blosc["configuration"]["clevel"]


def read(repo: icechunk.Repository) -> xr.Dataset:
    return xr.open_zarr(repo.readonly_session("main").store, consolidated=False).load()


def test_unset_keeps_level_nine_everywhere(tmp_path, monkeypatch):
    monkeypatch.delenv(WRITE_CLEVEL_ENV, raising=False)
    repo = repo_at(tmp_path)
    assert write_to_icechunk(repo, step(0))
    assert write_to_icechunk(repo, step(1))
    assert blosc_level(repo, "t2m") == 9
    assert blosc_level(repo, "wind") == 9
    assert build_encoding(step(0))["t2m"]["compressors"].clevel == 9


def test_append_at_a_lower_level_stores_identical_values(tmp_path, monkeypatch):
    monkeypatch.delenv(WRITE_CLEVEL_ENV, raising=False)
    reference = repo_at(tmp_path / "reference")
    for t in range(3):
        assert write_to_icechunk(reference, step(t))

    relevelled = repo_at(tmp_path / "relevelled")
    assert write_to_icechunk(relevelled, step(0))
    monkeypatch.setenv(WRITE_CLEVEL_ENV, "6")
    assert write_to_icechunk(relevelled, step(1))
    # A writer without the variable set keeps appending at the store's new level.
    monkeypatch.delenv(WRITE_CLEVEL_ENV)
    assert write_to_icechunk(relevelled, step(2))

    assert blosc_level(relevelled, "t2m") == 6
    assert blosc_level(relevelled, "wind") == 6
    # Not appended to, so not touched.
    assert blosc_level(relevelled, "orography") == 9
    xr.testing.assert_identical(read(relevelled), read(reference))
    for name in ("t2m", "wind"):
        assert read(relevelled)[name].dtype == read(reference)[name].dtype


def test_new_store_is_created_at_the_requested_level(tmp_path, monkeypatch):
    monkeypatch.delenv(WRITE_CLEVEL_ENV, raising=False)
    reference = repo_at(tmp_path / "reference")
    assert write_to_icechunk(reference, step(0))
    monkeypatch.setenv(WRITE_CLEVEL_ENV, "8")
    repo = repo_at(tmp_path / "level8")
    assert write_to_icechunk(repo, step(0))
    assert blosc_level(repo, "t2m") == 8
    xr.testing.assert_identical(read(repo), read(reference))


def test_explicit_clevel_still_wins(monkeypatch):
    monkeypatch.setenv(WRITE_CLEVEL_ENV, "6")
    assert build_encoding(step(0), clevel=5)["t2m"]["compressors"].clevel == 5


def test_set_blosc_level_skips_absent_and_unchanged_arrays(tmp_path, monkeypatch):
    monkeypatch.delenv(WRITE_CLEVEL_ENV, raising=False)
    repo = repo_at(tmp_path)
    assert write_to_icechunk(repo, step(0))
    session = repo.writable_session("main")
    assert set_blosc_level(session.store, ["t2m", "nope"], 9) == []
    assert set_blosc_level(session.store, ["t2m", "nope"], 7) == ["t2m"]


@pytest.mark.parametrize("raw", ["0", "10", "fast", "6.5"])
def test_bad_levels_are_refused(raw, monkeypatch):
    monkeypatch.setenv(WRITE_CLEVEL_ENV, raw)
    with pytest.raises(ValueError, match=WRITE_CLEVEL_ENV):
        write_clevel()


def test_empty_means_unset(monkeypatch):
    monkeypatch.setenv(WRITE_CLEVEL_ENV, " ")
    assert write_clevel() is None


def test_codec_walk_reaches_sharding_and_skips_other_compressors():
    codecs = [
        {
            "name": "sharding_indexed",
            "configuration": {
                "codecs": [
                    {"name": "bytes", "configuration": {"endian": "little"}},
                    {"name": "blosc", "configuration": {"cname": "zstd", "clevel": 9}},
                ],
                "index_codecs": [{"name": "crc32c"}],
            },
        },
        {"name": "blosc", "configuration": {"cname": "lz4", "clevel": 9}},
    ]
    assert set_codecs_zstd_level(codecs, 7)
    assert codecs[0]["configuration"]["codecs"][1]["configuration"]["clevel"] == 7
    assert codecs[1]["configuration"]["clevel"] == 9
    assert not set_codecs_zstd_level(codecs, 7)


def test_sharded_array_is_relevelled_and_reads_back(tmp_path):
    repo = repo_at(tmp_path)
    session = repo.writable_session("main")
    values = np.arange(64 * 64, dtype="float32").reshape(64, 64)
    array = zarr.create_array(
        session.store,
        name="v",
        shape=values.shape,
        dtype=values.dtype,
        chunks=(16, 16),
        shards=(32, 32),
        compressors=zarr.codecs.BloscCodec(cname="zstd", clevel=9, shuffle="bitshuffle"),
    )
    array[:] = values
    session.commit("sharded")

    session = repo.writable_session("main")
    assert set_blosc_level(session.store, ["v"], 7) == ["v"]
    session.commit("level 7")
    stored = zarr.open_array(repo.readonly_session("main").store, path="v", mode="r")
    (sharding,) = stored.metadata.to_dict()["codecs"]
    inner = [c for c in sharding["configuration"]["codecs"] if c["name"] == "blosc"]
    assert inner[0]["configuration"]["clevel"] == 7
    np.testing.assert_array_equal(stored[:], values)


def test_write_clevel_overrides_the_variable(tmp_path, monkeypatch):
    monkeypatch.setenv(WRITE_CLEVEL_ENV, "7")
    reference = repo_at(tmp_path / "reference")
    for t in range(3):
        assert write_to_icechunk(reference, step(t))

    repo = repo_at(tmp_path / "level3")
    assert write_to_icechunk(repo, step(0), clevel=3)
    assert blosc_level(repo, "t2m") == 3
    assert write_to_icechunk(repo, step(1), clevel=3)
    assert blosc_level(repo, "t2m") == 3
    assert blosc_level(repo, "wind") == 3

    # A store at the variable's level moves to clevel on its next append.
    assert blosc_level(reference, "t2m") == 7
    moved = repo_at(tmp_path / "moved")
    for t in range(2):
        assert write_to_icechunk(moved, step(t))
    assert write_to_icechunk(moved, step(2), clevel=3)
    assert blosc_level(moved, "t2m") == 3
    xr.testing.assert_identical(read(moved), read(reference))


def test_write_clevel_is_checked(tmp_path):
    with pytest.raises(ValueError):
        write_to_icechunk(repo_at(tmp_path), step(0), clevel=12)
