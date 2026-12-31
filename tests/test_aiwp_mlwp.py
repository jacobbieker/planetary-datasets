"""Offline tests for the AIWP virtual stores, on tiny files shaped like NOAA/CIRA's."""

from __future__ import annotations

from datetime import date, datetime

import icechunk
import numpy as np
import pytest
import xarray as xr

from planetary_datasets.providers.virtualized import aiwp_mlwp as aw

SET = "GRAP_v100_GFS"


def fake_file(path, init: str, seed: int, steps=5, nlev=2, ny=6, nx=8, drop=None):
    """One forecast file: 2-D and 3-D variables chunked one lead step each."""
    rng = np.random.default_rng(seed)
    t0 = np.datetime64(init)
    dims2 = ("time", "latitude", "longitude")
    dims3 = ("time", "level", "latitude", "longitude")
    data = {
        "t2": (dims2, rng.random((steps, ny, nx), dtype="float32")),
        "u": (dims3, rng.random((steps, nlev, ny, nx), dtype="float32")),
    }
    if drop:
        data.pop(drop)
    ds = xr.Dataset(
        data,
        coords={
            "time": t0 + np.arange(steps) * np.timedelta64(6, "h"),
            "level": np.array([1000, 500][:nlev], dtype="int32"),
            "latitude": np.linspace(90, -90, ny, dtype="float32"),
            "longitude": np.linspace(0, 360, nx, endpoint=False, dtype="float32"),
        },
        attrs={"initialization_time": init},
    )
    enc = {
        "t2": {"zlib": True, "chunksizes": (1, ny, nx)},
        "u": {"zlib": True, "chunksizes": (1, 1, ny, nx)},
        "time": {"units": "hours since 2000-01-01 00:00:00", "dtype": "int32"},
    }
    ds.to_netcdf(path, encoding={k: v for k, v in enc.items() if k in ds.variables})


@pytest.fixture
def archive(tmp_path):
    """A local source directory, its registry and a repository config authorising it."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import LocalStore

    src = tmp_path / "src"
    src.mkdir()
    registry = ObjectStoreRegistry({f"file://{src}": LocalStore(str(src))})
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(f"file://{src}/", icechunk.local_filesystem_store(str(src)))
    )
    return src, registry, config


def make_sources(src, inits, **kwargs):
    """Write one file per init and return their sources."""
    out = []
    for i, init in enumerate(inits):
        stamp = init.replace("-", "").replace("T", "")[:10]
        path = src / f"{SET}_{stamp}_f000_f240_06.nc"
        fake_file(path, init, i, **kwargs)
        out.append(aw.Source(SET, datetime.fromisoformat(init), f"file://{path}"))
    return out


def open_repo(local_config, config, src=None, name="test/aiwp.icechunk"):
    """The store opened for writing; with ``src``, also authorised to read its files back."""
    if src is None:
        return local_config.icechunk_repo(name, config=config)
    return icechunk.Repository.open_or_create(
        local_config.icechunk_storage(name),
        config,
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {f"file://{src}/": icechunk.credentials.LocalFileSystemAccess}
        ),
    )


def open_reader(local_config, config, src, name="test/aiwp.icechunk"):
    """The store opened with the local source authorised, as a reader of values needs."""
    return icechunk.Repository.open(
        local_config.icechunk_storage(name),
        config=config,
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {f"file://{src}/": icechunk.credentials.LocalFileSystemAccess}
        ),
    )


def test_parse_name_and_family():
    """Only whole forecasts parse, and the family comes from the set name."""
    key = f"{aw.BUCKET}/{SET}/2024/0101/{SET}_2024010100_f000_f240_06.nc"
    got = aw.parse_name(key)
    assert got.set_name == SET and got.init == datetime(2024, 1, 1) and got.url == f"s3://{key}"
    assert (
        aw.parse_name(f"{aw.BUCKET}/Derived/2023/FOUR_v200_GFS_2020093012_derived_fields.nc")
        is None
    )
    assert aw.family_of("PANG_v100_IFS") == "ifs" and aw.family_of(SET) == "gfs"
    assert set(aw.SETS["gfs"]) | set(aw.SETS["ifs"]) == {s for fam in aw.SETS.values() for s in fam}


def test_list_files_filters_by_range_and_name():
    """Listing keeps whole files in range, by initialisation."""

    class FS:
        def find(self, path):
            assert path == f"{aw.BUCKET}/{SET}/2024"
            return [
                f"{aw.BUCKET}/{SET}/2024/0102/{SET}_2024010212_f000_f240_06.nc",
                f"{aw.BUCKET}/{SET}/2024/0101/{SET}_2024010100_f000_f240_06.nc",
                f"{aw.BUCKET}/{SET}/2024/0301/{SET}_2024030100_f000_f240_06.nc",
                f"{aw.BUCKET}/{SET}/2024/0101/index.html",
            ]

    got = aw.list_files([SET], date(2024, 1, 1), date(2024, 1, 31), fs=FS())[SET]
    assert [s.init for s in got] == [datetime(2024, 1, 1), datetime(2024, 1, 2, 12)]


def test_append_orders_late_goes_aside_and_values_match(archive, local_config):
    """Appends are incremental; an older init lands in late/; values match the files."""
    src, registry, config = archive
    inits = [
        "2024-01-01T00:00:00",
        "2024-01-01T12:00:00",
        "2024-01-02T00:00:00",
        "2024-01-02T12:00:00",
    ]
    sources = make_sources(src, inits)
    repo = open_repo(local_config, config)

    assert aw.append_inits(repo, SET, sources[:1] + sources[2:3], registry, 1)["appended"] == 2
    got = aw.append_inits(repo, SET, sources, registry, 1)
    assert got["appended"] == 1 and got["late"] == 1 and got["skipped"] == []
    again = aw.append_inits(repo, SET, sources, registry, 1)
    assert again["appended"] == 0 and again["late"] == 0

    reader = open_reader(local_config, config, src)
    session = reader.readonly_session("main")
    main = xr.open_zarr(session.store, group=SET, consolidated=False)
    late = xr.open_zarr(session.store, group=f"late/{SET}", consolidated=False)
    assert list(main.init_time.values.astype("datetime64[h]").astype(str)) == [
        "2024-01-01T00",
        "2024-01-02T00",
        "2024-01-02T12",
    ]
    assert list(late.init_time.values.astype("datetime64[h]").astype(str)) == ["2024-01-01T12"]
    assert main.lead_time.values.tolist() == [i * 6 * 3600 * 10**9 for i in range(5)]
    assert "no data copied" in main.attrs["virtual_source"]
    assert "no restrictions" in main.attrs["license"]
    for source in (sources[0], sources[2], sources[3]):
        want = xr.open_dataset(source.url.removeprefix("file://"))
        i = main.indexes["init_time"].get_loc(source.init)
        for var in ("t2", "u"):
            np.testing.assert_array_equal(main[var].isel(init_time=i).values, want[var].values)
    assert (
        aw.readback(
            reader,
            SET,
            [sources[0], sources[2], sources[3]],
            lambda s: xr.open_dataset(s.url.removeprefix("file://")),
        )
        == 3
    )


def test_mismatched_file_is_reported_not_written(archive, local_config):
    """A file with other variables is skipped with a reason, and the rest is written."""
    src, registry, config = archive
    good = make_sources(src, ["2024-01-01T00:00:00"])
    bad_path = src / f"{SET}_2024010112_f000_f240_06.nc"
    fake_file(bad_path, "2024-01-01T12:00:00", 9, drop="u")
    bad = aw.Source(SET, datetime(2024, 1, 1, 12), f"file://{bad_path}")
    repo = open_repo(local_config, config)
    got = aw.append_inits(repo, SET, good + [bad], registry, 1)
    assert got["appended"] == 1 and len(got["skipped"]) == 1
    assert "differ" in got["skipped"][0][1]


def test_second_writer_is_refused(archive, local_config):
    """A store with a writer claimed by another name refuses a second writer."""
    from planetary_datasets.providers.odim.pvol import WriterError, claim_writer

    src, registry, config = archive
    sources = make_sources(src, ["2024-01-01T00:00:00"])
    repo = open_repo(local_config, config)
    claim_writer(repo, "other@host:1:x")
    with pytest.raises(WriterError):
        aw.append_inits(repo, SET, sources, registry, 1)


def local_open(source):
    """The source file opened directly."""
    return xr.open_dataset(source.url.removeprefix("file://"))


def test_transient_open_failure_is_retried(archive, local_config, monkeypatch):
    """A file that fails once is retried and written, not left out."""
    src, registry, config = archive
    sources = make_sources(src, ["2024-01-01T00:00:00", "2024-01-01T12:00:00"])
    calls = {"n": 0}
    real = aw.open_one

    def flaky(source, reg):
        calls["n"] += 1
        if calls["n"] == 1:
            raise OSError("connection reset")
        return real(source, reg)

    monkeypatch.setattr(aw, "open_one", flaky)
    repo = open_repo(local_config, config)
    got = aw.append_inits(repo, SET, sources, registry, 1, pause=0)
    assert got["appended"] == 2 and got["skipped"] == []


def test_persistent_open_failure_raises_and_writes_nothing_newer(
    archive, local_config, monkeypatch
):
    """A file that will not open stops the batch: the newer init is not written past it."""
    src, registry, config = archive
    sources = make_sources(src, ["2024-01-01T00:00:00", "2024-01-01T12:00:00"])
    real = aw.open_one

    def down(source, reg):
        if source.init.hour == 0:
            raise OSError("down")
        return real(source, reg)

    monkeypatch.setattr(aw, "open_one", down)
    repo = open_repo(local_config, config)
    with pytest.raises(OSError):
        aw.append_inits(repo, SET, sources, registry, 1, pause=0)
    session = repo.readonly_session("main")
    assert len(aw.stored_inits(session, SET)) == 0


def test_run_holds_one_claim_reads_back_and_fails_on_skips(archive, local_config, monkeypatch):
    """The claim spans every batch, the readback runs, and skipped files fail the run."""
    import zarr

    src, registry, config = archive
    inits = [f"2024-01-0{d}T{h}:00:00" for d in (1, 2) for h in ("00", "12")]
    sources = make_sources(src, inits)
    repo = open_repo(local_config, config, src)
    seen = []
    real = aw._append

    def spy(repo_, *args):
        root = zarr.open_group(repo_.readonly_session("main").store, mode="r")
        seen.append(root.attrs.get("writer"))
        return real(repo_, *args)

    monkeypatch.setattr(aw, "_append", spy)
    totals = aw.run(repo, {SET: sources}, registry, local_open, batch=1, workers=1, pause=0)
    assert totals[SET]["appended"] == 4 and totals[SET]["checked"] >= 3
    assert len(seen) == 4 and seen[1] == seen[2] == seen[3] and seen[1]
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root.attrs["writer"] == ""

    bad = src / f"{SET}_2024010312_f000_f240_06.nc"
    fake_file(bad, "2024-01-03T12:00:00", 5, drop="u")
    extra = aw.Source(SET, datetime(2024, 1, 3, 12), f"file://{bad}")
    with pytest.raises(aw.SkippedFiles):
        aw.run(repo, {SET: [*sources, extra]}, registry, local_open, pause=0, workers=1)


def test_readback_detects_a_wrong_value_in_late_group(archive, local_config):
    """A comparison file that differs from what the references read fails the readback."""
    src, registry, config = archive
    sources = make_sources(src, ["2024-01-02T00:00:00", "2024-01-01T00:00:00"])
    repo = open_repo(local_config, config, src)
    aw.append_inits(repo, SET, sources[:1], registry, 1)
    aw.append_inits(repo, SET, sources, registry, 1)
    assert aw.readback(repo, SET, sources, local_open) == 2

    def tampered(source):
        ds = local_open(source).load()
        ds["u"] = ds["u"] + 1
        return ds

    with pytest.raises(AssertionError):
        aw.readback(repo, SET, sources[1:], tampered)


def test_missing_year_is_not_retried(monkeypatch):
    """A listing that finds no such year is skipped at once, not retried."""
    slept = []
    monkeypatch.setattr(aw.time, "sleep", slept.append)

    class FS:
        def find(self, path):
            raise FileNotFoundError(path)

    assert aw.list_files([SET], date(2019, 1, 1), date(2019, 12, 31), fs=FS()) == {SET: []}
    assert slept == []


def test_store_prefixes_are_under_the_bkr_product():
    """Stores sit under bkr/, whose folders are the source.coop product's top-level ones."""
    assert aw.STORE_PREFIXES == {
        "gfs": "bkr/gfs/virtualized/aiwp_mlwp.icechunk",
        "ifs": "bkr/ifs/virtualized/aiwp_mlwp.icechunk",
    }
