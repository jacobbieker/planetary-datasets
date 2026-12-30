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
        attrs={
            "initialization_time": init.replace("T", "T") + ":00:00" if len(init) == 13 else init
        },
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


def open_repo(local_config, config, name="test/aiwp.icechunk"):
    """The store opened for writing."""
    return local_config.icechunk_repo(name, config=config)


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
