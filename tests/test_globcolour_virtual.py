"""The GlobColour reader, against a local Icechunk store of virtual references (no network)."""

import datetime
import os
import types

import numpy as np
import pytest
import xarray as xr
from zarr.core.sync import sync

from planetary_datasets.providers.virtualized import globcolour as gc

DAYS = np.array(["2026-01-30", "2026-01-31", "2026-02-01", "2026-02-02"], dtype="datetime64[ns]")
LAT = np.linspace(-0.5, 0.5, 4)
LON = np.linspace(10.0, 11.0, 4)


def day_values(i: int) -> np.ndarray:
    """The 4 x 4 field of day ``i``: distinct per day."""
    return (np.arange(16, dtype="f4").reshape(4, 4) + 100 * i).astype("f4")


@pytest.fixture
def source(tmp_path):
    """One raw float32 file per day, standing in for Copernicus's NetCDF files."""
    root = tmp_path / "src"
    root.mkdir()
    for i in range(len(DAYS)):
        path = root / f"day{i}.bin"
        path.write_bytes(day_values(i).tobytes())
        os.utime(path, (1_700_000_000, 1_700_000_000))  # a whole-second modification time
    return root


def modified(path) -> datetime.datetime:
    """The modification time of a file, as Icechunk records it for a checksum."""
    return datetime.datetime.fromtimestamp(int(os.stat(path).st_mtime), tz=datetime.timezone.utc)


@pytest.fixture
def repo(tmp_path, source):
    """A repository whose ``CHL`` chunks are byte ranges of the files in ``source``."""
    import icechunk

    prefix = f"{source.as_uri()}/"
    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(prefix, icechunk.local_filesystem_store(str(source)))
    )
    creds = icechunk.containers_credentials({prefix: icechunk.Credentials.LocalFileSystemAccess()})
    repo = icechunk.Repository.create(
        icechunk.local_filesystem_storage(str(tmp_path / "repo")),
        config=config,
        authorize_virtual_chunk_access=creds,
    )
    session = repo.writable_session("main")
    empty = xr.Dataset(
        {"CHL": (("time", "lat", "lon"), np.full((len(DAYS), 4, 4), -999.0, "f4"))},
        coords={"time": DAYS, "lat": LAT, "lon": LON},
    )
    empty["CHL"].attrs["units"] = "milligram m-3"
    empty.to_zarr(
        session.store,
        mode="w",
        consolidated=False,
        encoding={"CHL": {"chunks": (1, 4, 4), "_FillValue": -999.0, "compressors": None}},
    )
    sync(session.store.delete(f"CHL/c/{len(DAYS) - 1}/0/0"))  # the last day has no chunk
    for i in range(len(DAYS) - 1):
        path = source / f"day{i}.bin"
        session.store.set_virtual_ref(
            f"CHL/c/{i}/0/0",
            f"{prefix}day{i}.bin",
            offset=0,
            length=64,
            checksum=modified(path),
        )
    session.commit("virtual refs")
    return repo.reopen(authorize_virtual_chunk_access=creds)


def test_open_attaches_the_copernicus_terms(repo):
    """The licence, the exact credit wordings and the product DOI are on the Dataset."""
    ds = gc.open_globcolour(repo=repo)
    assert ds.attrs["license"] == "other"
    assert ds.attrs["doi"] == "10.48670/moi-00280"
    assert ds.attrs["attribution"] == (
        "E.U. Copernicus Marine Service Information; https://doi.org/10.48670/moi-00280"
    )
    assert ds.attrs["attribution_derived"].startswith("Generated using E.U. Copernicus Marine")
    assert "free of charge" in ds.attrs["license_note"]
    assert ds.attrs["product_id"] == "OCEANCOLOUR_GLO_BGC_L3_MY_009_103"
    assert "10.48670/moi-00280" in ds.attrs["citation"]
    assert list(ds.data_vars) == ["CHL"] and ds["CHL"].dtype == np.float32


def test_read_box_returns_the_bytes_of_the_referenced_files(repo):
    """A window of two readable days equals what is in the files, with the lat/lon box applied."""
    ds = gc.open_globcolour(repo=repo)
    box = gc.read_box(
        ds, "CHL", "2026-01-30", "2026-01-31", west=10.3, south=-0.6, east=10.7, north=0.2
    )
    assert box.dims == ("time", "lat", "lon")
    assert box.shape[0] == 2
    full = np.stack([day_values(0), day_values(1)])
    lat_ok = (LAT >= -0.6) & (LAT <= 0.2)
    lon_ok = (LON >= 10.3) & (LON <= 10.7)
    np.testing.assert_array_equal(box.values, full[:, lat_ok][:, :, lon_ok])


def test_variables_subset(repo):
    """Asking for a variable keeps only it."""
    assert list(gc.open_globcolour(repo=repo, variables=["CHL"]).data_vars) == ["CHL"]


def test_replaced_source_file_raises_instead_of_returning_bytes(repo, source, monkeypatch):
    """A file replaced after the references were written is StaleReference, not new bytes."""
    monkeypatch.setattr("time.sleep", lambda s: None)
    newer = source / "day2.bin"
    newer.write_bytes((day_values(2) * -1).tobytes())  # same size, different content
    stamp = 1_700_003_600
    os.utime(newer, (stamp, stamp))
    ds = gc.open_globcolour(repo=repo)
    with pytest.raises(gc.StaleReference, match="replaced"):
        gc.read_box(ds, "CHL", "2026-01-31", "2026-02-01", west=9, south=-1, east=12, north=1)
    # The days before it still read, and say so.
    ok = gc.read_box(ds, "CHL", "2026-01-30", "2026-01-31", west=9, south=-1, east=12, north=1)
    np.testing.assert_array_equal(ok.values[0], day_values(0))


def test_probe_and_last_readable_time_find_the_stale_suffix(repo, source):
    """Days from the replaced one on are unreadable; the last readable day is the one before."""
    ds = gc.open_globcolour(repo=repo)
    assert gc.last_readable_time(ds) == DAYS[2]  # day 3 has no reference
    assert gc.probe(ds, 2) and not gc.probe(ds, 3)
    for i in (2, 3):
        path = source / f"day{i}.bin"
        stamp = 1_700_003_600
        os.utime(path, (stamp, stamp))
    assert [gc.probe(ds, i) for i in range(4)] == [True, True, False, False]
    assert gc.last_readable_time(ds) == DAYS[1]


def test_nothing_readable_is_an_error(repo, source):
    """If even the first day is stale, last_readable_time says so."""
    for i in range(4):
        path = source / f"day{i}.bin"
        stamp = 1_700_003_600
        os.utime(path, (stamp, stamp))
    with pytest.raises(gc.StaleReference, match="first day"):
        gc.last_readable_time(gc.open_globcolour(repo=repo))


def test_other_errors_are_not_mistaken_for_stale(repo, monkeypatch):
    """A transient error is retried and finally raised as itself, never as StaleReference."""
    monkeypatch.setattr("time.sleep", lambda s: None)
    calls = []

    def failing(self, **kwargs):
        calls.append(1)
        raise ConnectionError("reset")

    monkeypatch.setattr(xr.DataArray, "load", failing)
    ds = gc.open_globcolour(repo=repo)
    with pytest.raises(ConnectionError):
        gc.read_box(
            ds, "CHL", "2026-01-30", "2026-01-31", west=9, south=-1, east=12, north=1, retries=3
        )
    assert len(calls) == 3


def test_a_missing_source_is_raised_after_one_attempt(repo, monkeypatch):
    """FileNotFoundError is permanent: not retried, and raised rather than returned as None."""
    monkeypatch.setattr("time.sleep", lambda s: None)
    calls = []

    def missing(self, **kwargs):
        calls.append(1)
        raise FileNotFoundError("gone")

    monkeypatch.setattr(xr.DataArray, "load", missing)
    ds = gc.open_globcolour(repo=repo)
    with pytest.raises(FileNotFoundError):
        gc.read_box(
            ds, "CHL", "2026-01-30", "2026-01-31", west=9, south=-1, east=12, north=1, retries=3
        )
    assert len(calls) == 1


def test_constants_and_stale_message():
    """The licence wording is exact and the stale test matches Icechunk's message."""
    assert gc.ATTRIBUTION_DERIVED == (
        "Generated using E.U. Copernicus Marine Service Information; "
        "https://doi.org/10.48670/moi-00280"
    )
    assert gc._is_stale(
        Exception("the checksum of the object owning the virtual chunk has changed (x)")
    )
    assert not gc._is_stale(Exception("connection reset"))


def make_stale(source, *days):
    """Replace the source files of ``days`` by newer ones with the same size."""
    for i in days:
        path = source / f"day{i}.bin"
        path.write_bytes((day_values(i) * -1).tobytes())
        os.utime(path, (1_700_003_600, 1_700_003_600))


def test_other_read_paths_raise_icechunk_errors_never_fill(repo, source, tmp_path):
    """.values, .compute() and to_netcdf of a replaced day raise; nothing returns NaN or fill."""
    import icechunk

    make_stale(source, 1)
    ds = gc.open_globcolour(repo=repo)
    day = ds["CHL"].isel(time=1)
    with pytest.raises(icechunk.StorageError, match="checksum"):
        day.values
    with pytest.raises(icechunk.StorageError, match="checksum"):
        day.compute()
    with pytest.raises(icechunk.StorageError, match="checksum"):
        ds.isel(time=[0, 1]).to_netcdf(tmp_path / "out.nc")
    np.testing.assert_array_equal(ds["CHL"].isel(time=0).values, day_values(0))


def test_a_day_without_a_reference_is_missing_not_fill(repo):
    """Icechunk reads an unreferenced chunk as fill; the reader calls that missing."""
    ds = gc.open_globcolour(repo=repo)
    assert np.isnan(ds["CHL"].isel(time=3).values).all()  # what a bare read gives
    with pytest.raises(gc.MissingReference, match="2026-02-02"):
        gc.read_box(ds, "CHL", "2026-02-02", "2026-02-02", west=9, south=-1, east=12, north=1)
    assert not gc.probe(ds, 3)


def test_a_box_across_180_is_refused(repo):
    """West greater than east is an error, not an empty array."""
    ds = gc.open_globcolour(repo=repo)
    with pytest.raises(ValueError, match="across 180"):
        gc.read_box(ds, "CHL", "2026-01-30", "2026-01-30", west=170, south=-1, east=-170, north=1)


def test_chl_units_are_checked(repo):
    """A store whose CHL is not linear mg m-3 is refused."""
    ds = gc.open_globcolour(repo=repo)
    assert ds["CHL"].attrs["units"] == "milligram m-3"
    session = repo.writable_session("main")
    import zarr

    zarr.open_group(session.store)["CHL"].attrs["units"] = "log10(milligram m-3)"
    session.commit("log units")
    with pytest.raises(ValueError, match="linear"):
        gc.open_globcolour(repo=repo)


def test_open_repo_authorises_every_source_container(monkeypatch):
    """open_repo reopens with an HttpAccess instance for each virtual chunk container."""
    import icechunk

    seen = {}

    class Repo:
        config = types.SimpleNamespace(
            virtual_chunk_containers={"https://s3.example/": object(), "https://b.example/": 1}
        )

        def reopen(self, authorize_virtual_chunk_access):
            seen.update(authorize_virtual_chunk_access)
            return "reopened"

    storages = []
    monkeypatch.setattr(icechunk, "http_storage", lambda url: storages.append(url) or "http")
    monkeypatch.setattr(icechunk, "s3_storage", lambda **kw: storages.append(kw["prefix"]) or "s3")
    monkeypatch.setattr(icechunk.Repository, "open", staticmethod(lambda storage: Repo()))
    assert gc.open_repo("fish-pace") == "reopened"
    assert gc.open_repo() == "reopened"  # the default is the 202611 store in bkr
    assert storages == [gc.STORE_URL, gc.BKR_PREFIX]
    assert set(seen) == {"https://s3.example/", "https://b.example/"}
    assert all(type(v) is type(icechunk.Credentials.HttpAccess()) for v in seen.values())

    class Bare(Repo):
        config = types.SimpleNamespace(virtual_chunk_containers={})

    monkeypatch.setattr(icechunk.Repository, "open", staticmethod(lambda storage: Bare()))
    with pytest.raises(RuntimeError, match="no virtual chunk containers"):
        gc.open_repo("202611", retries=1, fallback=False)
    with pytest.raises(ValueError, match="unknown store"):
        gc.open_repo("202603")


def test_probe_keys_follow_the_time_chunk_size():
    """With two days per chunk the key's time index is the chunk's, not the day's."""
    ds = xr.Dataset(
        {"CHL": (("time", "lat", "lon"), np.zeros((6, 512, 512), "f4"))},
        coords={"time": np.arange(6)},
    )
    ds["CHL"].encoding["chunks"] = (2, 256, 256)
    key, (lat, lon) = gc._chunk_key(ds, 5, "CHL")
    assert key == f"CHL/c/2/{lat.start // 256}/{lon.start // 256}"
    assert gc._chunk_key(ds, 0, "CHL")[0].startswith("CHL/c/0/")
    assert gc._chunk_key(ds, 1, "CHL")[0].startswith("CHL/c/0/")


def fallback_setup(monkeypatch, primary_error, fish_pace_repo):
    """Make the bkr store raise ``primary_error`` and the fish-pace store open as given."""
    import icechunk

    class Primary:
        config = types.SimpleNamespace(virtual_chunk_containers={"https://s3.example/": object()})

        def reopen(self, authorize_virtual_chunk_access):
            return fish_pace_repo

    def opener(storage):
        if storage == "s3":
            raise primary_error
        return Primary()

    monkeypatch.setattr(icechunk, "http_storage", lambda url: "http")
    monkeypatch.setattr(icechunk, "s3_storage", lambda **kw: "s3")
    monkeypatch.setattr(icechunk.Repository, "open", staticmethod(opener))
    monkeypatch.setattr("time.sleep", lambda seconds: None)


def test_open_repo_falls_back_to_fish_pace_with_a_warning_and_stale_days_still_raise(
    repo, source, monkeypatch
):
    """A missing bkr store gives the old store and a warning; its stale days still raise."""
    import icechunk
    from loguru import logger

    fallback_setup(monkeypatch, icechunk.RepositoryNotFoundError("gone"), repo)
    make_stale(source, 1)
    messages = []
    sink = logger.add(lambda message: messages.append(str(message)), level="WARNING")
    try:
        ds = gc.open_globcolour()
    finally:
        logger.remove(sink)
    assert any("falling back to the fish-pace store" in text for text in messages)
    with pytest.raises(gc.StaleReference):
        gc.read_box(ds, "CHL", "2026-01-31", "2026-02-01", west=9, south=-1, east=12, north=1)


def test_open_repo_does_not_fall_back_on_other_errors(repo, monkeypatch):
    """Anything but a missing store is raised; fallback=False raises the missing store as well."""
    import icechunk

    fallback_setup(monkeypatch, ConnectionError("down"), repo)
    with pytest.raises(ConnectionError):
        gc.open_repo("202611", retries=1)
    fallback_setup(monkeypatch, icechunk.RepositoryNotFoundError("gone"), repo)
    with pytest.raises(icechunk.RepositoryNotFoundError):
        gc.open_repo("202611", retries=1, fallback=False)
