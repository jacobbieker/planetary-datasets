"""The GlobColour reader, against a local Icechunk store of virtual references (no network)."""

import datetime
import os
import types

import numpy as np
import pytest
import xarray as xr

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
    creds = icechunk.containers_credentials({prefix: icechunk.credentials.LocalFileSystemAccess})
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
    for i in range(len(DAYS)):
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
        gc.read_box(ds, "CHL", "2026-01-31", "2026-02-02", west=9, south=-1, east=12, north=1)
    # The days before it still read, and say so.
    ok = gc.read_box(ds, "CHL", "2026-01-30", "2026-01-31", west=9, south=-1, east=12, north=1)
    np.testing.assert_array_equal(ok.values[0], day_values(0))


def test_probe_and_last_readable_time_find_the_stale_suffix(repo, source):
    """Days from the replaced one on are unreadable; the last readable day is the one before."""
    ds = gc.open_globcolour(repo=repo)
    assert gc.last_readable_time(ds) == DAYS[-1]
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


def test_other_errors_are_not_mistaken_for_stale(monkeypatch):
    """A transient error is retried and finally raised as itself, never as StaleReference."""
    monkeypatch.setattr("time.sleep", lambda s: None)
    calls = []

    class Block:
        def load(self):
            calls.append(1)
            raise ConnectionError("reset")

    sliced = types.SimpleNamespace(sel=lambda **kw: Block())
    ds = {"CHL": sliced, "lat": types.SimpleNamespace(values=np.array([1.0, 2.0]))}
    with pytest.raises(ConnectionError):
        gc.read_box(
            ds, "CHL", "2026-01-01", "2026-01-02", west=0, south=0, east=1, north=1, retries=3
        )
    assert len(calls) == 3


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
