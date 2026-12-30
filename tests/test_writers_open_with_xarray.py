"""Writers that build arrays with zarr directly must leave stores ``xr.open_datatree`` opens.

xarray needs ``dimension_names`` on every array of a zarr v3 store; one array without them
makes the whole store fail to open (``KeyError: 'Zarr object is missing the
dimension_names metadata'``). Each test builds a small local store with the real writer and
opens it the way an outside reader would.
"""

from __future__ import annotations

import hashlib

import icechunk
import numpy as np
import pytest
import xarray as xr
import zarr
from test_zenodo_labels import FILES as ZENODO_FILES
from test_zenodo_labels import fake as fake_zenodo

from planetary_datasets.common import granule_index as gi
from planetary_datasets.providers.observations import aij_wind_benchmarks as aij
from planetary_datasets.providers.observations import sondehub as sondehub_module
from planetary_datasets.providers.observations import zenodo_labels as zl
from planetary_datasets.providers.virtualized import gefsv12_reforecast as gefs


def _open(repo) -> xr.DataTree:
    store = repo.readonly_session("main").store
    return xr.open_datatree(store, engine="zarr", consolidated=False)


def _no_array_lacks_dimension_names(repo) -> None:
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    missing = [
        path
        for path, node in root.members(max_depth=None)
        if isinstance(node, zarr.Array) and node.ndim and node.metadata.dimension_names is None
    ]
    assert not missing, f"arrays without dimension_names: {missing}"


def _local_repo(tmp_path) -> icechunk.Repository:
    return icechunk.Repository.create(icechunk.local_filesystem_storage(str(tmp_path / "r")))


def test_granule_index_opens_as_a_child_of_its_store(tmp_path):
    """The sorted index gets its own dim, so it is not aligned against the unsorted parent."""
    repo = _local_repo(tmp_path)
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w")
    time = np.array([30, 10, 20, 50, 40], dtype="int64")
    t = root.create_array("time", shape=(5,), dtype="int64", chunks=(2,), dimension_names=("time",))
    t[:] = time
    t.attrs.update({"units": "seconds since 1970-01-01", "calendar": "standard"})
    d = root.create_array("data", shape=(5,), dtype="float32", dimension_names=("time",))
    d[:] = np.arange(5, dtype="float32")
    session.commit("data")
    gi.write_index(repo, code_sha="abc")
    _no_array_lacks_dimension_names(repo)
    tree = _open(repo)
    index = tree[gi.GROUP].to_dataset(inherit=False)
    assert set(index.sizes) == {gi.INDEX_DIM}
    assert index["position"].values.tolist() == [1, 2, 0, 4, 3]
    assert tree["data"].values.tolist() == [0, 1, 2, 3, 4]


def test_gefs_skipped_files_sidecar_opens(tmp_path):
    """The skipped-files sidecar arrays share one dim at the store root."""
    repo = _local_repo(tmp_path)
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w")
    gefs._note_skipped(root, [(f"{gefs.BUCKET}/{gefs.ROOT}/a.grib2", "truncated")])
    gefs._note_skipped(root, [(f"{gefs.BUCKET}/{gefs.ROOT}/b.grib2", "missing")])
    session.commit("skipped")
    _no_array_lacks_dimension_names(repo)
    ds = _open(repo).to_dataset()
    assert ds.sizes[gefs.SKIPPED_DIM] == 2
    assert ds["skipped_files_key"].values.tolist() == ["a.grib2", "b.grib2"]


def test_zenodo_label_store_opens(local_config, monkeypatch, tmp_path):
    """Raw file blobs are on ``<name>_byte``, the name the existing stores were patched with."""
    fake_zenodo(monkeypatch)
    repo = local_config.icechunk_repo(zl.store_prefix("fronts/test"))
    assert zl.ingest(repo, "fronts/dwd", tmp_path) is True
    _no_array_lacks_dimension_names(repo)
    raw = _open(repo)["raw"].to_dataset()
    assert bytes(raw["a_zip"].values) == ZENODO_FILES["a.zip"]
    assert raw["a_zip"].dims == ("a_zip_byte",)


def test_aij_wind_benchmark_store_opens(local_config, monkeypatch):
    """Raw file blobs of a case are on ``<name>_byte``."""
    body = b"solid x\nendsolid x\n"
    entry = {"key": "BD_caseE.stl", "size": len(body), "md5": hashlib.md5(body).hexdigest()}  # noqa: S324
    monkeypatch.setattr(aij, "list_files", lambda record: [{**entry, "url": entry["key"]}])
    monkeypatch.setattr(aij, "fetch_file", lambda e: body)
    repo = local_config.icechunk_repo("bkr/obs/urban/aij_test.icechunk")
    assert aij.ingest(repo, {"caseE": "15429018"}) == ["caseE"]
    _no_array_lacks_dimension_names(repo)
    raw = _open(repo)["caseE/raw"].to_dataset()
    assert bytes(raw["BD_caseE_stl"].values) == body


@pytest.fixture
def rectilinear_enabled():
    """The flight store's obs arrays use rectilinear chunks, still behind a zarr flag."""
    with zarr.config.set({"array.rectilinear_chunks": True}):
        yield


def test_sondehub_flight_store_opens(local_config, rectilinear_enabled):
    """Ragged store: samples on ``obs``, flight metadata on ``flight``, the index apart."""
    repo = sondehub_module.SondehubProvider(config=local_config).flight_repo()
    writer = sondehub_module.FlightWriter(repo, target_chunk_points=50)
    for index, (serial, n) in enumerate((("AAA", 30), ("BBB", 70))):
        times = np.datetime64(f"2026-01-0{index + 1}T00:00") + np.arange(n).astype("m8[s]")
        ds = xr.Dataset(
            {"temperature": ("time", np.linspace(10, -50, n).astype("f4"))},
            coords={"time": times},
            attrs={"serial": serial, "launch_site": "06458"},
        )
        assert writer.add(ds)
    writer.commit("test")
    _no_array_lacks_dimension_names(repo)
    ds = _open(repo).to_dataset()
    assert ds.sizes[sondehub_module.OBS_DIM] == 100
    assert ds.sizes[sondehub_module.FLIGHT_DIM] == 2
    assert ds["obs_count"].values.tolist() == [30, 70]
    assert ds["_serial_sorted"].dims == (sondehub_module.SORTED_FLIGHT_DIM,)


def test_sondehub_icechunk_script_store_opens(tmp_path, rectilinear_enabled):
    """The standalone backfill writer (``sondehub_icechunk.py``) names its dims the same way."""
    import sondehub_icechunk

    path = str(tmp_path / "flights.icechunk")
    writer = sondehub_icechunk.FlightWriter(path, target_chunk_points=50)
    for index, (serial, n) in enumerate((("AAA", 30), ("BBB", 70))):
        times = np.datetime64(f"2026-01-0{index + 1}T00:00") + np.arange(n).astype("m8[s]")
        ds = xr.Dataset(
            {"temperature": ("time", np.linspace(10, -50, n).astype("f4"))},
            coords={"time": times},
            attrs={"serial": serial, "launch_site": "06458"},
        )
        assert writer.add(ds)
    writer.commit("test", force_index=True)
    repo = sondehub_icechunk.open_repo(path, create=False)
    _no_array_lacks_dimension_names(repo)
    ds = _open(repo).to_dataset()
    assert ds.sizes[sondehub_icechunk.OBS_DIM] == 100
    assert ds["obs_count"].values.tolist() == [30, 70]
    assert ds["_serial_sorted"].dims == (sondehub_icechunk.SORTED_FLIGHT_DIM,)
