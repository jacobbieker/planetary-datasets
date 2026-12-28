"""VIIRS NODD swath reference stores, against tiny synthetic granules on the local disk."""

from __future__ import annotations

import datetime as dt
import pathlib

import numpy as np
import pytest
import xarray as xr

from planetary_datasets.providers.virtualized import viirs_nodd_refs as v

SHAPE = (8, 16)
DAY = dt.date(2026, 12, 20)


@pytest.fixture(autouse=True)
def small_granules(monkeypatch):
    monkeypatch.setitem(v.PRODUCTS, "lst", ("JPSSRR_LST", SHAPE))


def lst_file(root: pathlib.Path, start: str, created: str = "20261221000000", seed: int = 0):
    """One granule laid out like NOAA's: gzip+shuffle swaths, a 1-D axis, a scalar, corners."""
    import h5py

    folder = root / "JPSSRR_LST" / f"{start[:4]}/{start[4:6]}/{start[6:8]}"
    folder.mkdir(parents=True, exist_ok=True)
    stop = f"{start[:12]}{int(start[12:14]) + 1:02d}{start[14]}"
    path = folder / f"LST_v2r2_n21_s{start}_e{stop}_c{created}.nc"
    rng = np.random.default_rng(seed)
    values = {
        "LST": rng.integers(-500, 500, SHAPE).astype("int16"),
        "Latitude": rng.random(SHAPE).astype("float32"),
    }
    with h5py.File(path, "w") as f:
        for name, data in values.items():
            f.create_dataset(
                name, data=data, chunks=(4, 8), compression="gzip", shuffle=True, fillvalue=0
            )
        f.create_dataset("Rows", data=np.arange(SHAPE[0], dtype="float32"))
        f.create_dataset("Mean_LST", data=np.float32(1.0))
        f.create_dataset("Cube", data=np.zeros((2, *SHAPE), "float32"), chunks=(2, 4, 8))
        for i, corner in enumerate(v.CORNERS):
            f.attrs[f"{corner}_lat"] = np.array([10.0 + i], dtype="float32")
            f.attrs[f"{corner}_lon"] = np.array([20.0 + i], dtype="float32")
    return path, values


@pytest.fixture
def archive(tmp_path, local_config, monkeypatch):
    """A local stand-in for the n21 bucket, and a store that can reference it."""
    import icechunk
    import obstore

    root = tmp_path / "bucket"
    root.mkdir()
    url = f"file://{root}"
    monkeypatch.setattr(v, "source", lambda satellite: (url, obstore.store.LocalStore(str(root))))

    def open_store(config, satellite, create=True):
        cfg = icechunk.RepositoryConfig()
        cfg.set_virtual_chunk_container(
            icechunk.VirtualChunkContainer(f"{url}/", icechunk.local_filesystem_store(str(root)))
        )
        creds = icechunk.containers_credentials(
            {f"{url}/": icechunk.credentials.LocalFileSystemAccess}
        )
        return icechunk.Repository.open_or_create(
            config.icechunk_storage(v.STORE), cfg, authorize_virtual_chunk_access=creds
        )

    monkeypatch.setattr(v, "open_store", open_store)
    return root


def read(local_config):
    repo = v.open_store(local_config, "n21")
    return repo, xr.open_zarr(
        repo.readonly_session("main").store, group="n21/lst", consolidated=False
    )


def test_a_reprocessed_granule_keeps_the_newest(archive):
    import obstore

    lst_file(archive, "202612200000014", created="20261221000000")
    lst_file(archive, "202612200000014", created="20261222000000")
    lst_file(archive, "202612200001271")
    granules = v.day_granules(obstore.store.LocalStore(str(archive)), "lst", DAY)
    assert [g[0] for g in granules] == ["202612200000014", "202612200001271"]
    assert granules[0][1].endswith("c20261222000000.nc")


def test_days_read_back_bit_for_bit_in_order_and_are_not_rewritten(archive, local_config):
    _, first = lst_file(archive, "202612200000014", seed=1)
    _, second = lst_file(archive, "202612200001271", seed=2)
    lst_file(archive, "202612210000014", seed=3)
    assert v.run("n21", "lst", local_config, end=DAY) == 2
    assert v.run("n21", "lst", local_config, end=DAY) == 0
    assert v.run("n21", "lst", local_config) == 1
    repo, ds = read(local_config)
    assert v.written_days(repo, "n21/lst") == ["2026-12-20", "2026-12-21"]
    assert ds.sizes["granule"] == 3
    assert (np.diff(ds["granule"].values.astype("int64")) > 0).all()
    np.testing.assert_array_equal(ds["LST"].values[0], first["LST"])
    np.testing.assert_array_equal(ds["Latitude"].values[1], second["Latitude"])
    assert set(ds.data_vars) >= {"LST", "Latitude", "corner_lat", "granule_name"}
    assert not {"Rows", "Mean_LST", "Cube"} & set(ds.data_vars)
    assert ds["corner_lat"].values[0].tolist() == [10.0, 11.0, 12.0, 13.0]
    assert ds["product_version"].values[0] == "v2r2"


def test_an_older_day_cannot_be_appended_behind_the_store(archive, local_config):
    lst_file(archive, "202612210000014")
    lst_file(archive, "202612200000014")
    v.write_day("n21", "lst", dt.date(2026, 12, 21), local_config)
    with pytest.raises(RuntimeError, match="not after"):
        v.write_day("n21", "lst", DAY, local_config)
