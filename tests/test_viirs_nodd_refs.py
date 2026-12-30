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
        f["LST"].attrs["scale_factor"] = np.float32(0.01)
        f["LST"].attrs["add_offset"] = np.float32(150.0)
        f["LST"].attrs["valid_range"] = np.array([-500, 500], dtype="int16")
        f["LST"].attrs["units"] = "K"
        f["LST"].attrs["_FillValue"] = np.int16(0)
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
        repo.readonly_session("main").store,
        group="n21/lst",
        consolidated=False,
        mask_and_scale=False,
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


def test_an_older_day_goes_to_a_late_group_and_main_stays_ascending(archive, local_config):
    _, newer = lst_file(archive, "202612210000014", seed=1)
    _, older = lst_file(archive, "202612200000014", seed=2)
    v.write_day("n21", "lst", dt.date(2026, 12, 21), local_config)
    assert v.write_day("n21", "lst", DAY, local_config) == 1
    repo = v.open_store(local_config, "n21")
    assert v.written_days(repo, "n21/lst") == ["2026-12-21"]
    assert v.late_groups(repo, "n21/lst") == ["n21/lst_late1"]
    assert v.written_days(repo, "n21/lst_late1") == ["2026-12-20"]
    assert v.all_written_days(repo, "n21/lst") == {"2026-12-20", "2026-12-21"}
    store = repo.readonly_session("main").store
    main = xr.open_zarr(store, group="n21/lst", consolidated=False, mask_and_scale=False)
    late = xr.open_zarr(store, group="n21/lst_late1", consolidated=False, mask_and_scale=False)
    np.testing.assert_array_equal(main["LST"].values[0], newer["LST"])
    np.testing.assert_array_equal(late["LST"].values[0], older["LST"])
    with pytest.raises(RuntimeError, match="already written"):
        v.write_day("n21", "lst", DAY, local_config)


def test_a_second_late_day_before_the_late_tail_opens_another_late_group(archive, local_config):
    for day in ("20261222", "20261220", "20261221"):
        lst_file(archive, f"{day}0000014")
    v.write_day("n21", "lst", dt.date(2026, 12, 22), local_config)
    v.write_day("n21", "lst", dt.date(2026, 12, 21), local_config)
    v.write_day("n21", "lst", DAY, local_config)
    repo = v.open_store(local_config, "n21")
    assert v.late_groups(repo, "n21/lst") == ["n21/lst_late1", "n21/lst_late2"]
    assert v.written_days(repo, "n21/lst_late1") == ["2026-12-21"]
    assert v.written_days(repo, "n21/lst_late2") == ["2026-12-20"]


def test_run_includes_late_days_and_does_not_rewrite_them(archive, local_config):
    lst_file(archive, "202612210000014")
    lst_file(archive, "202612200000014")
    v.write_day("n21", "lst", dt.date(2026, 12, 21), local_config)
    assert v.run("n21", "lst", local_config) == 1
    assert v.run("n21", "lst", local_config) == 0


def test_a_run_claims_the_store_and_releases_it(archive, local_config):
    import zarr

    lst_file(archive, "202612200000014")
    seen = []
    real = v.write_day

    def spy(*args, **kwargs):
        root = zarr.open_group(
            v.open_store(local_config, "n21").readonly_session("main").store, mode="r"
        )
        seen.append(root.attrs.get("writer"))
        return real(*args, **kwargs)

    import pytest as _pytest

    with _pytest.MonkeyPatch.context() as patch:
        patch.setattr(v, "write_day", spy)
        v.run("n21", "lst", local_config, writer="me")
    assert len(seen) == 1 and seen[0].startswith("me@")
    root = zarr.open_group(
        v.open_store(local_config, "n21").readonly_session("main").store, mode="r"
    )
    assert root.attrs["writer"] == ""


def test_a_second_writer_is_refused_even_with_the_same_label(archive, local_config):
    import zarr

    from planetary_datasets.providers.odim.pvol import WriterError

    lst_file(archive, "202612200000014")
    repo = v.open_store(local_config, "n21")
    holder = v.writer_name("me")
    v.claim_writer(repo, holder)
    with pytest.raises(WriterError, match="me@"):
        v.run("n21", "lst", local_config, writer="me")
    assert v.written_days(repo, "n21/lst") == []
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root.attrs["writer"] == holder
    assert v.writer_name("me") != v.writer_name("me")


def test_release_claim_refuses_a_wrong_name_or_a_live_process_and_releases_a_stale_one(
    archive, local_config, capsys
):
    import os
    import socket

    import zarr

    repo = v.open_store(local_config, "n21")
    host = socket.gethostname()
    stale = f"old@{host}:999999999:abcd1234"
    v.claim_writer(repo, stale)
    assert v.release_claim(local_config, "n21", "other") == 1
    assert "not 'other'" in capsys.readouterr().out
    live = f"live@{host}:{os.getpid()}:abcd1234"
    v.release_writer(repo, stale)
    v.claim_writer(repo, live)
    assert v.release_claim(local_config, "n21", live) == 1
    assert "alive" in capsys.readouterr().out
    v.release_writer(repo, live)
    v.claim_writer(repo, stale)
    assert v.release_claim(local_config, "n21", stale) == 0
    assert "advisory" in capsys.readouterr().out
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root.attrs["writer"] == ""


def test_a_failed_release_does_not_hide_the_days_exception(archive, local_config, monkeypatch):
    lst_file(archive, "202612200000014")

    def boom(*args, **kwargs):
        raise OSError("day failed")

    def bad_release(*args, **kwargs):
        raise RuntimeError("release failed")

    monkeypatch.setattr(v, "write_day", boom)
    monkeypatch.setattr(v, "release_writer", bad_release)
    with pytest.raises(OSError, match="day failed"):
        v.run("n21", "lst", local_config)


def test_the_claim_is_released_when_a_day_fails(archive, local_config, monkeypatch):
    import zarr

    lst_file(archive, "202612200000014")

    def boom(*args, **kwargs):
        raise OSError("boom")

    monkeypatch.setattr(v, "write_day", boom)
    with pytest.raises(OSError):
        v.run("n21", "lst", local_config, writer="me")
    root = zarr.open_group(
        v.open_store(local_config, "n21").readonly_session("main").store, mode="r"
    )
    assert root.attrs["writer"] == ""


def test_packing_attributes_are_carried_so_values_decode(archive, local_config):
    _, first = lst_file(archive, "202612200000014", seed=1)
    v.write_day("n21", "lst", DAY, local_config)
    _, ds = read(local_config)
    assert ds["LST"].attrs["scale_factor"] == pytest.approx(0.01)
    assert ds["LST"].attrs["add_offset"] == pytest.approx(150.0)
    assert list(ds["LST"].attrs["valid_range"]) == [-500, 500]
    decoded = xr.decode_cf(ds)["LST"].values[0]
    expected = np.where(first["LST"] == 0, np.nan, first["LST"] * 0.01 + 150.0)
    np.testing.assert_allclose(decoded, expected, rtol=1e-6)


def test_a_transient_error_does_not_rewrite_the_group(archive, local_config, monkeypatch):
    lst_file(archive, "202612200000014")
    lst_file(archive, "202612210000014")
    v.write_day("n21", "lst", DAY, local_config)
    real = v._group_attrs

    def flaky(repo, group):
        raise ConnectionError("store unreachable")

    monkeypatch.setattr(v, "_group_attrs", flaky)
    with pytest.raises(ConnectionError):
        v.write_day("n21", "lst", dt.date(2026, 12, 21), local_config)
    monkeypatch.setattr(v, "_group_attrs", real)
    repo, ds = read(local_config)
    assert ds.sizes["granule"] == 1
    assert v.written_days(repo, "n21/lst") == ["2026-12-20"]
    assert real(repo, "n20/lst") == {}


def test_granules_starting_outside_the_day_are_left_out_and_recorded(archive, local_config):
    lst_file(archive, "202612200000014")
    lst_file(archive, "202612210000014")[0].rename(
        archive
        / "JPSSRR_LST/2026/12/20/LST_v2r2_n21_s202612210000014_e202612210000114_c20261221000000.nc"
    )
    v.write_day("n21", "lst", DAY, local_config)
    repo, ds = read(local_config)
    assert ds.sizes["granule"] == 1
    left = v._group_attrs(repo, "n21/lst")[v.LEFT_OUT_ATTR]
    assert list(left) == ["2026-12-20"] and "outside" in left["2026-12-20"][0]


def test_a_real_open_error_in_write_day_leaves_the_store_unchanged(
    archive, local_config, monkeypatch
):
    import zarr

    lst_file(archive, "202612200000014")
    lst_file(archive, "202612210000014")
    v.write_day("n21", "lst", DAY, local_config)
    repo = v.open_store(local_config, "n21")
    tip = repo.lookup_branch("main")
    ledger = v.written_days(repo, "n21/lst")

    def broken(*args, **kwargs):
        raise ConnectionError("store unreachable")

    with monkeypatch.context() as patched:
        patched.setattr(zarr, "open_group", broken)
        with pytest.raises(ConnectionError):
            v.write_day("n21", "lst", dt.date(2026, 12, 21), local_config)
    repo = v.open_store(local_config, "n21")
    assert repo.lookup_branch("main") == tip
    assert v.written_days(repo, "n21/lst") == ledger == ["2026-12-20"]


@pytest.mark.parametrize("product,folder", [("aod", "VIIRS-JRR-AOD"), ("adp", "VIIRS-JRR-ADP")])
def test_aerosol_products_are_known_and_their_names_parse(product, folder):
    """The JRR aerosol optical depth and detection products are 768 x 3200 swaths."""
    assert v.PRODUCTS[product] == (folder, (768, 3200))
    name = f"{folder[5:]}_v3r2_n21_s202612200027204_e202612200028450_c202612200054175.nc"
    match = v._NAME.match(name)
    assert match["prod"] == folder[5:] and match["version"] == "v3r2" and match["sat"] == "n21"


def _shorten_created(repo, group, rows):
    """Make ``granule_created`` start ``rows`` granules late, as the lst groups once did."""
    import zarr

    session = repo.writable_session("main")
    node = zarr.open_group(session.store, path=group, mode="r+")
    old = node["granule_created"]
    values = old[...][rows:]
    new = node.create_array(
        "granule_created",
        shape=(len(values),),
        chunks=old.chunks,
        dtype=old.dtype,
        fill_value=old.fill_value,
        dimension_names=old.metadata.dimension_names,
        attributes=dict(old.attrs),
        overwrite=True,
    )
    new[...] = values
    session.commit("shorten")


def test_append_refused_while_an_array_is_short(archive, local_config):
    """A ragged group is not appended to: the append would keep it misaligned."""
    lst_file(archive, "202612200000014", seed=1)
    lst_file(archive, "202612210000014", seed=2)
    v.write_day("n21", "lst", DAY, local_config)
    repo = v.open_store(local_config, "n21")
    _shorten_created(repo, "n21/lst", 1)
    assert v.ragged_arrays(repo.readonly_session("main").store, "n21/lst") == {"granule_created": 0}
    with pytest.raises(RuntimeError, match="shorter than granule"):
        v.write_day("n21", "lst", dt.date(2026, 12, 21), local_config)


def test_rebuild_granule_created_from_names(archive, local_config):
    """A late-starting granule_created is rebuilt full length from granule_name's _c field."""
    lst_file(archive, "202612200000014", seed=1)
    lst_file(archive, "202612200001271", seed=2)
    lst_file(archive, "202612210000014", seed=3)
    v.run("n21", "lst", local_config)
    repo = v.open_store(local_config, "n21")
    store = repo.readonly_session("main").store
    import zarr

    want = zarr.open_group(store, path="n21/lst", mode="r")["granule_created"][...].tolist()
    _shorten_created(repo, "n21/lst", 2)
    summary = v.rebuild_granule_created(repo, ["n21/lst"])
    assert summary["n21/lst"] == {"granules": 3, "recovered": 2}
    node = zarr.open_group(repo.readonly_session("main").store, path="n21/lst", mode="r")
    assert node["granule_created"][...].tolist() == want
    assert v.ragged_arrays(repo.readonly_session("main").store, "n21/lst") == {}
    assert "granule_created" in node.attrs["revisions"]
    # Appends work again afterwards.
    lst_file(archive, "202612220000014", seed=4)
    assert v.write_day("n21", "lst", dt.date(2026, 12, 22), local_config) == 1
