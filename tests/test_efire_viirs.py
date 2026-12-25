"""EFIRE-VIIRSI reference stores, against tiny synthetic granules on the local disk."""

from __future__ import annotations

import datetime as dt
import pathlib

import numpy as np
import pytest
import xarray as xr

from planetary_datasets.providers.virtualized import efire_viirs as e

LINES, SAMPLES = 8, 16
DAY = dt.date(2026, 12, 20)


@pytest.fixture(autouse=True)
def small_granules(monkeypatch):
    monkeypatch.setattr(e, "LINES", LINES)
    monkeypatch.setattr(e, "SAMPLES", SAMPLES)


def efire_file(root: pathlib.Path, start: str, created: str = "20261221000000", seed: int = 0):
    """One file laid out like NOAA's: gzip-chunked masks, a 24 x 100 subsample, no coordinates."""
    day = f"{start[:4]}/{start[4:6]}/{start[6:8]}"
    folder = root / e.EFIRE_PREFIX / day
    folder.mkdir(parents=True, exist_ok=True)
    stop = f"{start[:12]}{int(start[12:14]) + 1:02d}{start[14]}"
    path = folder / f"EFIRE-VIIRSI_v1r3_n20_s{start}_e{stop}_c{created}.nc"
    rng = np.random.default_rng(seed)
    ds = xr.Dataset(
        {
            "fire_mask": (("y", "x"), rng.integers(0, 10, (LINES, SAMPLES)).astype("uint8")),
            "fire_qa": (("y", "x"), rng.integers(0, 2**20, (LINES, SAMPLES)).astype("uint32")),
            "Sampled_Latitude": (("sy", "sx"), rng.random((3, 5)).astype("float32")),
        }
    )
    encoding = {
        "fire_mask": {"chunksizes": (4, 8), "zlib": True, "_FillValue": 255},
        "fire_qa": {"chunksizes": (2, 4), "zlib": True, "_FillValue": 4294967295},
        "Sampled_Latitude": {"zlib": True, "_FillValue": np.float32(-9999.0)},
    }
    ds.to_netcdf(path, engine="netcdf4", encoding=encoding)
    return path, ds


def geo_file(root: pathlib.Path, start: str, seed: int = 1):
    """A geolocation granule: one gzip+shuffle chunk per variable under NOAA's group."""
    import h5py

    folder = root / e.GEO_PREFIX / f"{start[:4]}/{start[4:6]}/{start[6:8]}"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"GITCO_j01_d{start[:8]}_t{start[8:]}_e0001259_b47140_c2026_oebc_ops.h5"
    rng = np.random.default_rng(seed)
    values = {}
    with h5py.File(path, "w") as f:
        group = f.create_group(e.GEO_GROUP)
        for name in e.GEO_VARIABLES:
            values[name] = rng.random((LINES, SAMPLES)).astype("float32")
            group.create_dataset(
                name,
                data=values[name],
                chunks=(LINES, SAMPLES),
                compression="gzip",
                shuffle=True,
                fillvalue=np.float32(-999.3),
            )
    return path, values


@pytest.fixture
def archive(tmp_path, local_config, monkeypatch):
    """A local stand-in for s3://noaa-nesdis-n20-pds, and a store that can reference it."""
    import icechunk
    import obstore

    root = tmp_path / "noaa-nesdis-n20-pds"
    root.mkdir()
    url = f"file://{root}"
    monkeypatch.setattr(e, "source", lambda satellite: (url, obstore.store.LocalStore(str(root))))

    def open_store(prefix, satellite, config, create=True):
        cfg = icechunk.RepositoryConfig(
            manifest=icechunk.config.ManifestConfig(
                splitting=icechunk.config.ManifestSplittingConfig.from_dict(
                    {
                        icechunk.config.ManifestSplitCondition.AnyArray(): {
                            icechunk.config.ManifestSplitDimCondition.DimensionName("granule"): 4
                        }
                    }
                )
            )
        )
        cfg.set_virtual_chunk_container(
            icechunk.VirtualChunkContainer(f"{url}/", icechunk.local_filesystem_store(str(root)))
        )
        creds = icechunk.containers_credentials(
            {f"{url}/": icechunk.credentials.LocalFileSystemAccess}
        )
        return icechunk.Repository.open_or_create(
            local_config.icechunk_storage(prefix), cfg, authorize_virtual_chunk_access=creds
        )

    monkeypatch.setattr(e, "open_store", open_store)
    return root


def read(local_config):
    repo = e.open_store(e.store_prefix("n20"), "n20", local_config)
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    return repo, ds


def test_store_names_and_days_go_newest_first():
    assert e.store_prefix("snpp") == "bkr/obs/fire/masks/efire_viirs_snpp.icechunk"
    days = [dt.date(2026, 1, d) for d in (3, 1, 2)]
    assert e.order_days(days) == sorted(days, reverse=True)


def test_geolocation_pairs_by_start_and_a_reprocessed_granule_keeps_the_newest(archive):
    import obstore

    efire_file(archive, "202612200000014", created="20261221000000")
    efire_file(archive, "202612200000014", created="20261222000000")
    efire_file(archive, "202612200001271")
    geo_file(archive, "202612200000014")
    granules = e.day_granules(obstore.store.LocalStore(str(archive)), DAY)
    assert [g[0] for g in granules] == ["202612200000014", "202612200001271"]
    assert granules[0][1].endswith("c20261222000000.nc")
    assert granules[0][2].startswith(f"{e.GEO_PREFIX}/2026/12/20/GITCO_j01_d20261220_t0000014")
    assert granules[1][2] is None


def test_a_day_reads_back_bit_for_bit_and_is_not_written_twice(archive, local_config):
    _, first = efire_file(archive, "202612200000014", seed=1)
    _, second = efire_file(archive, "202612200001271", seed=2)
    _, geo = geo_file(archive, "202612200000014")
    now = dt.datetime(2026, 12, 22)
    assert e.run("n20", local_config, now=now) == 2
    assert e.run("n20", local_config, now=now) == 0, "the ledger stops a rewrite"
    repo, ds = read(local_config)
    assert e.written_days(repo) == {"2026-12-20"}
    assert ds.sizes["granule"] == 2
    assert str(ds["granule"].values[0]).startswith("2026-12-20T00:00:01.400")
    np.testing.assert_array_equal(ds["fire_mask"].values[0], first["fire_mask"].values)
    np.testing.assert_array_equal(ds["fire_qa"].values[1], second["fire_qa"].values)
    np.testing.assert_array_equal(ds["Latitude"].values[0], geo["Latitude"])
    assert ds["geolocation_name"].values.tolist()[0].startswith("GITCO_")
    assert ds["geolocation_name"].values.tolist()[1] == ""
    assert ds["product_version"].values.tolist() == ["v1r3", "v1r3"]


def test_a_granule_without_geolocation_reads_as_fill(archive, local_config):
    efire_file(archive, "202612200000014")
    assert e.run("n20", local_config, now=dt.datetime(2026, 12, 22)) == 1
    _, ds = read(local_config)
    assert np.all(ds["Latitude"].values == np.float32(-999.3))
    assert ds["fire_mask"].values.shape == (1, LINES, SAMPLES)


def test_days_append_out_of_order_and_each_is_in_the_ledger(archive, local_config):
    efire_file(archive, "202612190000014")
    efire_file(archive, "202612200000014")
    now = dt.datetime(2026, 12, 22)
    assert e.run("n20", local_config, now=now, max_days=1) == 1
    repo, ds = read(local_config)
    assert e.written_days(repo) == {"2026-12-20"}, "newest first"
    assert e.run("n20", local_config, now=now) == 1
    repo, ds = read(local_config)
    assert e.written_days(repo) == {"2026-12-19", "2026-12-20"}
    assert ds.sortby("granule")["granule"].values[0] < ds["granule"].values[0]


def test_a_granule_of_another_size_is_left_out_not_written(archive, local_config, monkeypatch):
    efire_file(archive, "202612200000014")
    efire_file(archive, "202612200001271")
    monkeypatch.setattr(e, "LINES", LINES + 4)
    with pytest.raises(RuntimeError):
        e.write_day("n20", DAY, local_config)
    repo = e.open_store(e.store_prefix("n20"), "n20", local_config)
    assert e.written_days(repo) == set()
