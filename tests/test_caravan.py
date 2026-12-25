"""Offline tests for the Caravan store, on a small synthetic netCDF archive."""

from __future__ import annotations

import io
import tarfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr
import zarr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import caravan

DATES = pd.date_range("1951-01-01", periods=40, freq="D")


def nc_bytes(offset: float, dates=DATES) -> bytes:
    ds = xr.Dataset(
        {
            "streamflow": ("date", np.arange(len(dates), dtype="float32") + offset),
            "total_precipitation_sum": ("date", np.full(len(dates), offset, dtype="float32")),
        },
        coords={"date": dates},
        attrs={"Source": "x"},
    )
    return ds.to_netcdf(format="NETCDF3_64BIT")


def add(tar: tarfile.TarFile, name: str, payload: bytes) -> None:
    info = tarfile.TarInfo(name)
    info.size = len(payload)
    tar.addfile(info, io.BytesIO(payload))


@pytest.fixture
def archive(tmp_path):
    path = tmp_path / "Caravan-nc.tar.gz"
    with tarfile.open(path, "w:gz") as tar:
        for subset, ids in (
            ("camels", ["camels_01", "camels_02", "camels_03"]),
            ("lamah", ["lamah_1"]),
        ):
            base = f"Caravan-nc/attributes/{subset}"
            add(
                tar,
                f"{base}/attributes_other_{subset}.csv",
                (
                    "gauge_id,gauge_name,gauge_lat\n"
                    + "".join(f'{i},"Name, {i}",1.5\n' for i in ids)
                ).encode(),
            )
            add(
                tar,
                f"{base}/attributes_hydroatlas_{subset}.csv",
                ("gauge_id,elev\n" + "".join(f"{i},10.0\n" for i in ids)).encode(),
            )
            add(
                tar,
                f"{base}/attributes_caravan_{subset}.csv",
                ("gauge_id,p_mean\n" + "".join(f"{i},2.5\n" for i in ids)).encode(),
            )
        add(tar, "Caravan-nc/licenses/README.md", b"x")
        for k, gauge in enumerate(["camels_01", "camels_02", "camels_03"]):
            add(tar, f"Caravan-nc/timeseries/netcdf/camels/{gauge}.nc", nc_bytes(k))
        add(tar, "Caravan-nc/timeseries/netcdf/lamah/lamah_1.nc", nc_bytes(9, DATES[5:20]))
    return path


def test_attributes_are_prefixed_per_subset(archive):
    attrs = caravan.read_attributes(archive)
    assert set(attrs) == {"camels", "lamah"}
    assert attrs["camels"].loc["camels_02", "other_gauge_name"] == "Name, camels_02"
    assert attrs["camels"]["caravan_p_mean"].tolist() == [2.5] * 3


def test_gauge_outside_the_axis_is_refused():
    raw = nc_bytes(0, pd.date_range("1900-01-01", periods=3))
    with pytest.raises(ValueError, match="outside"):
        caravan.gauge_series(raw, caravan.time_axis())


def test_ingest_writes_groups_in_batches_and_resumes(archive, local_config):
    repo = local_config.icechunk_repo("bkr/obs/caravan_test.icechunk")
    assert caravan.ingest_caravan(archive, repo, batch=2) == 3  # camels 2+1, lamah 1
    assert multidim.ledger(repo, "camels") == {"camels:00000", "camels:00001"}
    assert caravan.ingest_caravan(archive, repo, batch=2) == 0
    session = repo.readonly_session("main")
    camels = xr.open_zarr(session.store, group="camels", consolidated=False)
    assert camels.sizes["gauge"] == 3
    assert camels["streamflow"].sel(time="1951-01-02").values.tolist() == [1.0, 2.0, 3.0]
    assert np.isnan(camels["streamflow"].sel(time="1990-01-01").values).all()
    assert camels["other_gauge_name"].values.tolist() == [f"Name, camels_0{i}" for i in (1, 2, 3)]
    assert camels.attrs["license"].startswith("CC-BY-4.0")
    lamah = xr.open_zarr(session.store, group="lamah", consolidated=False)
    assert "share-alike" in lamah.attrs["license"]
    assert np.isnan(lamah["streamflow"].sel(time="1951-01-02").values).all()
    assert lamah["streamflow"].sel(time="1951-01-07").values.tolist() == [10.0]


def test_subset_filter(archive, local_config):
    repo = local_config.icechunk_repo("bkr/obs/caravan_test2.icechunk")
    assert caravan.ingest_caravan(archive, repo, subsets=["lamah"]) == 1
    assert multidim.ledger(repo, "camels") == set()


def test_store_root_carries_the_licence_and_attribution(archive, local_config):
    repo = local_config.icechunk_repo("bkr/obs/caravan_test3.icechunk")
    caravan.ingest_caravan(archive, repo, batch=2)
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root.attrs["license"] == caravan.STORE_ATTRS["license"]
    assert "Kratzert" in root.attrs["attribution"]
    assert caravan.write_store_attrs(repo) is False


def test_a_subset_without_attribute_tables_is_an_error(archive, local_config):
    repo = local_config.icechunk_repo("bkr/obs/caravan_test4.icechunk")
    with pytest.raises(ValueError, match="no attribute tables"):
        caravan.ingest_caravan(archive, repo, subsets=["hysets"])


def test_a_damaged_download_is_refused(tmp_path):
    path = tmp_path / "a.tar.gz"
    path.write_bytes(b"abc")
    caravan.verify_archive(path, 3, "900150983cd24fb0d6963f7d28e17f72")
    with pytest.raises(RuntimeError, match="expected 4"):
        caravan.verify_archive(path, 4, "900150983cd24fb0d6963f7d28e17f72")
    with pytest.raises(RuntimeError, match="md5"):
        caravan.verify_archive(path, 3, "0" * 32)


def test_a_missing_attribute_kind_is_an_error_on_the_default_path(tmp_path, local_config):
    path = tmp_path / "Caravan-nc.tar.gz"
    with tarfile.open(path, "w:gz") as tar:
        add(tar, "Caravan-nc/attributes/camels/attributes_other_camels.csv", b"gauge_id,x\ng1,1\n")
        add(
            tar, "Caravan-nc/attributes/camels/attributes_caravan_camels.csv", b"gauge_id,y\ng1,1\n"
        )
        add(tar, "Caravan-nc/timeseries/netcdf/camels/g1.nc", nc_bytes(0))
    repo = local_config.icechunk_repo("bkr/obs/caravan_test5.icechunk")
    with pytest.raises(ValueError, match="hydroatlas"):
        caravan.ingest_caravan(path, repo)


def test_a_subset_with_gauges_but_no_attributes_is_an_error(tmp_path, local_config):
    path = tmp_path / "Caravan-nc.tar.gz"
    with tarfile.open(path, "w:gz") as tar:
        add(tar, "Caravan-nc/timeseries/netcdf/camels/g1.nc", nc_bytes(0))
    repo = local_config.icechunk_repo("bkr/obs/caravan_test6.icechunk")
    with pytest.raises(ValueError, match="attribute"):
        caravan.ingest_caravan(path, repo)


def test_a_failed_verification_sets_the_archive_aside(tmp_path, monkeypatch):
    path = tmp_path / "Caravan-nc.tar.gz"
    path.write_bytes(b"abc")
    monkeypatch.setattr(caravan, "expected_archive", lambda: (3, "0" * 32))
    with pytest.raises(RuntimeError, match="md5"):
        caravan._verify_or_set_aside(path)
    assert not path.exists() and (tmp_path / "Caravan-nc.tar.gz.corrupt").exists()


def test_a_failed_record_lookup_leaves_the_archive_alone(tmp_path, monkeypatch):
    path = tmp_path / "Caravan-nc.tar.gz"
    path.write_bytes(b"abc")

    def lookup():
        raise RuntimeError("zenodo unreachable")

    monkeypatch.setattr(caravan, "expected_archive", lookup)
    with pytest.raises(RuntimeError, match="unreachable"):
        caravan._verify_or_set_aside(path)
    assert path.exists() and not (tmp_path / "Caravan-nc.tar.gz.corrupt").exists()
