"""Offline tests for the IOOS glider DAC store: the ERDDAP server is replaced by a fake."""

from __future__ import annotations

import shutil

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import erddap, ioos_gliders
from planetary_datasets.providers.observations.erddap import ErddapDataset, dataset_id_of
from planetary_datasets.providers.observations.ioos_gliders import (
    LEVEL_VARIABLES,
    IOOSGlidersProvider,
    open_ioos_gliders,
)


def deployment(dataset_id: str, profiles: list[str], levels: int, temp: float) -> xr.Dataset:
    """A DAC response: profile variables repeated on every level row."""
    rows = [(k, pd.Timestamp(t), j) for k, t in enumerate(profiles) for j in range(levels)]
    k, t, j = (np.array(c) for c in zip(*rows))
    ds = xr.Dataset(
        {
            "trajectory": (
                "row",
                np.array([dataset_id] * len(rows), dtype=object),
                {"cf_role": "trajectory_id"},
            ),  # fmt: skip
            "profile_id": ("row", (k + 1).astype("int32"), {"cf_role": "profile_id"}),
            "time": ("row", t.astype("datetime64[ns]")),
            "latitude": ("row", 40.0 + k * 0.01),
            "longitude": ("row", -70.0 - k * 0.01),
            "u": ("row", np.full(len(rows), 0.1)),
            "depth": ("row", (j * 2.0).astype("float32")),
            "depth_qc": ("row", np.ones(len(rows), "int8")),
            "temperature": ("row", (temp - j * 0.5).astype("float32")),
            "precise_time": ("row", t.astype("datetime64[ns]") + j * np.timedelta64(10, "s")),
        }
    )
    ds.attrs = {"title": dataset_id, "license": "CC0-1.0", "platform_type": "Slocum Glider"}
    return ds


INFO = "Row Type,Variable Name,Attribute Name,Data Type,Value\n" + "".join(
    f"variable,{name},,float,\n"
    for name in (
        "trajectory",
        "profile_id",
        "time",
        "latitude",
        "longitude",
        "u",
        "depth",
        "depth_qc",
        "temperature",
        "precise_time",
        "instrument_ctd",
    )  # fmt: skip
)


@pytest.fixture
def server(tmp_path, monkeypatch, local_config):
    responses = {
        "ru01-20240201T0000": deployment("ru01", ["2024-02-03T01:00", "2024-02-03T05:00"], 3, 10),
        "ru01-20240201T0000-delayed": deployment(
            "ru01", ["2024-02-03T01:00", "2024-02-03T03:00", "2024-02-03T05:00"], 5, 11
        ),
        "sg02-20240210T0000": deployment("sg02", ["2024-02-10T12:00"], 4, 20),
    }
    files = {}
    for dataset_id, ds in responses.items():
        files[dataset_id] = tmp_path / f"src_{dataset_id}.nc"
        ds.to_netcdf(files[dataset_id])
    requested: list[str] = []

    def get(url, dest=None, timeout=None, **kwargs):
        requested.append(url)
        if "/info/" in url:
            return INFO.encode()
        shutil.copy(files[dataset_id_of(url)], dest)
        return dest

    monkeypatch.setattr(erddap, "erddap_get", get)
    monkeypatch.setattr(ioos_gliders, "erddap_get", get)
    monkeypatch.setattr(IOOSGlidersProvider, "settled", lambda self, it, now=None: True)
    catalogue = [
        ErddapDataset(d, cdm_data_type="TrajectoryProfile",
                      min_time=pd.Timestamp("2024-02-01"), max_time=pd.Timestamp("2024-02-28"))
        for d in responses
    ]  # fmt: skip
    return catalogue, requested


def provider_with(catalogue) -> IOOSGlidersProvider:
    provider = IOOSGlidersProvider()
    provider._catalogue = (float("inf"), catalogue)
    return provider


def test_the_delayed_mode_dataset_replaces_the_real_time_one(server):
    catalogue, _ = server
    provider = provider_with(catalogue)
    ids = [d.dataset_id for d in provider.datasets_for(pd.Timestamp("2024-02-01"))]
    assert ids == ["ru01-20240201T0000-delayed", "sg02-20240210T0000"]


def test_only_stored_variables_the_dataset_has_are_requested(server):
    catalogue, _ = server
    provider = provider_with(catalogue)
    asked = provider.request_variables(catalogue[0])
    assert asked == ["profile_id", "time", "latitude", "longitude", "u", "depth", "depth_qc",
                     "temperature", "precise_time"]  # fmt: skip
    assert "instrument_ctd" not in asked


def test_a_month_is_stored_as_ragged_profiles(server):
    catalogue, requested = server
    provider = provider_with(catalogue)
    assert provider.run_partition(pd.Timestamp("2024-02-01"))
    repo = provider.get_icechunk_repo()
    assert "2024-02" in multidim.ledger(repo)
    data = [u for u in requested if "/tabledap/" in u]
    assert len(data) == 2 and all("temperature" in u for u in data)

    out = open_ioos_gliders("2024-02-01", "2024-03-01", repo=repo)
    assert out["dataset_id"].values.tolist() == ["ru01-20240201T0000-delayed"] * 3 + [
        "sg02-20240210T0000"
    ]
    assert out["profile_level_count"].values.tolist() == [5, 5, 5, 4]
    assert out.sizes["level"] == 19
    assert out["temperature"].values[:5].tolist() == [11.0, 10.5, 10.0, 9.5, 9.0]
    assert out["precise_time"].values[1] == np.datetime64("2024-02-03T01:00:10", "ns")
    assert np.isnan(out["salinity"].values).all()
    assert set(LEVEL_VARIABLES) <= set(out.data_vars)
    assert np.isnan(out["v"].values).all() and (out["u"].values == 0.1).all()
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    assert store["platform_type"].values.tolist() == ["Slocum Glider"] * 2

    # Already ledgered: nothing more is requested.
    before = len(requested)
    assert not provider.run_partition(pd.Timestamp("2024-02-01"))
    assert len(requested) == before


def test_the_asset_refuses_a_month_that_has_not_settled(local_config):
    import dagster as dg

    from dags.assets.ioos_gliders import ioos_gliders as asset

    context = dg.build_asset_context(partition_key="2099-01-01")
    with pytest.raises(RuntimeError, match="not settled"):
        asset(context)
