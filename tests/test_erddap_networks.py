"""Offline tests for the ERDDAP point networks: IOOS sensors, EMODnet, OOI, Saildrone."""

from __future__ import annotations

import shutil

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from planetary_datasets.common import multidim
from planetary_datasets.providers.observations import erddap
from planetary_datasets.providers.observations.emodnet_physics import EMODnetPhysicsProvider
from planetary_datasets.providers.observations.erddap import ErddapDataset, dataset_id_of
from planetary_datasets.providers.observations.ioos_sensors import (
    IOOSSensorsProvider,
    open_ioos_sensors,
)
from planetary_datasets.providers.observations.ooi import OOIProvider
from planetary_datasets.providers.observations.saildrone import SaildroneProvider

FEB = pd.Timestamp("2024-02-01")


def entry(dataset_id: str, kind: str = "TimeSeries") -> ErddapDataset:
    return ErddapDataset(dataset_id, cdm_data_type=kind, min_time=pd.Timestamp("2024-01-01"))


@pytest.mark.parametrize(
    "provider, kept, dropped",
    [
        (
            IOOSSensorsProvider,
            [entry("noaa_nos_co_ops_8770752"), entry("ism-aoos-x", "TimeSeriesProfile")],
            [entry("gov_noaa_awc_ksql"), entry("ru30-glider", "TrajectoryProfile")],
        ),
        (
            EMODnetPhysicsProvider,
            [
                entry("ERD_EP_SLEV_NRT_60m"),
                entry("ICES_CTD", "TimeSeriesProfile"),
                entry("UHSLC_global_hourly_fast"),
            ],  # fmt: skip
            [
                entry("ArgoFloats", "TrajectoryProfile"),
                entry("UHSLC_global_daily_fast"),
                entry("EP_PLATFORMS_METADATA", "Other"),
            ],  # fmt: skip
        ),
        (OOIProvider, [entry("ooi-ce01issm-rid16-02-flortd000")], [entry("x", "Other")]),
        (
            SaildroneProvider,
            [entry("sd1043", "Trajectory"), entry("sd1031_hurricane_2021", "Trajectory")],
            [
                entry("all_swfsc_2021", "Trajectory"),
                entry("fisheries_2020_all", "Trajectory"),
                entry("saildrone_2017_arctic_flux"),
            ],  # fmt: skip
        ),
    ],
)
def test_each_network_takes_its_datasets_and_no_others(local_config, provider, kept, dropped):
    p = provider()
    p._catalogue = (float("inf"), kept + dropped)
    assert [d.dataset_id for d in p.datasets_for(FEB)] == sorted(d.dataset_id for d in kept)
    assert p.license and p.store_prefix.startswith("bkr/obs/")


def station(dataset_id: str, n: int = 24) -> xr.Dataset:
    """An IOOS-template response: one variable with its QARTOD aggregate flag."""
    times = pd.date_range("2024-02-05", periods=n, freq="h").to_numpy("datetime64[ns]")
    ds = xr.Dataset(
        {
            "time": ("row", times),
            "latitude": ("row", np.full(n, 41.5), {"axis": "Y"}),
            "longitude": ("row", np.full(n, -70.7), {"axis": "X"}),
            "z": ("row", np.full(n, -1.0), {"axis": "Z", "positive": "up"}),
            "sea_water_temperature": ("row", np.linspace(5, 6, n),
                                      {"units": "degree_Celsius",
                                       "standard_name": "sea_water_temperature",
                                       "ancillary_variables": "sea_water_temperature_qc_agg"}),
            "sea_water_temperature_qc_agg": ("row", np.ones(n, "int32")),
            "station": ("row", np.full(n, 127, "int8"), {"cf_role": "timeseries_id"}),
        }
    )  # fmt: skip
    ds.attrs = {"title": dataset_id, "license": "public domain", "institution": "RA"}
    return ds


def test_sensors_month_end_to_end(local_config, tmp_path, monkeypatch):
    ids = [f"noaa_nos_co_ops_{i}" for i in range(6)]
    files = {}
    for dataset_id in ids:
        files[dataset_id] = tmp_path / f"{dataset_id}.src.nc"
        station(dataset_id).to_netcdf(files[dataset_id])

    def get(url, dest=None, timeout=None, **kwargs):
        shutil.copy(files[dataset_id_of(url)], dest)
        return dest

    monkeypatch.setattr(erddap, "erddap_get", get)
    provider = IOOSSensorsProvider()
    provider._catalogue = (float("inf"), [entry(i) for i in ids])
    assert provider.run_partition(FEB)
    repo = provider.get_icechunk_repo()
    done = multidim.ledger(repo)
    assert "2024-02" in done and len(done) == 1 + provider.batches
    out = open_ioos_sensors("2024-02-01", "2024-03-01", repo=repo)
    assert out.sizes["observation"] == 6 * 24
    # The byte station id holds 127 on every row; the dataset id names the platform.
    assert set(out["platform_code"].values) == set(ids)
    assert set(out["qc"].values) == {1.0}
