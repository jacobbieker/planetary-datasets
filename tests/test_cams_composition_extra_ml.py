"""Offline tests for the CAMS composition-extra model-level provider.

``fetch`` is stubbed with bundles shaped like ADS model-level downloads; the real
``process`` and write run against a local store.
"""

from __future__ import annotations

import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from helpers import read_store

from planetary_datasets.providers import cams_composition_extra as extra
from planetary_datasets.providers import cams_composition_extra_ml as ml

DAY = pd.Timestamp("2025-03-01")
LATITUDE = np.array([10.0, 0.0, -10.0])
LONGITUDE = np.array([-20.0, 0.0, 20.0, 40.0])
SPECIES = ["ozone", "sulphate_aerosol_mixing_ratio", "dust_aerosol_0.9-20um_mixing_ratio"]
#: Half-level a (Pa) and b, as a GRIB pv array carries them.
PV = np.concatenate([np.linspace(0, 20000, 138), np.linspace(0, 1, 138)])


@pytest.fixture(autouse=True)
def _no_cds_env(monkeypatch):
    for var in ("CDSAPI_KEY", "CDSAPI_URL", "CDSAPI_RC"):
        monkeypatch.delenv(var, raising=False)


def _constraints(species=SPECIES, levels=137, day=DAY):
    span = [f"{day - pd.Timedelta(5, 'D'):%Y-%m-%d}/{day + pd.Timedelta(5, 'D'):%Y-%m-%d}"]
    return [
        {
            "date": span,
            "time": ["00:00", "12:00"],
            "leadtime_hour": ["0", "3", "6", "9"],
            "type": ["forecast"],
            "variable": list(species),
            "model_level": [str(level) for level in range(1, levels + 1)],
        }
    ]


def _netcdf(names, day=DAY) -> xr.Dataset:
    runs = pd.DatetimeIndex([day, day + pd.Timedelta(12, "h")])
    leads = np.array(extra.LEAD_HOURS, dtype="timedelta64[h]").astype("timedelta64[ns]")
    levels = np.arange(1.0, 138.0)
    dims = ("forecast_period", "forecast_reference_time", "model_level", "latitude", "longitude")
    shape = (len(leads), len(runs), len(levels), len(LATITUDE), len(LONGITUDE))
    data_vars = {}
    for index, name in enumerate(names):
        # Value: species index, plus the level in units of 1e-15.
        values = np.full(shape, 1e-12 * (index + 1), dtype="float32")
        values = values + (levels * 1e-15).reshape(1, 1, -1, 1, 1).astype("float32")
        data_vars[f"s{index}"] = (
            dims,
            values,
            {"GRIB_paramId": extra.MODEL_LEVEL[name], "GRIB_pv": PV},
        )
    return xr.Dataset(
        data_vars,
        coords={
            "forecast_period": leads,
            "forecast_reference_time": runs,
            "model_level": levels,
            "latitude": LATITUDE,
            "longitude": LONGITUDE,
        },
    )


def _bundle(provider, key, names, day=DAY) -> str:
    target = provider.target_path(day, key)
    target.parent.mkdir(parents=True, exist_ok=True)
    raw = target.with_suffix(".tmp.nc")
    _netcdf(names, day).to_netcdf(raw)
    with zipfile.ZipFile(target, "w") as archive:
        archive.write(raw, "data_mlev.nc")
    raw.unlink()
    return str(target)


@pytest.fixture
def provider(local_config, tmp_path):
    return ml.CAMSCompositionExtraMLProvider(
        config=local_config, archive_dir=tmp_path / "archive", constraints=_constraints()
    )


def test_store_prefix_and_budget():
    assert ml.CAMSCompositionExtraMLProvider.store_prefix == (
        "bkr/cams/cams_global_composition_extra_ml.icechunk"
    )
    assert ml.CAMSCompositionExtraMLProvider.max_parallel_requests == 2
    assert len(extra.MODEL_LEVEL) == 32


def test_requests_split_under_the_field_limit(local_config):
    everything = _constraints(species=extra.MODEL_LEVEL)
    p = ml.CAMSCompositionExtraMLProvider(config=local_config, constraints=everything)
    requests = p.build_requests(DAY)
    assert list(requests) == ["ml0", "ml1", "ml2", "ml3"]
    assert sum(len(r["variable"]) for r in requests.values()) == 32
    for request in requests.values():
        assert len(request["model_level"]) == 137
        fields = len(request["variable"]) * 137 * len(request["time"]) * 4
        assert fields <= 10_000
    assert p.download_keys() == ("ml0", "ml1", "ml2", "ml3")


def test_days_on_the_60_level_model_are_skipped(local_config):
    p = ml.CAMSCompositionExtraMLProvider(config=local_config, constraints=_constraints(levels=60))
    assert p.build_requests(DAY) == {}
    assert p.fetch(DAY) == []


def test_hybrid_coordinates():
    coords = ml.hybrid_coordinates(PV)
    assert coords["hybrid_a_half"][1].shape == (138,)
    assert coords["hybrid_b"][1].shape == (137,)
    np.testing.assert_allclose(coords["hybrid_b"][1][0], (PV[138] + PV[139]) / 2)
    with pytest.raises(ValueError):
        ml.hybrid_coordinates(PV[:100])


def test_run_partition_writes_all_levels(provider, monkeypatch):
    files = [_bundle(provider, "ml0", SPECIES)]
    monkeypatch.setattr(provider, "fetch", lambda it, temp_dir=None, **kw: files)
    assert provider.run_partition(DAY) is True
    assert provider.run_partition(DAY) is False

    stored = read_store(provider)
    assert set(stored.data_vars) == set(provider.variables)
    assert stored.sizes["model_level"] == 137
    assert stored.sizes["model_level_half"] == 138
    assert list(stored["leadtime_hour"].values) == [0, 3, 6, 9, 0, 3, 6, 9]
    ozone = stored["ozone"]
    assert ozone.dims == ("time", "model_level", "latitude", "longitude")
    assert ozone.dtype == np.float32
    np.testing.assert_allclose(
        ozone.isel(time=0, latitude=0, longitude=0).values,
        1e-12 + np.arange(1, 138) * 1e-15,
        rtol=max(2.0 ** -(provider.keepbits_for("ozone") + 1), 1e-5),
    )
    assert ozone.attrs["bitround_keepbits"] == provider.keepbits_for("ozone")
    assert "bitround_note" in ozone.attrs
    assert bool(stored["carbon_monoxide"].isnull().all())
    np.testing.assert_allclose(stored["hybrid_b_half"].values, PV[138:])
    assert stored.attrs["license"] == "CC-BY-4.0"
    assert stored["ozone"].encoding["chunks"] == (1, ml.LEVEL_CHUNK, 3, 4)
    assert not any(__import__("pathlib").Path(f).exists() for f in files)


def test_keepbits_cover_only_store_variables():
    provider_cls = ml.CAMSCompositionExtraMLProvider
    assert set(provider_cls.keepbits_by_variable) <= {
        ml.store_name(n, "pressure") for n in ml.MODEL_LEVEL
    }
    assert provider_cls.keepbits == 7


def test_a_second_day_appends(provider, monkeypatch):
    later = DAY + pd.Timedelta(1, "D")
    files = {
        DAY: [_bundle(provider, "ml0", SPECIES[:1])],
        later: [_bundle(provider, "ml0", SPECIES, day=later)],
    }
    monkeypatch.setattr(
        provider, "fetch", lambda it, temp_dir=None, **kw: files[pd.Timestamp(it).normalize()]
    )
    assert provider.run_partition(DAY) is True
    assert provider.run_partition(later) is True
    stored = read_store(provider)
    assert stored.sizes["time"] == 16
    assert stored.sizes["model_level_half"] == 138
