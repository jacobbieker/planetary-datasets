"""Offline tests for the CAMS composition-extra provider.

Nothing here reaches the ADS: ``fetch`` is stubbed with small bundles shaped like ADS
downloads, and the real ``process`` and write run against a local store.
"""

from __future__ import annotations

import json
import pathlib
import zipfile

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from helpers import read_store
from planetary_datasets.providers.cams_composition_extra_keepbits import (
    EXTRA_KEEPBITS,
    KEEPBITS_FLOOR,
    KEEPBITS_NOTE_ATTR,
)

from planetary_datasets.common.store import KEEPBITS_ATTR
from planetary_datasets.providers import cams
from planetary_datasets.providers import cams_composition_extra as extra

DAY = pd.Timestamp("2025-03-01")
LATITUDE = np.array([10.0, 0.0, -10.0])
LONGITUDE = np.array([-20.0, 0.0, 20.0, 40.0])

#: A few variables of each level type, by ADS name.
SL = ["particulate_matter_2.5um", "total_column_volcanic_sulphur_dioxide", "total_column_ammonia"]
PL = ["sea_salt_aerosol_0.03-0.5um_mixing_ratio", "ozone"]
ML = ["ozone", "dust_aerosol_0.9-20um_mixing_ratio"]


@pytest.fixture(autouse=True)
def _no_cds_env(monkeypatch):
    for var in ("CDSAPI_KEY", "CDSAPI_URL", "CDSAPI_RC"):
        monkeypatch.delenv(var, raising=False)


def _constraints(day=DAY, sl=SL, pl=PL, ml=ML, model_level="137"):
    span = [f"{day - pd.Timedelta(5, 'D'):%Y-%m-%d}/{day + pd.Timedelta(5, 'D'):%Y-%m-%d}"]
    leads = ["0", "3", "6", "9", "12"]
    common = {
        "date": span,
        "time": ["00:00", "12:00"],
        "type": ["forecast"],
        "leadtime_hour": leads,
    }
    return [
        {**common, "variable": list(sl)},
        {**common, "variable": list(pl), "pressure_level": list(cams.CAMS_PRESSURE_LEVELS)},
        {**common, "variable": list(ml), "model_level": ["1", "60", model_level]},
    ]


def _netcdf(level_type: str, names: list[str], day=DAY) -> xr.Dataset:
    table = extra.LEVEL_TYPES[level_type]
    runs = pd.DatetimeIndex([day, day + pd.Timedelta(12, "h")])
    leads = np.array(extra.LEAD_HOURS, dtype="timedelta64[h]").astype("timedelta64[ns]")
    dims = ["forecast_period", "forecast_reference_time"]
    coords = {
        "forecast_period": leads,
        "forecast_reference_time": runs,
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
    }
    if level_type == "pressure":
        dims.append("pressure_level")
        coords["pressure_level"] = np.array([float(p) for p in cams.CAMS_PRESSURE_LEVELS[::-1]])
    if level_type == "model":
        dims.append("model_level")
        coords["model_level"] = np.array([137])
    dims += ["latitude", "longitude"]
    shape = [len(coords[d]) for d in dims]
    data_vars = {}
    for index, name in enumerate(names):
        values = np.full(shape, 1e-12 * (index + 1), dtype="float32")
        # The valid hour, so the folding onto ``time`` can be checked.
        hours = (leads / np.timedelta64(1, "h")).astype(int)
        values = values + hours.reshape(-1, *([1] * (len(dims) - 1))) * 1e-14
        values[:, 1] += 12 * 1e-14
        data_vars[f"short{index}"] = (
            dims,
            values,
            {"GRIB_paramId": table[name], "long_name": name, "units": "x"},
        )
    ds = xr.Dataset(data_vars, coords=coords)
    ds = ds.assign_coords(valid_time=ds["forecast_reference_time"] + ds["forecast_period"])
    return ds


def _bundle(provider, level_type: str, names: list[str], day=DAY) -> str:
    target = provider.target_path(day, level_type)
    target.parent.mkdir(parents=True, exist_ok=True)
    raw = target.with_suffix(".tmp.nc")
    _netcdf(level_type, names, day).to_netcdf(raw)
    member = {"single": "data_sfc.nc", "pressure": "data_plev.nc", "model": "data_mlev.nc"}
    with zipfile.ZipFile(target, "w") as archive:
        archive.write(raw, member[level_type])
    raw.unlink()
    return str(target)


@pytest.fixture
def provider(local_config, tmp_path):
    return extra.CAMSCompositionExtraProvider(
        config=local_config, archive_dir=tmp_path / "archive", constraints=_constraints()
    )


def _stub_fetch(provider, monkeypatch, day_files):
    def fetch(it, temp_dir=None, **kwargs):
        return day_files[pd.Timestamp(it).normalize()]

    monkeypatch.setattr(provider, "fetch", fetch)


# --------------------------------------------------------------------------- naming


@pytest.mark.parametrize(
    ("ads_name", "level_type", "name"),
    [
        ("particulate_matter_2.5um", "single", "particulate_matter_2_5um"),
        (
            "sea_salt_aerosol_0.03-0.5um_mixing_ratio",
            "pressure",
            "sea_salt_aerosol_0_03_to_0_5um_mixing_ratio",
        ),
        ("ozone", "model", "ozone_at_lowest_model_level"),
    ],
)
def test_store_names(ads_name, level_type, name):
    assert extra.store_name(ads_name, level_type) == name


def test_store_names_are_unique_and_param_ids_unique_per_level_type():
    names = [extra.store_name(n, lt) for lt, table in extra.LEVEL_TYPES.items() for n in table]
    assert len(names) == len(set(names)) == len(extra.store_variables())
    for table in extra.LEVEL_TYPES.values():
        assert len(set(table.values())) == len(table)


def test_nothing_already_in_the_other_store_is_requested():
    other = {"total_column_" + g for g in ("ozone", "methane", "carbon_monoxide")}
    assert not other & set(extra.SINGLE_LEVEL)
    assert not set(extra.SINGLE_LEVEL) & set(cams.CAMS_GLOBAL_COMPOSITION_VARIABLES) - {
        "total_column_volcanic_sulphur_dioxide"
    }
    assert "total_column_volcanic_sulphur_dioxide" in extra.SINGLE_LEVEL


def test_units_rules():
    assert extra.units_of("particulate_matter_1um", "single") == "kg m**-3"
    assert extra.units_of("organic_matter_aerosol_optical_depth_550nm", "single") == "1"
    assert extra.units_of("dry_deposition_of_sulphate_aerosol", "single") == "kg m**-2 s**-1"
    assert extra.units_of("time_integrated_dry_deposition_mass_flux_of_ozone", "single") == (
        "kg m**-2"
    )
    assert extra.units_of("ozone", "pressure") == "kg kg**-1"


# --------------------------------------------------------------------------- availability


def test_availability_needs_every_lead_of_both_runs():
    constraints = _constraints()
    constraints.append(
        {
            "date": [f"{DAY:%Y-%m-%d}"],
            "time": ["00:00"],
            "leadtime_hour": ["0", "3", "6", "9"],
            "variable": ["particulate_matter_1um"],
        }
    )
    names, _ = extra.Availability(constraints).served(DAY, "single")
    assert names == [n for n in extra.SINGLE_LEVEL if n in SL]
    assert "particulate_matter_1um" not in names


def test_availability_outside_the_dates_is_nothing():
    names, _ = extra.Availability(_constraints()).served(DAY + pd.Timedelta(30, "D"), "single")
    assert names == []


def test_availability_picks_the_lowest_model_level():
    _, lowest = extra.Availability(_constraints(model_level="60")).served(DAY, "model")
    assert lowest == "60"
    _, lowest = extra.Availability(_constraints()).served(DAY, "model")
    assert lowest == "137"


def test_requests_ask_only_for_served_variables(provider):
    requests = provider.build_requests(DAY)
    assert set(requests) == {"single", "pressure", "model"}
    assert set(requests["single"]["variable"]) == set(SL)
    assert requests["pressure"]["pressure_level"] == list(cams.CAMS_PRESSURE_LEVELS)
    assert requests["model"]["model_level"] == ["137"]
    assert requests["single"]["time"] == ["00:00", "12:00"]
    assert requests["single"]["leadtime_hour"] == ["0", "3", "6", "9"]
    assert requests["single"]["date"] == ["2025-03-01/2025-03-01"]


def test_a_full_day_fits_the_ads_field_limit(local_config, tmp_path):
    everything = _constraints(sl=extra.SINGLE_LEVEL, pl=extra.PRESSURE_LEVEL, ml=extra.MODEL_LEVEL)
    p = extra.CAMSCompositionExtraProvider(config=local_config, constraints=everything)
    for request in p.build_requests(DAY).values():
        levels = len(request.get("pressure_level", request.get("model_level", [None])))
        fields = len(request["variable"]) * levels * len(request["time"]) * 4
        assert fields <= 10_000


def test_fetch_with_nothing_served_is_a_skip(provider):
    assert provider.fetch(DAY + pd.Timedelta(60, "D")) == []


def test_fetch_fails_the_day_when_a_request_fails(provider, monkeypatch):
    def retrieve(request, dst):
        if "pressure_level" in request:
            raise extra.IncompleteDay("queue lost")
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(b"x")
        return dst

    monkeypatch.setattr(provider, "_retrieve_one", retrieve)
    with pytest.raises(extra.IncompleteDay):
        provider.fetch(DAY)


def test_an_invalid_request_is_ledgered_and_never_repeated(provider, monkeypatch):
    calls = []

    def retrieve(request, dst):
        calls.append(dst)
        raise extra.InvalidRequest("400 bad variable")

    monkeypatch.setattr(provider, "_retrieve_one", retrieve)
    assert provider.fetch(DAY) == []
    assert "2025-03-01" in provider.invalid_days()
    count = len(calls)
    assert provider.fetch(DAY) == []
    assert len(calls) == count


# --------------------------------------------------------------------------- store


def test_run_partition_writes_the_full_schema(provider, monkeypatch):
    files = [
        _bundle(provider, "single", SL),
        _bundle(provider, "pressure", PL),
        _bundle(provider, "model", ML),
    ]
    _stub_fetch(provider, monkeypatch, {DAY: files})
    assert provider.run_partition(DAY) is True
    assert provider.run_partition(DAY) is False

    stored = read_store(provider)
    assert list(stored["time"].values) == list(provider.valid_times(DAY).values)
    assert list(stored["leadtime_hour"].values) == [0, 3, 6, 9, 0, 3, 6, 9]
    assert set(stored.data_vars) == set(extra.store_variables())
    assert all(stored[v].dtype == np.float32 for v in stored.data_vars)

    pm = stored["particulate_matter_2_5um"]
    assert pm.dims == ("time", "latitude", "longitude")
    # Value 1e-12 plus the valid hour in units of 1e-14: the folding kept run and lead.
    rounding = 2.0 ** -(provider.keepbits_for("particulate_matter_2_5um") + 1)
    np.testing.assert_allclose(
        pm.isel(latitude=0, longitude=0).values,
        1e-12 + np.arange(0, 24, 3) * 1e-14,
        rtol=max(rounding, 1e-5),
    )
    assert pm.attrs["units"] == "kg m**-3"
    assert pm.attrs["ads_variable"] == "particulate_matter_2.5um"

    ozone = stored["ozone"]
    assert ozone.dims == ("time", "pressure_level", "latitude", "longitude")
    assert list(stored["pressure_level"].values) == sorted(
        (float(p) for p in cams.CAMS_PRESSURE_LEVELS), reverse=True
    )
    assert float(stored["ozone_at_lowest_model_level"].max()) > 0
    assert bool(stored["particulate_matter_10um"].isnull().all())
    assert list(stored["latitude"].values) == sorted(LATITUDE)

    assert stored.attrs["license"] == "CC-BY-4.0"
    assert "Copernicus Atmosphere Monitoring Service" in stored.attrs["attribution"]
    for key in ("title", "summary", "source"):
        assert stored.attrs[key]
    # The downloads go once the day is written.
    assert not any(pathlib.Path(f).exists() for f in files)


def test_fields_are_bitrounded_and_say_so(provider, monkeypatch):
    _stub_fetch(provider, monkeypatch, {DAY: [_bundle(provider, "single", SL)]})
    assert provider.run_partition(DAY) is True
    stored = read_store(provider)
    for name in SL:
        variable = stored[extra.store_name(name, "single")]
        keep = provider.keepbits_for(variable.name)
        assert keep >= KEEPBITS_FLOOR
        assert variable.attrs[KEEPBITS_ATTR] == keep
        assert "Klower" in variable.attrs[KEEPBITS_NOTE_ATTR]
        if keep < 23:
            bits = variable.values.astype(np.float32).view(np.uint32)
            assert not np.any(bits & np.uint32((1 << (23 - keep)) - 1))
    # Padded variables stay NaN.
    assert bool(stored["ozone"].isnull().all())


def test_a_store_begun_unrounded_gains_the_attributes(
    provider, monkeypatch, local_config, tmp_path
):
    _stub_fetch(provider, monkeypatch, {DAY: [_bundle(provider, "single", SL)]})
    monkeypatch.setattr(type(provider), "keepbits", None)
    monkeypatch.setattr(type(provider), "keepbits_by_variable", {})
    assert provider.run_partition(DAY) is True
    monkeypatch.undo()

    fresh = extra.CAMSCompositionExtraProvider(
        config=local_config, archive_dir=tmp_path / "archive", constraints=_constraints()
    )
    assert KEEPBITS_ATTR not in read_store(fresh)["total_column_ammonia"].attrs
    changed = fresh.record_rounding(["2025-03-01"])
    assert "total_column_ammonia" in changed
    stored = read_store(fresh)
    keep = fresh.keepbits_for("total_column_ammonia")
    assert stored["total_column_ammonia"].attrs[KEEPBITS_ATTR] == keep
    assert stored.attrs["bitround_unrounded_days"] == "2025-03-01"
    assert fresh.record_rounding(["2025-03-01"]) == []


def test_every_variable_has_a_keepbits_entry_or_the_floor():
    names = set(extra.store_variables())
    assert set(EXTRA_KEEPBITS) <= names
    assert all(KEEPBITS_FLOOR < k <= 23 for k in EXTRA_KEEPBITS.values())
    assert extra.CAMSCompositionExtraProvider.keepbits == KEEPBITS_FLOOR == 7


def test_every_array_has_dimension_names(provider, monkeypatch):
    _stub_fetch(provider, monkeypatch, {DAY: [_bundle(provider, "single", SL)]})
    assert provider.run_partition(DAY) is True
    session = provider.get_icechunk_repo().readonly_session("main")
    import zarr

    root = zarr.open_group(session.store, mode="r")
    for name, array in root.arrays():
        meta = json.loads(json.dumps(array.metadata.to_dict()))
        assert meta.get("dimension_names"), name


def test_a_later_day_with_more_variables_appends(provider, monkeypatch, local_config, tmp_path):
    later = DAY + pd.Timedelta(1, "D")
    first = [_bundle(provider, "single", SL[:1])]
    second = [_bundle(provider, "single", SL, day=later), _bundle(provider, "pressure", PL, later)]
    _stub_fetch(provider, monkeypatch, {DAY: first, later: second})
    assert provider.run_partition(DAY) is True
    assert provider.run_partition(later) is True
    stored = read_store(provider)
    assert stored.sizes["time"] == 16
    assert bool(stored["ozone"].sel(time=slice(DAY, DAY + pd.Timedelta(21, "h"))).isnull().all())
    assert float(stored["ozone"].sel(time=later).max()) > 0


def test_ads_entry_is_picked_from_a_multi_store_rc(tmp_path, monkeypatch):
    rc = tmp_path / "cdsapirc"
    rc.write_text(
        "url: https://ads.atmosphere.copernicus.eu/api\nkey: ads-key\n"
        "url: https://cds.climate.copernicus.eu/api\nkey: cds-key\n"
    )
    assert cams.ads_entry_from_rc(rc) == ("https://ads.atmosphere.copernicus.eu/api", "ads-key")
    rc.write_text("url: https://cds.climate.copernicus.eu/api\nkey: cds-key\n")
    assert cams.ads_entry_from_rc(rc) is None
