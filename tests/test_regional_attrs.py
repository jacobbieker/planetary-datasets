"""Licence, naming and unit attribute commits for the regional stores."""

from __future__ import annotations

import json

import icechunk
import numpy as np
import pytest
import zarr

from planetary_datasets.common import regional_attrs as ra


def _store(path, arrays, root_attrs=None):
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    root.attrs.update(root_attrs or {})
    for name, attrs in arrays.items():
        a = root.create_array(name, shape=(2,), chunks=(1,), dtype="float32", fill_value=np.nan)
        a[:] = [1.0, 2.0]
        a.attrs.update(attrs)
    session.commit("x")
    return repo


def _gph_store(path, value, units="m**2 s**-2"):
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    root.create_array(
        "pressure_level", shape=(3,), dtype="float32", dimension_names=("pressure_level",)
    )
    root["pressure_level"][:] = [1000, 500, 20]
    a = root.create_array(
        "geopotential",
        shape=(1, 1, 3, 4, 4),
        chunks=(1, 1, 1, 4, 4),
        dtype="float32",
        dimension_names=("init_time", "step", "pressure_level", "y", "x"),
    )
    a[:] = value
    if units:
        a.attrs["units"] = units
    session.commit("x")
    return repo


def test_licences_by_prefix():
    """Only a licence with a cited source is asserted; the rest are unverified."""
    uk = ra.licence_for("metoffice/metoffice_uk_deterministic_2km")
    assert uk["license"] == "CC BY-SA 4.0" and uk["license_source"].startswith("https://")
    suspect = ra.licence_for("metoffice/metoffice_global_deterministic_10km_11hour")
    assert suspect["license_opt_in"] and "license" not in suspect
    assert ra.licence_for("metoffice/metoffice_global_deterministic_10km")["license_opt_in"]
    assert ra.licence_for("icon/icon_global") == ra.UNVERIFIED
    for store in ("dmi/kenda_switzerland", "dmi/uk_woof", "gfs/gfs_forecast_6hr_1deg"):
        assert ra.licence_for(store) == ra.UNVERIFIED
    for _, attrs in ra.LICENCES:
        assert "license" not in attrs or "license_source" in attrs


def test_licence_added_once_and_existing_kept(tmp_path):
    """An existing licence stays; the NC flags still go on a suspect store."""
    repo = _store(tmp_path / "a", {"x": {}})
    plan = ra.apply_fixes(repo, "dmi/harmonie_greenland_iceland")
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root.attrs["license"] == "CC BY 4.0" and root.attrs["license_source"]
    assert json.loads(root.attrs["revisions"])[-1]["from_snapshot"] == plan["before"]
    assert ra.verify_fix(repo, plan) == []
    assert ra.apply_fixes(repo, "dmi/harmonie_greenland_iceland") is None
    other = _store(tmp_path / "b", {"x": {}}, {"license": "mine"})
    plan = ra.apply_fixes(other, "metoffice/metoffice_global_deterministic_10km")
    root = zarr.open_group(other.readonly_session("main").store, mode="r")
    assert root.attrs["license"] == "mine" and root.attrs["non_commercial_suspect"] is True
    assert plan["root"]["non_commercial_suspect"] is True


def test_unverified_store_gets_status_not_licence(tmp_path):
    """A store without confirmed terms is flagged, with no licence value."""
    repo = _store(tmp_path / "a", {"x": {}})
    ra.apply_fixes(repo, "icon/icon_global")
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root.attrs["license_status"] == "unverified" and "license" not in root.attrs


def test_wrf_temperature_is_labelled_and_stale_standard_name_moved(tmp_path):
    """T keeps its name, loses air_temperature, and the old value is kept."""
    repo = _store(tmp_path / "a", {"T": {"units": "K", "standard_name": "air_temperature"}})
    plan = ra.apply_fixes(repo, "dmi/uk_2450m_256l_woof")
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    attrs = root["T"].attrs
    assert "T" in root and "temperature" not in root and "standard_name" not in attrs
    assert attrs["standard_name_before_fix"] == "air_temperature"
    assert "theta - 300 K" in attrs["long_name"] and "NOT air temperature" in attrs["comment"]
    assert ra.verify_fix(repo, plan) == []


def test_harmonie_pressure_level_arrays_are_labelled_not_renamed(tmp_path):
    """The writer's names stay; the attributes say they are on pressure levels."""
    names = ["temperature_at_surface", "u_component_of_wind_at_surface"]
    repo = _store(tmp_path / "a", {n: {"long_name": "x"} for n in names})
    plan = ra.apply_fixes(repo, "dmi/harmonie_greenland_iceland_3")
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert sorted(root.array_keys()) == sorted(names)
    assert "pressure_level" in root[names[0]].attrs["comment"]
    assert ra.verify_fix(repo, plan) == []


def test_amps_units_fix_records_the_actual_old_units(tmp_path):
    """Gpm replaces the wrong units; the previous value (or 'missing') is kept."""
    repo = _gph_store(tmp_path / "a", 5200.0)
    plan = ra.apply_fixes(repo, "dmi/amps_drake")
    attrs = zarr.open_group(repo.readonly_session("main").store, mode="r")["geopotential"].attrs
    assert attrs["units"] == "gpm" and attrs["units_before_fix"] == "m**2 s**-2"
    assert ra.verify_fix(repo, plan) == []
    bare = _gph_store(tmp_path / "b", 5200.0, units=None)
    ra.apply_fixes(bare, "dmi/amps_nz")
    attrs = zarr.open_group(bare.readonly_session("main").store, mode="r")["geopotential"].attrs
    assert attrs["units_before_fix"] == "missing"


def test_amps_magnitude_guard_refuses_geopotential(tmp_path):
    """Values near 5e4 are geopotential, not gpm: nothing is written."""
    repo = _gph_store(tmp_path / "a", 5.0e4)
    tip = repo.lookup_branch("main")
    with pytest.raises(ra.FixError, match="500 hPa median"):
        ra.apply_fixes(repo, "dmi/amps_drake")
    assert repo.lookup_branch("main") == tip


def test_one_commit_per_store(tmp_path):
    """Root and array attributes land together, in one commit."""
    repo = _store(tmp_path / "a", {"T": {}})
    tip = repo.lookup_branch("main")
    ra.apply_fixes(repo, "dmi/uk_2450m_256l_woof")
    history = list(repo.ancestry(branch="main"))
    assert history[1].id == tip


def test_plan_reads_only(tmp_path):
    """A plan writes nothing."""
    repo = _gph_store(tmp_path / "a", 5200.0)
    tip = repo.lookup_branch("main")
    plan = ra.plan_fixes(repo, "dmi/amps_nz")
    assert plan["array_attrs"]["geopotential"]["units"] == "gpm"
    assert repo.lookup_branch("main") == tip


def _latlon_store(path, lat, lon):
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    for name, values in (("latitude", lat), ("longitude", lon)):
        a = root.create_array(name, shape=(len(values),), dtype="float64")
        a[:] = values
    session.commit("x")
    return repo


def test_grid_type_set_only_on_a_regular_lat_lon_grid(tmp_path):
    """Evenly spaced 1-D coordinates get the grid type; an irregular grid is left alone."""
    regular = _latlon_store(tmp_path / "a", [0.0, 0.5, 1.0, 1.5], [10.0, 10.5, 11.0])
    ra.apply_fixes(regular, "dmi/arome_france")
    root = zarr.open_group(regular.readonly_session("main").store, mode="r")
    assert root.attrs["grid_type"] == "regular_lat_lon" and "crs" not in root.attrs
    irregular = _latlon_store(tmp_path / "b", [0.0, 0.5, 1.7, 2.0], [10.0, 10.5, 11.0])
    plan = ra.plan_fixes(irregular, "dmi/arome_france")
    assert "grid_type" not in plan["root"]
