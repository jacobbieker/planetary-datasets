"""Licence, naming and unit attribute commits for the regional stores."""

from __future__ import annotations

import json

import icechunk
import numpy as np
import zarr

from planetary_datasets.common import regional_attrs as ra


def _store(path, arrays):
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(path)))
    session = repo.writable_session("main")
    root = zarr.open_group(session.store, mode="w", zarr_format=3)
    for name, attrs in arrays.items():
        a = root.create_array(name, shape=(2,), chunks=(1,), dtype="float32", fill_value=np.nan)
        a[:] = [1.0, 2.0]
        a.attrs.update(attrs)
    session.commit("x")
    return repo


def test_licences_by_prefix():
    """The table separates the registry stores from the NC-suspect 2024 global ones."""
    assert ra.licence_for("metoffice/metoffice_uk_deterministic_2km")["license"] == "CC BY-SA 4.0"
    suspect = ra.licence_for("metoffice/metoffice_global_deterministic_10km_11hour")
    assert suspect["license_opt_in"] and "NC-ND" in suspect["license"]
    assert ra.licence_for("metoffice/metoffice_global_deterministic_10km")["license_opt_in"]
    assert ra.licence_for("dmi/kenda_switzerland") is None


def test_licence_is_added_once_and_never_overwritten(tmp_path):
    """An existing licence stays; a second apply has nothing to do."""
    repo = _store(tmp_path / "a", {"x": {}})
    plan = ra.apply_fixes(repo, "dmi/harmonie_greenland_iceland")
    assert plan["license"]["license"] == "CC BY 4.0"
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert root.attrs["license"] == "CC BY 4.0"
    assert json.loads(root.attrs["revisions"])[-1]["from_snapshot"]
    assert ra.apply_fixes(repo, "dmi/harmonie_greenland_iceland") is None
    other = _store(tmp_path / "b", {"x": {}})
    session = other.writable_session("main")
    zarr.open_group(session.store, mode="r+").attrs["license"] = "mine"
    session.commit("licence")
    assert ra.apply_fixes(other, "dmi/harmonie_greenland_iceland") is None


def test_wrf_temperature_is_labelled_not_renamed(tmp_path):
    """T keeps its name; its attributes say what it is."""
    repo = _store(tmp_path / "a", {"T": {"units": "K"}})
    ra.apply_fixes(repo, "dmi/uk_2450m_256l_woof")
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert "T" in root and "temperature" not in root
    assert "theta - 300 K" in root["T"].attrs["long_name"]
    assert "NOT air temperature" in root["T"].attrs["comment"]


def test_rename_and_unit_fix(tmp_path):
    """Pressure-level arrays named for the surface are renamed; AMPS gpm units are corrected."""
    repo = _store(
        tmp_path / "a",
        {name: {} for name in ra.RENAMES["dmi/harmonie_greenland_iceland_3"]},
    )
    ra.apply_fixes(repo, "dmi/harmonie_greenland_iceland_3")
    root = zarr.open_group(repo.readonly_session("main").store, mode="r")
    assert sorted(root.array_keys()) == [
        "temperature_on_pressure_levels",
        "u_component_of_wind_on_pressure_levels",
        "v_component_of_wind_on_pressure_levels",
    ]
    np.testing.assert_array_equal(root["temperature_on_pressure_levels"][:], [1.0, 2.0])
    drake = _store(tmp_path / "b", {"geopotential": {"units": "m**2 s**-2"}})
    ra.apply_fixes(drake, "dmi/amps_drake")
    attrs = zarr.open_group(drake.readonly_session("main").store, mode="r")["geopotential"].attrs
    assert attrs["units"] == "gpm" and attrs["units_before_fix"] == "m**2 s**-2"


def test_plan_reads_only(tmp_path):
    """A plan writes nothing."""
    repo = _store(tmp_path / "a", {"geopotential": {"units": "m**2 s**-2"}})
    tip = repo.lookup_branch("main")
    plan = ra.plan_fixes(repo, "dmi/amps_nz")
    assert plan["array_attrs"]["geopotential"]["units"] == "gpm"
    assert repo.lookup_branch("main") == tip
