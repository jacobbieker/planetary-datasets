"""Licence, naming and unit attribute fixes for the regional stores, one new commit per store.

:func:`apply_fixes` writes the fixes a store needs in a single attribute-only commit that also
appends a ``revisions`` entry naming the snapshot it follows, and :func:`verify_fix` reads the
result back against that snapshot. No array is renamed or rewritten and nothing is deleted:

* a licence is asserted only with ``license_source``, the page that states it; a store whose
  terms are not confirmed gets ``license_status: unverified`` and no ``license``;
* an existing ``license`` is never overwritten, but the non-commercial flags of a suspect store
  are added even then;
* a standard name that is wrong for the array (WRF ``T`` is not ``air_temperature``) is moved to
  ``standard_name_before_fix`` instead of being left stale, and a changed ``units`` keeps the
  value it replaces in ``units_before_fix``;
* the WRF perturbation potential temperature is labelled, never renamed to air temperature.
"""

from __future__ import annotations

import fnmatch
from typing import Any

import icechunk
import numpy as np
import zarr
from loguru import logger

from planetary_datasets.common.store import COMMIT_ATTEMPTS, RACE_ERRORS, _backoff, add_revision

CC_BY_SA = {
    "license": "CC BY-SA 4.0",
    "license_url": "https://creativecommons.org/licenses/by-sa/4.0/",
    "license_note": (
        "ShareAlike: products derived from this store must be shared under CC BY-SA 4.0. "
        "Attribution: British Crown copyright, the Met Office."
    ),
}
NC_SUSPECT = {
    "license_status": "unverified",
    "license_note": (
        "Covers January to July 2024, before the CC BY-SA registry stores begin (2024-09-29). "
        "Provenance is not recorded and may be the retired Met Office AWS archive, which was "
        "CC BY-NC-ND 4.0. Treat as non-commercial, no derivatives until the source is confirmed."
    ),
    "license_opt_in": True,
    "non_commercial_suspect": True,
}
UNVERIFIED = {
    "license_status": "unverified",
    "license_note": "Source terms not confirmed; no licence is asserted.",
}
DMI = {
    "license": "CC BY 4.0",
    "license_url": "https://creativecommons.org/licenses/by/4.0/",
    "license_source": "https://www.dmi.dk/friedata/dokumentation/terms-of-use",
    "license_note": "DMI open data are distributed under CC BY 4.0. Attribution: DMI.",
}
AMPS = {
    "license": "CC BY 4.0",
    "license_url": "https://creativecommons.org/licenses/by/4.0/",
    "license_source": "https://gdex.ucar.edu/datasets/d473002/",
    "license_note": "NSF NCAR AMPS archive, GDEX d473002 (doi:10.5065/7GG6-7B09).",
}
NOAA = {
    "license": "Public domain (US Government work)",
    "license_source": "https://www.weather.gov/disclaimer",
    "license_note": "NWS/NOAA information is in the public domain unless noted otherwise.",
}
METOFFICE_UK = {
    **CC_BY_SA,
    "license_source": "https://registry.opendata.aws/met-office-uk-deterministic/",
}
METOFFICE_GLOBAL = {
    **CC_BY_SA,
    "license_source": "https://registry.opendata.aws/met-office-global-deterministic/",
}

#: Licence attributes by store prefix (without ``bkr/`` and ``.icechunk``); first match wins.
#: ``UNVERIFIED`` entries carry no licence until the terms page is found.
LICENCES: list[tuple[str, dict[str, Any]]] = [
    ("metoffice/metoffice_global_deterministic_10km", NC_SUSPECT),
    ("metoffice/metoffice_global_deterministic_10km_11hour", NC_SUSPECT),
    ("metoffice/metoffice_global_deterministic_*", METOFFICE_GLOBAL),
    ("metoffice/metoffice_uk_deterministic_*", METOFFICE_UK),
    ("metoffice/metoffice_*", UNVERIFIED),
    ("dmi/harmonie_*", DMI),
    ("dmi/arome_*", UNVERIFIED),
    ("dmi/meps", UNVERIFIED),
    ("dmi/amps_*", AMPS),
    ("dmi/alaska_hrrr", NOAA),
    ("dmi/hawaii_nams", NOAA),
    ("gfs/gfs", NOAA),
    ("gfs/gfs_analysis", NOAA),
    ("gfs/gfs_forecast_6hr", NOAA),
    ("dmi/kenda_*", UNVERIFIED),
    ("dmi/*_woof", UNVERIFIED),
    ("gfs/gfs_forecast_6hr_1deg", UNVERIFIED),
    ("icon/icon_*", UNVERIFIED),
    ("geos/geos_*", UNVERIFIED),
]
REGULAR_LAT_LON = {
    "grid_type": "regular_lat_lon",
    "crs_note": (
        "Regular latitude/longitude grid: 1-D latitude and longitude coordinates in degrees at "
        "constant spacing. The source does not state a datum here, so none is asserted."
    ),
}
#: Root attributes set where missing, by store prefix. Only grids whose type is certain from
#: the coordinates (1-D, evenly spaced) appear; projected, curvilinear and unstructured grids
#: are not guessed.
ROOT_ATTRS: list[tuple[str, dict[str, Any]]] = [
    ("dmi/arome_*", REGULAR_LAT_LON),
    ("gfs/gfs_forecast_6hr", REGULAR_LAT_LON),
    ("gfs/gfs_forecast_6hr_1deg", REGULAR_LAT_LON),
]
#: Flags added even where a ``license`` already exists.
ALWAYS = ("license_opt_in", "non_commercial_suspect")

WRF_T = {
    "long_name": "perturbation potential temperature (theta - 300 K)",
    "comment": (
        "WRF T: potential temperature minus 300 K. NOT air temperature. Air temperature is "
        "(T + 300) * (p / 1e5 Pa) ** (R / cp)."
    ),
    "__drop__": ("standard_name",),
}
GRID_RELATIVE = {
    "comment": (
        "Grid-relative wind component on a staggered grid; rotate with COSALPHA/SINALPHA "
        "for earth-relative winds."
    ),
    "__drop__": ("standard_name",),
}
AMPS_GPH = {
    "standard_name": "geopotential_height",
    "comment": (
        "Geopotential height in gpm at the pressure_level coordinate values (hPa), not "
        "geopotential. The name says height levels; the vertical coordinate is pressure."
    ),
}
HARMONIE_PL = {
    "comment": (
        "Held on the pressure_level dimension (hPa) despite the _at_surface name suffix; the "
        "name is the writer's and is kept so appends keep working."
    ),
}

#: Arrays whose values must look like geopotential height before ``standard_name`` is set.
GPH_GUARD = ("geopotential_on_height_levels", "geopotential")
GPH_RANGE = (4.0e3, 6.5e3)  # median at 500 hPa, gpm; geopotential would be about 5e4

#: Attribute changes by store prefix: array -> attributes to set (``__drop__``: to remove).
ARRAY_ATTRS: dict[str, dict[str, dict[str, Any]]] = {
    **{
        f"dmi/{store}": {
            "temperature": WRF_T,
            "u_component_of_wind": GRID_RELATIVE,
            "v_component_of_wind": GRID_RELATIVE,
        }
        for store in ("uk_woof", "scotland_woof", "wales_woof")
    },
    "dmi/uk_2450m_256l_woof": {"T": WRF_T},
    **{
        f"dmi/amps_{d}": {"geopotential_on_height_levels": AMPS_GPH}
        for d in ("d1", "d2", "d3", "d5", "d6")
    },
    **{f"dmi/amps_{d}": {"geopotential": {**AMPS_GPH, "units": "gpm"}} for d in ("drake", "nz")},
    "dmi/harmonie_greenland_iceland_3": {
        "temperature_at_surface": {**HARMONIE_PL, "long_name": "Temperature on pressure levels"},
        "u_component_of_wind_at_surface": {
            **HARMONIE_PL,
            "long_name": "U component of wind on pressure levels",
        },
        "v_component_of_wind_at_surface": {
            **HARMONIE_PL,
            "long_name": "V component of wind on pressure levels",
        },
    },
}


class FixError(ValueError):
    """A fix does not match what the store holds."""


def licence_for(prefix: str) -> dict[str, Any] | None:
    """The licence attributes of a store, or None when no table entry matches."""
    for pattern, attrs in LICENCES:
        if fnmatch.fnmatchcase(prefix, pattern):
            return attrs
    return None


def _is_regular_lat_lon(root: zarr.Group) -> bool:
    """True when latitude and longitude are 1-D and evenly spaced."""
    for name in ("latitude", "longitude"):
        if name not in root or root[name].ndim != 1 or root[name].shape[0] < 3:
            return False
        steps = np.diff(np.asarray(root[name][:], dtype="float64"))
        if not np.allclose(steps, steps[0], rtol=1e-3):
            return False
    return True


def _median_gph(root: zarr.Group, name: str) -> float:
    """Median of a subsample of ``name`` at the pressure level nearest 500 hPa."""
    array = root[name]
    dims = list(array.metadata.dimension_names)
    levels = np.asarray(root[dims[dims.index("pressure_level")]][:], dtype=float)
    index: list[Any] = []
    for dim, size in zip(dims, array.shape):
        if dim == "pressure_level":
            index.append(int(np.abs(levels - 500).argmin()))
        elif dim in ("y", "x"):
            index.append(slice(None, None, max(1, size // 64)))
        else:
            index.append(size - 1 if dim == "init_time" else 0)
    return float(np.nanmedian(array[tuple(index)]))


def _plan(root: zarr.Group, prefix: str) -> dict[str, Any]:
    """The changes one store needs, from its root group; reads only."""
    plan: dict[str, Any] = {"root": {}, "array_attrs": {}, "skipped": []}
    licence = licence_for(prefix)
    if licence:
        for key, value in licence.items():
            has_licence = "license" in root.attrs or "license_status" in root.attrs
            if key in ALWAYS or not has_licence:
                if root.attrs.get(key) != value:
                    plan["root"][key] = value
    for pattern, attrs in ROOT_ATTRS:
        if fnmatch.fnmatchcase(prefix, pattern) and _is_regular_lat_lon(root):
            for key, value in attrs.items():
                if key not in root.attrs:
                    plan["root"][key] = value
    for name, attrs in ARRAY_ATTRS.get(prefix, {}).items():
        if name not in root:
            plan["skipped"].append(f"attrs {name}")
            continue
        old = dict(root[name].attrs)
        changes: dict[str, Any] = {}
        for key, value in attrs.items():
            if key == "__drop__":
                for gone in value:
                    if gone in old:
                        changes[f"{gone}_before_fix"] = old[gone]
                        changes[gone] = None
            elif old.get(key) != value:
                if key in ("units", "standard_name") and key in old:
                    changes[f"{key}_before_fix"] = old[key]
                elif key == "units":
                    changes["units_before_fix"] = "missing"
                changes[key] = value
        if changes:
            if name in GPH_GUARD:
                median = _median_gph(root, name)
                if not GPH_RANGE[0] <= median <= GPH_RANGE[1]:
                    raise FixError(f"{name}: 500 hPa median {median:.4g}, not geopotential height")
            plan["array_attrs"][name] = changes
    return plan


def plan_fixes(repo: icechunk.Repository, prefix: str, branch: str = "main") -> dict[str, Any]:
    """What :func:`apply_fixes` would change in one store; reads only.

    Returns:
        ``root`` (root attributes to set), ``array_attrs`` (array -> attributes; a None value
        removes the attribute) and ``skipped`` (table entries the store does not match).
    """
    root = zarr.open_group(repo.readonly_session(branch).store, mode="r", zarr_format=3)
    return _plan(root, prefix)


def apply_fixes(
    repo: icechunk.Repository, prefix: str, branch: str = "main", attempts: int = COMMIT_ATTEMPTS
) -> dict[str, Any] | None:
    """Commit the fixes a store needs as one attribute-only commit with a ``revisions`` entry.

    A commit that races another writer is planned again from the new tip.

    Returns:
        The plan with ``before`` (the snapshot it follows) and ``snapshot`` (the tip after), or
        None when the store needs nothing.
    """
    for attempt in range(attempts):
        session = repo.writable_session(branch)
        root = zarr.open_group(session.store, mode="r+", zarr_format=3)
        plan = _plan(root, prefix)
        if not (plan["root"] or plan["array_attrs"]):
            return None
        parts = []
        for name, changes in plan["array_attrs"].items():
            attrs = root[name].attrs
            for key, value in changes.items():
                if value is None:
                    del attrs[key]
                else:
                    attrs[key] = value
            parts.append(f"{name}: {', '.join(k for k, v in changes.items() if v is not None)}")
        if plan["root"]:
            parts.append("root: " + ", ".join(plan["root"]))
        add_revision(root, "; ".join(parts), session.snapshot_id, plan["root"])
        plan["before"] = session.snapshot_id
        try:
            plan["snapshot"] = session.commit(f"attrs: {'; '.join(parts)}"[:200])
        except RACE_ERRORS:
            if attempt == attempts - 1:
                raise
            _backoff(attempt)
            continue
        logger.info(f"{prefix}: {'; '.join(parts)}")
        return plan
    raise RuntimeError("unreachable")


def verify_fix(repo: icechunk.Repository, plan: dict[str, Any]) -> list[str]:
    """Compare the tip a fix produced with the snapshot it followed.

    Checks that every planned attribute is present (and every dropped one gone), that no node
    was added or removed and no chunk changed (the repository diff), and that each touched
    array keeps its shape, dtype and chunking and returns the same values at sampled points.

    Returns:
        One sentence per mismatch, empty when the store is as planned.
    """
    problems = []
    diff = repo.diff(from_snapshot_id=plan["before"], to_snapshot_id=plan["snapshot"])
    for field in ("new_groups", "new_arrays", "deleted_groups", "deleted_arrays", "moved_nodes"):
        if getattr(diff, field):
            problems.append(f"{field}: {getattr(diff, field)}")
    if diff.updated_chunks:
        problems.append(f"chunks changed in {list(diff.updated_chunks)[:3]}")
    after = zarr.open_group(repo.readonly_session(snapshot_id=plan["snapshot"]).store, mode="r")
    before = zarr.open_group(repo.readonly_session(snapshot_id=plan["before"]).store, mode="r")
    problems += [k for k, v in plan["root"].items() if after.attrs.get(k) != v]
    for name, changes in plan["array_attrs"].items():
        new, old = after[name], before[name]
        for key, value in changes.items():
            if (value is None and key in new.attrs) or (
                value is not None and new.attrs.get(key) != value
            ):
                problems.append(f"{name}.{key}")
        if (new.shape, new.dtype, new.chunks) != (old.shape, old.dtype, old.chunks):
            problems.append(f"{name}: shape, dtype or chunks changed")
            continue
        for fraction in (0.0, 0.5, 1.0):
            point = tuple(int(fraction * (n - 1)) for n in new.shape)
            if not np.array_equal(new[point], old[point], equal_nan=True):
                problems.append(f"{name}: value differs at {point}")
    return problems
