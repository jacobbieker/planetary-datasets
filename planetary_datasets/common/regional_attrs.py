"""Licence, naming and unit fixes for the regional stores, as new attribute or rename commits.

Each fix is a table entry. :func:`apply_fixes` turns the entries that match one store into at
most two commits: a rename commit (arrays moved to their correct names, no data touched) and an
attribute commit, which also appends a ``revisions`` entry naming the snapshot it corrects.
Nothing is deleted; an existing ``license`` attribute is never overwritten; the WRF
perturbation potential temperature is labelled, never renamed to air temperature.
"""

from __future__ import annotations

import fnmatch
from typing import Any

import icechunk
import zarr
from loguru import logger

from planetary_datasets.common.store import add_revision

CC_BY_SA = {
    "license": "CC BY-SA 4.0",
    "license_url": "https://creativecommons.org/licenses/by-sa/4.0/",
    "license_note": (
        "Met Office data on the AWS open data registry. ShareAlike: products derived from "
        "this store must be shared under CC BY-SA 4.0. Attribution: Met Office."
    ),
}
NC_SUSPECT = {
    "license": "unverified: treat as CC BY-NC-ND 4.0",
    "license_url": "https://creativecommons.org/licenses/by-nc-nd/4.0/",
    "license_note": (
        "Covers January to July 2024, before the CC BY-SA registry stores begin (2024-09-29). "
        "Provenance is not recorded and may be the retired Met Office AWS archive, which was "
        "CC BY-NC-ND 4.0. Non-commercial, no derivatives until the source is confirmed."
    ),
    "license_opt_in": True,
    "non_commercial_suspect": True,
}
DMI = {
    "license": "CC BY 4.0",
    "license_url": "https://creativecommons.org/licenses/by/4.0/",
    "license_note": "Danish Meteorological Institute open data. Attribution: DMI.",
}
ETALAB = {
    "license": "Etalab Open Licence 2.0",
    "license_url": "https://www.etalab.gouv.fr/licence-ouverte-open-licence/",
    "license_note": "Meteo-France open data. Attribution: Meteo-France.",
}
MET_NORWAY = {
    "license": "https://www.met.no/en/free-meteorological-data/Licensing-and-crediting",
    "license_note": "MET Norway open data. Attribution: MET Norway.",
}
AMPS = {
    "license": "CC BY 4.0",
    "license_url": "https://creativecommons.org/licenses/by/4.0/",
    "license_note": "NSF NCAR AMPS archive, GDEX d473002 (doi:10.5065/7GG6-7B09).",
}
NOAA = {
    "license": "Public domain (US Government work)",
    "license_url": "https://www.weather.gov/disclaimer",
    "license_note": "NOAA/NWS/NCEP data carry no restrictions. Credit NOAA.",
}
DWD = {
    "license": "CC BY 4.0",
    "license_url": "https://www.dwd.de/EN/service/copyright/copyright_artikel.html",
    "license_note": "Deutscher Wetterdienst open data (GeoNutzV). Attribution: DWD.",
}
NASA = {
    "license": "NASA open data, no restrictions",
    "license_url": "https://www.earthdata.nasa.gov/engage/open-data-services-software-policies",
    "license_note": "NASA GMAO GEOS-CF. Credit NASA GMAO.",
}

#: Licence attributes by store prefix (without ``bkr/`` and ``.icechunk``); first match wins.
#: Stores no entry matches (KENDA, the woof WRF runs, gfs_forecast_6hr_1deg) are left without a
#: licence until their terms are confirmed.
LICENCES: list[tuple[str, dict[str, Any]]] = [
    ("metoffice/metoffice_global_deterministic_10km", NC_SUSPECT),
    ("metoffice/metoffice_global_deterministic_10km_11hour", NC_SUSPECT),
    ("metoffice/metoffice_*", CC_BY_SA),
    ("dmi/harmonie_*", DMI),
    ("dmi/arome_*", ETALAB),
    ("dmi/meps", MET_NORWAY),
    ("dmi/amps_*", AMPS),
    ("dmi/alaska_hrrr", NOAA),
    ("dmi/hawaii_nams", NOAA),
    ("gfs/gfs", NOAA),
    ("gfs/gfs_analysis", NOAA),
    ("gfs/gfs_forecast_6hr", NOAA),
    ("icon/icon_*", DWD),
    ("geos/geos_*", NASA),
]

WRF_T = {
    "long_name": "perturbation potential temperature (theta - 300 K)",
    "comment": (
        "WRF T: potential temperature minus 300 K. NOT air temperature. Air temperature is "
        "(T + 300) * (p / 1e5 Pa) ** (R / cp)."
    ),
}
GRID_RELATIVE = {
    "comment": (
        "Grid-relative wind component on a staggered grid; rotate with COSALPHA/SINALPHA "
        "for earth-relative winds."
    ),
}
AMPS_GPH = {
    "standard_name": "geopotential_height",
    "comment": "Geopotential height in gpm on the pressure_level dimension, not geopotential.",
}

#: Attribute changes by store prefix: array -> attributes to set.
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
    **{
        f"dmi/amps_{d}": {
            "geopotential": {
                **AMPS_GPH,
                "units": "gpm",
                "units_before_fix": "m**2 s**-2",
            }
        }
        for d in ("drake", "nz")
    },
}

#: Arrays renamed by store prefix: old -> new.
RENAMES: dict[str, dict[str, str]] = {
    "dmi/harmonie_greenland_iceland_3": {
        "temperature_at_surface": "temperature_on_pressure_levels",
        "u_component_of_wind_at_surface": "u_component_of_wind_on_pressure_levels",
        "v_component_of_wind_at_surface": "v_component_of_wind_on_pressure_levels",
    }
}


def licence_for(prefix: str) -> dict[str, Any] | None:
    """The licence attributes of a store, or None when its terms are not in the table."""
    for pattern, attrs in LICENCES:
        if fnmatch.fnmatchcase(prefix, pattern):
            return attrs
    return None


def plan_fixes(repo: icechunk.Repository, prefix: str, branch: str = "main") -> dict[str, Any]:
    """What :func:`apply_fixes` would change in one store; reads only.

    Returns:
        ``license`` (attributes to add, empty if the store has one or no entry),
        ``renames``, ``array_attrs`` and ``skipped`` (table entries the store does not match).
    """
    root = zarr.open_group(repo.readonly_session(branch).store, mode="r", zarr_format=3)
    plan: dict[str, Any] = {"license": {}, "renames": {}, "array_attrs": {}, "skipped": []}
    licence = licence_for(prefix)
    if licence and "license" not in root.attrs:
        plan["license"] = dict(licence)
    for old, new in RENAMES.get(prefix, {}).items():
        if old in root and new not in root:
            plan["renames"][old] = new
        else:
            plan["skipped"].append(f"rename {old}")
    for name, attrs in ARRAY_ATTRS.get(prefix, {}).items():
        if name in root:
            changed = {k: v for k, v in attrs.items() if root[name].attrs.get(k) != v}
            if changed:
                plan["array_attrs"][name] = changed
        else:
            plan["skipped"].append(f"attrs {name}")
    return plan


def apply_fixes(
    repo: icechunk.Repository, prefix: str, branch: str = "main"
) -> dict[str, Any] | None:
    """Commit the fixes a store needs, each a new commit with a ``revisions`` entry.

    Args:
        repo: The store.
        prefix: Store prefix, as in the tables.
        branch: Branch to commit to.

    Returns:
        The plan with ``snapshot`` (the tip after), or None when the store needs nothing.
    """
    plan = plan_fixes(repo, prefix, branch)
    if not (plan["license"] or plan["renames"] or plan["array_attrs"]):
        return None
    if plan["renames"]:
        rearrange = repo.rearrange_session(branch)
        for old in plan["renames"]:
            rearrange.move(f"/{old}", f"/{old}.__renaming")
        for old, new in plan["renames"].items():
            rearrange.move(f"/{old}.__renaming", f"/{new}")
        rearrange.commit(f"naming: {len(plan['renames'])} variable(s) renamed")
    session = repo.writable_session(branch)
    root = zarr.open_group(session.store, mode="r+", zarr_format=3)
    parts = []
    for old, new in plan["renames"].items():
        root[new].attrs["renamed_from"] = old
        parts.append(f"renamed {old} to {new}")
    for name, attrs in plan["array_attrs"].items():
        root[name].attrs.update(attrs)
        parts.append(f"{name}: set {', '.join(attrs)}")
    if plan["license"]:
        parts.append("licence " + str(plan["license"]["license"]))
    add_revision(root, "; ".join(parts), session.snapshot_id, plan["license"])
    plan["snapshot"] = session.commit(f"attrs: {'; '.join(parts)}"[:200])
    logger.info(f"{prefix}: {'; '.join(parts)}")
    return plan
