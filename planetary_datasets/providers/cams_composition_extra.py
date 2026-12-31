"""CAMS global composition fields that no other store in the archive holds.

``bkr/cams/cams_analysis_and_forecast.icechunk`` keeps the aerosol optical properties
(total, fine-mode and absorption AOD at every wavelength, single-scattering albedo,
asymmetry factor, the per-species AOD at 550 nm), lidar extinction and backscatter and
the dust mixing ratios on pressure levels, and nineteen total columns. This store holds
the rest of what ``cams-global-atmospheric-composition-forecasts`` serves for aerosols
and reactive gases:

``aerosol single level``
    PM1, PM2.5 and PM10; organic-matter and secondary-organic AOD at 550 nm; the volcanic
    SO2 column; the vertically integrated mass (burden) of every aerosol species.
``total columns``
    The seventy chemical total columns not in the other store (ammonia, glyoxal, BrO,
    halocarbons, stratospheric ozone, ...).
``aerosol budget``
    Aerosol sources, dry deposition, sedimentation and wet deposition by species, and the
    time-integrated dry and wet deposition of the reactive gases.
``pressure levels``
    Mixing ratios of every aerosol species but dust (sea salt and organic matter bins,
    black carbon, sulphate, nitrate, ammonium, secondary organics), volcanic SO2, and
    fifteen reactive gases, on the 25 pressure levels.
``lowest model level``
    The same species plus dust on the lowest model level (137 from 2019-07-09, 60 before),
    the model's near-surface concentration, ``<name>_at_lowest_model_level``.

One partition is a UTC day of valid times every 3 hours: the 00Z and 12Z analyses and
the 3, 6 and 9 hour forecasts of each run, the cadence of the other store since 2023.
``leadtime_hour`` (on ``time``) says which. Each day is three ADS requests (single level,
pressure level, model level), all well inside the ADS's 10,000-field limit.

Variables arrived in the CAMS system at different times (most in 2015, the per-species
budget terms in 2018-2019, the halogen columns and secondary organics in 2023, volcanic
SO2 in 2024). Requests ask only for what the dataset's published constraints say a day
has; everything else is written as NaN, so every partition carries the store's full
variable set.

Values are float32 as the ADS delivers them: mixing ratios, columns and fluxes reach
1e-25, far below float16's range.

Licence: CC-BY-4.0, as the ADS catalogue lists for this dataset (doi:10.24381/04a0b097).
"""

from __future__ import annotations

import datetime as dt
import json
import os
import pathlib
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Any, List

import dask.array as dsa
import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.store import KEEPBITS_ATTR
from planetary_datasets.config import Config, MissingCredential
from planetary_datasets.providers.cams import (
    CAMS_PRESSURE_LEVELS,
    GLOBAL_COMPOSITION_DATASET,
    _CAMSProvider,
    cds_client,
    extract_zip_to_dir,
    finalise,
)
from planetary_datasets.providers.cams_composition_extra_keepbits import (
    EXTRA_KEEPBITS,
    KEEPBITS_FLOOR,
    KEEPBITS_NOTE,
    KEEPBITS_NOTE_ATTR,
)

STORE_PREFIX = "bkr/cams/cams_global_composition_extra.icechunk"
CATALOGUE_URL = (
    "https://ads.atmosphere.copernicus.eu/api/catalogue/v1/collections/"
    + GLOBAL_COMPOSITION_DATASET
)
SOURCE_URL = (
    "https://ads.atmosphere.copernicus.eu/datasets/cams-global-atmospheric-composition-forecasts"
)

#: Runs and lead hours making up a day's eight valid times.
RUNS: tuple[str, ...] = ("00:00", "12:00")
LEAD_HOURS: tuple[int, ...] = (0, 3, 6, 9)

#: ADS variable name -> GRIB paramId, as the ADS returned them on 2026-12-28. The paramId
#: is how a NetCDF variable is matched back to the name it was requested by.
AEROSOL_SINGLE_LEVEL: dict[str, int] = {
    "particulate_matter_1um": 210072,
    "particulate_matter_2.5um": 210073,
    "particulate_matter_10um": 210074,
    "organic_matter_aerosol_optical_depth_550nm": 210210,
    "secondary_organic_aerosol_optical_depth_550nm": 215226,
    "total_column_volcanic_sulphur_dioxide": 218221,
    "vertically_integrated_mass_of_ammonium_aerosol": 215211,
    "vertically_integrated_mass_of_coarse_mode_nitrate_aerosol": 215202,
    "vertically_integrated_mass_of_dust_aerosol_0.03-0.55um": 215043,
    "vertically_integrated_mass_of_dust_aerosol_0.55-9um": 215044,
    "vertically_integrated_mass_of_dust_aerosol_9-20um": 215045,
    "vertically_integrated_mass_of_fine_mode_nitrate_aerosol": 215201,
    "vertically_integrated_mass_of_hydrophilic_black_carbon_aerosol": 215078,
    "vertically_integrated_mass_of_hydrophilic_organic_matter_aerosol": 215062,
    "vertically_integrated_mass_of_hydrophobic_black_carbon_aerosol": 215077,
    "vertically_integrated_mass_of_hydrophobic_organic_matter_aerosol": 215061,
    "vertically_integrated_mass_of_sea_salt_aerosol_0.03-0.5um": 215019,
    "vertically_integrated_mass_of_sea_salt_aerosol_0.5-5um": 215020,
    "vertically_integrated_mass_of_sea_salt_aerosol_5-20um": 215021,
    "vertically_integrated_mass_of_sulphate_aerosol": 215087,
}

TOTAL_COLUMNS: dict[str, int] = {
    "total_column_acetone": 218052,
    "total_column_acetone_product": 218053,
    "total_column_acetonitrile": 218224,
    "total_column_aldehydes": 218012,
    "total_column_amine": 218040,
    "total_column_ammonia": 218019,
    "total_column_ammonium": 218021,
    "total_column_asymmetric_chlorine_dioxide_radical": 218198,
    "total_column_bromine": 218192,
    "total_column_bromine_atom": 218191,
    "total_column_bromine_monochloride": 218193,
    "total_column_bromine_monoxide": 218176,
    "total_column_bromine_nitrate": 218194,
    "total_column_bromochlorodifluoromethane": 218082,
    "total_column_chlorine": 218066,
    "total_column_chlorine_atom": 218175,
    "total_column_chlorine_dioxide": 218063,
    "total_column_chlorodifluoromethane": 218079,
    "total_column_chloropentafluoroethane": 218075,
    "total_column_dibromomethane": 218195,
    "total_column_dichlorine_dioxide": 218069,
    "total_column_dichlorodifluoromethane": 218072,
    "total_column_dichlorotetrafluoroethane": 218074,
    "total_column_dimethyl_sulfide": 218018,
    "total_column_dinitrogen_pentoxide": 218033,
    "total_column_ethanol": 218046,
    "total_column_ethene": 218010,
    "total_column_formic_acid": 218043,
    "total_column_glyoxal": 218107,
    "total_column_hydrogen_bromide": 218068,
    "total_column_hydrogen_fluoride": 218202,
    "total_column_hydroperoxy_radical": 218028,
    "total_column_hypobromous_acid": 218070,
    "total_column_hypochlorous_acid": 218065,
    "total_column_hypropo2": 218055,
    "total_column_ic3h7o2": 218054,
    "total_column_lead": 218026,
    "total_column_methacrolein_mvk": 218050,
    "total_column_methacrylic_acid": 218044,
    "total_column_methane_sulfonic_acid": 218022,
    "total_column_methanol": 218042,
    "total_column_methyl_bromide": 218080,
    "total_column_methyl_chloride": 218078,
    "total_column_methyl_chloroform": 218077,
    "total_column_methyl_glyoxal": 218023,
    "total_column_methyl_peroxide": 218007,
    "total_column_methylperoxy_radical": 218029,
    "total_column_nitrate": 218051,
    "total_column_nitrate_radical": 218032,
    "total_column_nitrogen_oxides_transp": 218056,
    "total_column_nitryl_chloride": 218067,
    "total_column_no_to_alkyl_nitrate_operator": 218039,
    "total_column_no_to_no2_operator": 218038,
    "total_column_olefins": 218011,
    "total_column_organic_ethers": 218036,
    "total_column_organic_nitrates": 218015,
    "total_column_paraffins": 218009,
    "total_column_pernitric_acid": 218034,
    "total_column_peroxides": 218014,
    "total_column_peroxy_acetyl_radical": 218035,
    "total_column_polar_stratospheric_cloud": 218041,
    "total_column_propene": 218048,
    "total_column_radon": 210183,
    "total_column_stratospheric_ozone": 218024,
    "total_column_terpenes": 218049,
    "total_column_tetrachloromethane": 218076,
    "total_column_tribromomethane": 218197,
    "total_column_trichlorofluoromethane": 218071,
    "total_column_trichlorotrifluoroethane": 218073,
    "total_column_trifluorobromomethane": 218083,
}

AEROSOL_BUDGET: dict[str, int] = {
    "dry_deposition_of_ammonium_aerosol": 215206,
    "dry_deposition_of_coarse_mode_nitrate_aerosol": 215192,
    "dry_deposition_of_dust_aerosol_0.03-0.55um": 215028,
    "dry_deposition_of_dust_aerosol_0.55-9um": 215029,
    "dry_deposition_of_dust_aerosol_9-20um": 215030,
    "dry_deposition_of_fine_mode_nitrate_aerosol": 215191,
    "dry_deposition_of_hydrophilic_black_carbon_aerosol": 215068,
    "dry_deposition_of_hydrophilic_organic_matter_aerosol": 215052,
    "dry_deposition_of_hydrophobic_black_carbon_aerosol": 215067,
    "dry_deposition_of_hydrophobic_organic_matter_aerosol": 215051,
    "dry_deposition_of_sea_salt_aerosol_0.03-0.5um": 215004,
    "dry_deposition_of_sea_salt_aerosol_0.5-5um": 215005,
    "dry_deposition_of_sea_salt_aerosol_5-20um": 215006,
    "dry_deposition_of_sulphate_aerosol": 215082,
    "sedimentation_of_ammonium_aerosol": 215207,
    "sedimentation_of_coarse_mode_nitrate_aerosol": 215194,
    "sedimentation_of_dust_aerosol_0.03-0.55um": 215031,
    "sedimentation_of_dust_aerosol_0.55-9um": 215032,
    "sedimentation_of_dust_aerosol_9-20um": 215033,
    "sedimentation_of_fine_mode_nitrate_aerosol": 215193,
    "sedimentation_of_hydrophilic_black_carbon_aerosol": 215070,
    "sedimentation_of_hydrophilic_organic_matter_aerosol": 215054,
    "sedimentation_of_hydrophobic_black_carbon_aerosol": 215069,
    "sedimentation_of_hydrophobic_organic_matter_aerosol": 215053,
    "sedimentation_of_sea_salt_aerosol_0.03-0.5um": 215007,
    "sedimentation_of_sea_salt_aerosol_0.5-5um": 215008,
    "sedimentation_of_sea_salt_aerosol_5-20um": 215009,
    "sedimentation_of_sulphate_aerosol": 215083,
    "time_integrated_dry_deposition_mass_flux_of_ammonia": 222019,
    "time_integrated_dry_deposition_mass_flux_of_dinitrogen_pentoxide": 222033,
    "time_integrated_dry_deposition_mass_flux_of_nitric_acid": 222006,
    "time_integrated_dry_deposition_mass_flux_of_nitrogen_dioxide": 222031,
    "time_integrated_dry_deposition_mass_flux_of_nitrogen_monoxide": 222027,
    "time_integrated_dry_deposition_mass_flux_of_organic_nitrates": 222015,
    "time_integrated_dry_deposition_mass_flux_of_ozone": 222001,
    "time_integrated_dry_deposition_mass_flux_of_peroxyacetyl_nitrate": 222013,
    "time_integrated_dry_deposition_mass_flux_of_sulphur_dioxide": 222017,
    "time_integrated_wet_deposition_mass_flux_of_ammonia": 223019,
    "time_integrated_wet_deposition_mass_flux_of_dinitrogen_pentoxide": 223033,
    "time_integrated_wet_deposition_mass_flux_of_nitric_acid": 223006,
    "time_integrated_wet_deposition_mass_flux_of_nitrogen_dioxide": 223031,
    "time_integrated_wet_deposition_mass_flux_of_nitrogen_monoxide": 223027,
    "time_integrated_wet_deposition_mass_flux_of_organic_nitrates": 223015,
    "time_integrated_wet_deposition_mass_flux_of_peroxyacetyl_nitrate": 223013,
    "time_integrated_wet_deposition_mass_flux_of_sulphur_dioxide": 223017,
    "total_column_source_of_ammonium_aerosol": 215205,
    "total_column_source_of_coarse_mode_nitrate_aerosol": 215190,
    "total_column_source_of_dust_aerosol_0.03-0.55um": 215025,
    "total_column_source_of_dust_aerosol_0.55-9um": 215026,
    "total_column_source_of_dust_aerosol_9-20um": 215027,
    "total_column_source_of_fine_mode_nitrate_aerosol": 215189,
    "total_column_source_of_hydrophilic_black_carbon_aerosol": 215066,
    "total_column_source_of_hydrophilic_organic_matter_aerosol": 215050,
    "total_column_source_of_hydrophobic_black_carbon_aerosol": 215065,
    "total_column_source_of_hydrophobic_organic_matter_aerosol": 215049,
    "total_column_source_of_sea_salt_aerosol_0.03-0.5um": 215001,
    "total_column_source_of_sea_salt_aerosol_0.5-5um": 215002,
    "total_column_source_of_sea_salt_aerosol_5-20um": 215003,
    "total_column_source_of_sulphate_aerosol": 215081,
    "wet_deposition_of_ammonium_aerosol_by_convective_precipitation": 215209,
    "wet_deposition_of_ammonium_aerosol_by_large_scale_precipitation": 215208,
    "wet_deposition_of_coarse_mode_nitrate_aerosol_by_convective_precipitation": 215198,
    "wet_deposition_of_coarse_mode_nitrate_aerosol_by_large_scale_precipitation": 215196,
    "wet_deposition_of_dust_aerosol_0.03-0.55um_by_convective_precipitation": 215037,
    "wet_deposition_of_dust_aerosol_0.03-0.55um_by_large_scale_precipitation": 215034,
    "wet_deposition_of_dust_aerosol_0.55-9um_by_convective_precipitation": 215038,
    "wet_deposition_of_dust_aerosol_0.55-9um_by_large_scale_precipitation": 215035,
    "wet_deposition_of_dust_aerosol_9-20um_by_convective_precipitation": 215039,
    "wet_deposition_of_dust_aerosol_9-20um_by_large_scale_precipitation": 215036,
    "wet_deposition_of_fine_mode_nitrate_aerosol_by_convective_precipitation": 215197,
    "wet_deposition_of_fine_mode_nitrate_aerosol_by_large_scale_precipitation": 215195,
    "wet_deposition_of_hydrophilic_black_carbon_aerosol_by_convective_precipitation": 215074,
    "wet_deposition_of_hydrophilic_black_carbon_aerosol_by_large_scale_precipitation": 215072,
    "wet_deposition_of_hydrophilic_organic_matter_aerosol_by_convective_precipitation": 215058,
    "wet_deposition_of_hydrophilic_organic_matter_aerosol_by_large_scale_precipitation": 215056,
    "wet_deposition_of_hydrophobic_black_carbon_aerosol_by_convective_precipitation": 215073,
    "wet_deposition_of_hydrophobic_black_carbon_aerosol_by_large_scale_precipitation": 215071,
    "wet_deposition_of_hydrophobic_organic_matter_aerosol_by_convective_precipitation": 215057,
    "wet_deposition_of_hydrophobic_organic_matter_aerosol_by_large_scale_precipitation": 215055,
    "wet_deposition_of_sea_salt_aerosol_0.03-0.5um_by_convective_precipitation": 215013,
    "wet_deposition_of_sea_salt_aerosol_0.03-0.5um_by_large_scale_precipitation": 215010,
    "wet_deposition_of_sea_salt_aerosol_0.5-5um_by_convective_precipitation": 215014,
    "wet_deposition_of_sea_salt_aerosol_0.5-5um_by_large_scale_precipitation": 215011,
    "wet_deposition_of_sea_salt_aerosol_5-20um_by_convective_precipitation": 215015,
    "wet_deposition_of_sea_salt_aerosol_5-20um_by_large_scale_precipitation": 215012,
    "wet_deposition_of_sulphate_aerosol_by_convective_precipitation": 215085,
    "wet_deposition_of_sulphate_aerosol_by_large_scale_precipitation": 215084,
}

AEROSOL_PRESSURE_LEVEL: dict[str, int] = {
    "sea_salt_aerosol_0.03-0.5um_mixing_ratio": 210001,
    "sea_salt_aerosol_0.5-5um_mixing_ratio": 210002,
    "sea_salt_aerosol_5-20um_mixing_ratio": 210003,
    "hydrophilic_organic_matter_aerosol_mixing_ratio": 210007,
    "hydrophobic_organic_matter_aerosol_mixing_ratio": 210008,
    "hydrophilic_black_carbon_aerosol_mixing_ratio": 210009,
    "hydrophobic_black_carbon_aerosol_mixing_ratio": 210010,
    "sulphate_aerosol_mixing_ratio": 210011,
    "nitrate_fine_mode_aerosol_mass_mixing_ratio": 210247,
    "nitrate_coarse_mode_aerosol_mass_mixing_ratio": 210248,
    "ammonium_aerosol_mass_mixing_ratio": 210249,
    "anthropogenic_secondary_organic_aerosol_mass_mixing_ratio": 210253,
    "biogenic_secondary_organic_aerosol_mass_mixing_ratio": 210252,
    "volcanic_sulphur_dioxide": 210170,
}

GAS_PRESSURE_LEVEL: dict[str, int] = {
    "ozone": 210203,
    "carbon_monoxide": 210123,
    "nitrogen_dioxide": 210121,
    "nitrogen_monoxide": 217027,
    "sulphur_dioxide": 210122,
    "formaldehyde": 210124,
    "nitric_acid": 217006,
    "peroxyacetyl_nitrate": 217013,
    "hydroxyl_radical": 217030,
    "hydrogen_peroxide": 217003,
    "methane": 217004,
    "ethane": 217045,
    "propane": 217047,
    "isoprene": 217016,
    "ammonia": 217019,
}

DUST_MIXING_RATIOS: dict[str, int] = {
    "dust_aerosol_0.03-0.55um_mixing_ratio": 210004,
    "dust_aerosol_0.55-0.9um_mixing_ratio": 210005,
    "dust_aerosol_0.9-20um_mixing_ratio": 210006,
}

SINGLE_LEVEL = {**AEROSOL_SINGLE_LEVEL, **TOTAL_COLUMNS, **AEROSOL_BUDGET}
PRESSURE_LEVEL = {**AEROSOL_PRESSURE_LEVEL, **GAS_PRESSURE_LEVEL}
#: The dust mixing ratios are on pressure levels in the other store, not on model levels.
MODEL_LEVEL = {**PRESSURE_LEVEL, **DUST_MIXING_RATIOS}

#: Level type -> the variables requested on it.
LEVEL_TYPES: dict[str, dict[str, int]] = {
    "single": SINGLE_LEVEL,
    "pressure": PRESSURE_LEVEL,
    "model": MODEL_LEVEL,
}

#: Suffix of the near-surface (lowest model level) variables.
LOWEST_MODEL_LEVEL_SUFFIX = "_at_lowest_model_level"

LICENCE = {
    "license": "CC-BY-4.0",
    "license_url": "https://creativecommons.org/licenses/by/4.0/",
    "attribution": (
        "Generated using Copernicus Atmosphere Monitoring Service information "
        "(cams-global-atmospheric-composition-forecasts, doi:10.24381/04a0b097). Neither "
        "the European Commission nor ECMWF is responsible for any use of this information."
    ),
}


def store_name(ads_name: str, level_type: str = "single") -> str:
    """The store's name for an ADS variable: ``.`` and ``-`` in a size bin spelt out.

    ``sea_salt_aerosol_0.03-0.5um_mixing_ratio`` becomes
    ``sea_salt_aerosol_0_03_to_0_5um_mixing_ratio``; on the lowest model level it gains
    :data:`LOWEST_MODEL_LEVEL_SUFFIX`.
    """
    name = ads_name.replace("-", "_to_").replace(".", "_")
    return name + LOWEST_MODEL_LEVEL_SUFFIX if level_type == "model" else name


def units_of(ads_name: str, level_type: str) -> str:
    """Units of an ADS variable, in the ADS's spelling (checked against its NetCDF)."""
    if ads_name.startswith("particulate_matter_"):
        return "kg m**-3"
    if "optical_depth" in ads_name:
        return "1"
    if level_type != "single":
        return "kg kg**-1"
    if ads_name.startswith(_FLUX_PREFIXES):
        return "kg m**-2 s**-1"
    return "kg m**-2"


_FLUX_PREFIXES = (
    "dry_deposition_of_",
    "wet_deposition_of_",
    "sedimentation_of_",
    "total_column_source_of_",
)


def store_variables() -> dict[str, tuple[str, str, int]]:
    """Every variable of the store: name -> (level type, ADS name, GRIB paramId)."""
    return {
        store_name(ads_name, level_type): (level_type, ads_name, param_id)
        for level_type, table in LEVEL_TYPES.items()
        for ads_name, param_id in table.items()
    }


class IncompleteDay(RuntimeError):
    """One of a day's requests failed, so the day is not written (it is retried later)."""


class InvalidRequest(RuntimeError):
    """The ADS rejected a request as invalid. Repeating one can get an account disabled."""


# --------------------------------------------------------------------------------------
# What the ADS serves for a day
# --------------------------------------------------------------------------------------


def _dates(entry: dict) -> list[tuple[dt.date, dt.date]]:
    spans = []
    for item in entry.get("date", []):
        first, _, last = item.partition("/")
        spans.append((dt.date.fromisoformat(first), dt.date.fromisoformat(last or first)))
    return spans


class Availability:
    """Which variables the ADS serves on a day, from the dataset's ``constraints.json``.

    The ADS form is driven by this list of allowed combinations. A variable counts as
    served on a level type for a day when, for both runs, some entry covering the day
    offers every one of :data:`LEAD_HOURS` (and, on pressure levels, every level).
    """

    def __init__(self, constraints: list[dict]):
        """Wrap the parsed ``constraints.json`` list of allowed combinations."""
        self.constraints = constraints

    def served(self, day: pd.Timestamp, level_type: str) -> tuple[list[str], str | None]:
        """ADS variable names served on ``day``, and the lowest model level for ``model``."""
        wanted = LEVEL_TYPES[level_type]
        date = pd.Timestamp(day).date()
        leads: dict[tuple[str, str], set[str]] = {}
        model_levels: set[int] = set()
        for entry in self.constraints:
            has_pl = "pressure_level" in entry
            has_ml = "model_level" in entry
            kind = "model" if has_ml else "pressure" if has_pl else "single"
            if kind != level_type:
                continue
            if not any(first <= date <= last for first, last in _dates(entry)):
                continue
            if has_pl and not set(CAMS_PRESSURE_LEVELS) <= set(entry["pressure_level"]):
                continue
            variables = set(entry.get("variable", [])) & set(wanted)
            if not variables:
                continue
            if has_ml:
                model_levels.update(int(level) for level in entry["model_level"])
            for run in entry.get("time", []):
                for variable in variables:
                    leads.setdefault((variable, run), set()).update(entry.get("leadtime_hour", []))
        need = {str(h) for h in LEAD_HOURS}
        names = [
            name for name in wanted if all(need <= leads.get((name, run), set()) for run in RUNS)
        ]
        lowest = str(max(model_levels)) if level_type == "model" and model_levels else None
        return names, lowest


def fetch_constraints(cache: pathlib.Path, max_age_hours: float = 24.0) -> list[dict]:
    """The dataset's ``constraints.json``, cached in ``cache`` for ``max_age_hours``."""
    if cache.is_file() and time.time() - cache.stat().st_mtime < max_age_hours * 3600:
        return json.loads(cache.read_text())
    try:
        with urllib.request.urlopen(CATALOGUE_URL, timeout=60) as response:
            links = {link["rel"]: link["href"] for link in json.load(response)["links"]}
        with urllib.request.urlopen(links["constraints"], timeout=120) as response:
            body = response.read()
        constraints = json.loads(body)
    except (OSError, KeyError, ValueError) as exc:
        if cache.is_file():
            logger.warning(f"ADS constraints refresh failed ({exc}); using the cached copy")
            return json.loads(cache.read_text())
        raise
    cache.parent.mkdir(parents=True, exist_ok=True)
    part = cache.with_name(cache.name + ".part")
    part.write_bytes(body)
    os.replace(part, cache)
    return constraints


# --------------------------------------------------------------------------------------
# NetCDF -> store layout
# --------------------------------------------------------------------------------------


def to_valid_time(ds: xr.Dataset) -> xr.Dataset:
    """Fold ``forecast_reference_time`` x ``forecast_period`` into ``time`` (valid time).

    A day's runs and leads never produce the same valid time twice, so the eight steps
    sit on one axis; ``leadtime_hour`` keeps which lead each step is.
    """
    steps = []
    for run in ds["forecast_reference_time"].values:
        for lead in ds["forecast_period"].values:
            step = ds.sel(forecast_reference_time=run, forecast_period=lead)
            hours = int(np.asarray(lead).astype("timedelta64[h]").astype(int))
            step = step.drop_vars(
                [
                    n
                    for n in ("forecast_reference_time", "forecast_period", "valid_time")
                    if n in step.variables
                ]
            )
            steps.append(
                step.expand_dims(
                    time=[np.datetime64(run, "ns") + np.timedelta64(hours, "h")]
                ).assign_coords(leadtime_hour=("time", np.array([hours], dtype="int16")))
            )
    return xr.concat(
        steps, dim="time", data_vars="all", coords="different", compat="equals", join="exact"
    ).sortby("time")


def rename_by_param_id(ds: xr.Dataset, level_type: str) -> xr.Dataset:
    """Rename a NetCDF's GRIB short names to store names, matching on ``GRIB_paramId``.

    Raises:
        ValueError: A variable's paramId is not one this level type requests.
    """
    by_id = {pid: name for name, pid in LEVEL_TYPES[level_type].items()}
    renames = {}
    for var in ds.data_vars:
        pid = int(ds[var].attrs.get("GRIB_paramId", -1))
        if pid not in by_id:
            raise ValueError(
                f"{var!r} (paramId {pid}) is not a requested {level_type}-level variable"
            )
        renames[var] = store_name(by_id[pid], level_type)
    ds = ds.rename(renames)
    if level_type == "model":
        ds = ds.squeeze("model_level", drop=True) if "model_level" in ds.dims else ds
        ds = ds.drop_vars("model_level", errors="ignore")
    return ds


def _variable_attrs(name: str) -> dict[str, Any]:
    level_type, ads_name, param_id = store_variables()[name]
    long_name = ads_name.replace("_", " ")
    attrs = {
        "long_name": long_name + (" at the lowest model level" if level_type == "model" else ""),
        "units": units_of(ads_name, level_type),
        "ads_variable": ads_name,
        "GRIB_paramId": param_id,
    }
    if ads_name.startswith("time_integrated_"):
        attrs["comment"] = "Accumulated from the run's start to the valid time; see leadtime_hour."
    return attrs


def pad_to_schema(
    ds: xr.Dataset | None, times: pd.DatetimeIndex, latitude, longitude, leads
) -> xr.Dataset:
    """``ds`` with every store variable, those the ADS did not serve as NaN.

    Each variable is float32 with :func:`_variable_attrs`; the absent ones are lazy, so
    a day with nothing on pressure levels costs nothing to pad.
    """
    ds = ds if ds is not None else xr.Dataset()
    coords = {
        "time": times,
        "pressure_level": np.array([float(level) for level in CAMS_PRESSURE_LEVELS]),
        "latitude": latitude,
        "longitude": longitude,
    }
    out = {}
    for name, (level_type, *_rest) in store_variables().items():
        dims = (
            ("time", "pressure_level", "latitude", "longitude")
            if level_type == "pressure"
            else ("time", "latitude", "longitude")
        )
        if name in ds.data_vars:
            variable = ds[name]
            if level_type == "pressure":
                variable = variable.sel(pressure_level=coords["pressure_level"])
            variable = variable.transpose(*dims).astype("float32")
        else:
            shape = tuple(len(coords[d]) for d in dims)
            chunks = tuple(1 if d == "time" else -1 for d in dims)
            variable = xr.DataArray(
                dsa.full(shape, np.nan, dtype="float32", chunks=chunks), dims=dims
            )
        variable.attrs = _variable_attrs(name)
        out[name] = variable
    padded = xr.Dataset(out, coords=coords)
    return padded.assign_coords(leadtime_hour=("time", np.asarray(leads, dtype="int16")))


# --------------------------------------------------------------------------------------
# Provider
# --------------------------------------------------------------------------------------


class CAMSCompositionExtraProvider(_CAMSProvider):
    """The CAMS global composition variables no other store holds, one UTC day a partition."""

    name = "cams-global-composition-extra"
    dataset_id = GLOBAL_COMPOSITION_DATASET
    store_prefix = STORE_PREFIX
    archive_subdir = "composition-extra"
    append_dim = "time"
    licence = LICENCE
    #: A day is ~12 GB as float32 but stays dask-backed from the extracted NetCDFs, and
    #: the writer streams it chunk by chunk; the up-front size check would refuse it.
    guard_memory = False
    #: Requests sent to the ADS at once: a day's three together, and no more. A request
    #: for a date on tape waits ~1 h whatever its size (58 min for 8 fields on
    #: 2026-12-30), so sequential requests would make a day take three hours.
    max_parallel_requests: int = 3
    #: Raw downloads are deleted once their day is written (~6 GB a day zipped).
    keep_downloads: bool = False
    #: Mantissa bits kept: the floor, and more where the bit information asks for it
    #: (:mod:`~planetary_datasets.providers.cams_composition_extra_keepbits`).
    keepbits = KEEPBITS_FLOOR
    keepbits_by_variable = EXTRA_KEEPBITS

    def __init__(
        self,
        config: Config | None = None,
        archive_dir: str | os.PathLike | None = None,
        constraints: list[dict] | None = None,
    ):
        """Build the provider; ``constraints`` replaces the ADS's (for tests)."""
        super().__init__(config=config, archive_dir=archive_dir)
        self._constraints = constraints

    @property
    def variables(self) -> tuple[str, ...]:
        """Every variable the store holds."""
        return tuple(store_variables())

    @property
    def availability(self) -> Availability:
        """What the ADS serves, from its constraints (fetched once, cached a day on disk)."""
        if self._constraints is None:
            self._constraints = fetch_constraints(self.archive_dir / "constraints.json")
        return Availability(self._constraints)

    @staticmethod
    def window(it: pd.Timestamp) -> tuple[pd.Timestamp, pd.Timestamp]:
        """Half-open ``[day, day + 1)`` window of a partition."""
        start = pd.Timestamp(it).normalize()
        return start, start + pd.Timedelta(1, "D")

    @staticmethod
    def valid_times(it: pd.Timestamp) -> pd.DatetimeIndex:
        """The day's eight valid times, 00Z to 21Z."""
        day = pd.Timestamp(it).normalize()
        return pd.DatetimeIndex(
            sorted(
                day + pd.Timedelta(int(run[:2]) + lead, "h") for run in RUNS for lead in LEAD_HOURS
            )
        )

    def target_path(self, it: pd.Timestamp, level_type: str) -> pathlib.Path:
        """Where a day's download for one level type is kept until the day is written."""
        return self.archive_dir / f"{pd.Timestamp(it):%Y%m%d}_{level_type}.nc.zip"

    def build_requests(self, it: pd.Timestamp) -> dict[str, dict[str, Any]]:
        """The day's ADS requests by level type, each only for the variables it serves."""
        day = pd.Timestamp(it).normalize()
        requests = {}
        for level_type in LEVEL_TYPES:
            names, lowest = self.availability.served(day, level_type)
            if not names or (level_type == "model" and lowest is None):
                continue
            request: dict[str, Any] = {
                "variable": names,
                "date": [f"{day:%Y-%m-%d}/{day:%Y-%m-%d}"],
                "time": list(RUNS),
                "leadtime_hour": [str(h) for h in LEAD_HOURS],
                "type": ["forecast"],
                "data_format": "netcdf_zip",
            }
            if level_type == "pressure":
                request["pressure_level"] = list(CAMS_PRESSURE_LEVELS)
            if level_type == "model":
                request["model_level"] = [lowest]
            requests[level_type] = request
        return requests

    def _invalid_ledger(self) -> pathlib.Path:
        return self.archive_dir / "invalid_requests.txt"

    def invalid_days(self) -> set[str]:
        """Days a request for which the ADS rejected as invalid; never asked for again."""
        ledger = self._invalid_ledger()
        if not ledger.is_file():
            return set()
        return {line.split()[0] for line in ledger.read_text().splitlines() if line.strip()}

    def _retrieve_one(self, request: dict[str, Any], dst: pathlib.Path) -> pathlib.Path:
        if dst.is_file() and dst.stat().st_size > 0:
            logger.debug(f"{self.name}: {dst.name} already downloaded")
            return dst
        dst.parent.mkdir(parents=True, exist_ok=True)
        part = dst.with_name(dst.name + ".part")
        part.unlink(missing_ok=True)
        client = cds_client(self.config, quiet=True, progress=False)
        logger.info(f"{self.name}: requesting {dst.name} ({len(request['variable'])} variables)")
        try:
            client.retrieve(self.dataset_id, request).download(target=str(part))
        except MissingCredential:
            raise
        except Exception as exc:  # noqa: BLE001 - the client raises bare HTTP errors
            part.unlink(missing_ok=True)
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if status == 400:
                raise InvalidRequest(f"{dst.name}: {exc}") from exc
            raise IncompleteDay(f"{self.name}: retrieval of {dst.name} failed: {exc}") from exc
        if not part.is_file() or part.stat().st_size == 0:
            part.unlink(missing_ok=True)
            raise IncompleteDay(f"{self.name}: retrieval of {dst.name} produced no data")
        os.replace(part, dst)
        return dst

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Retrieve the day's requests; all of them, or raise :class:`IncompleteDay`.

        A day the ADS has rejected as invalid is skipped (an empty list) from then on, and
        recorded in ``invalid_requests.txt`` under the archive directory.
        """
        day = pd.Timestamp(it).normalize()
        if f"{day:%Y-%m-%d}" in self.invalid_days():
            logger.warning(f"{self.name}: {day:%Y-%m-%d} was rejected as invalid before; skipping")
            return []
        requests = self.build_requests(day)
        if not requests:
            logger.info(f"{self.name}: the ADS serves none of the variables on {day:%Y-%m-%d}")
            return []
        targets = {lt: self.target_path(day, lt) for lt in requests}
        try:
            with ThreadPoolExecutor(max_workers=self.max_parallel_requests) as pool:
                futures = {
                    lt: pool.submit(self._retrieve_one, requests[lt], targets[lt])
                    for lt in requests
                }
                return [str(futures[lt].result()) for lt in requests]
        except InvalidRequest as exc:
            ledger = self._invalid_ledger()
            ledger.parent.mkdir(parents=True, exist_ok=True)
            with ledger.open("a") as out:
                out.write(f"{day:%Y-%m-%d} {str(exc)[:300]}\n")
            logger.error(f"{self.name}: the ADS rejected a request for {day:%Y-%m-%d}: {exc}")
            return []

    @staticmethod
    def level_type_of(path: str | os.PathLike) -> str:
        """Level type of a download, from its :meth:`target_path` name."""
        stem = pathlib.Path(path).name.split(".")[0]
        return stem.rsplit("_", 1)[-1]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Open a day's downloads as the store's full schema on ``time`` (valid time)."""
        day = pd.Timestamp(it).normalize()
        extract_to = (
            pathlib.Path(temp_dir) if temp_dir is not None else self.archive_dir / "extracted"
        )
        parts = []
        for path in input_files:
            level_type = self.level_type_of(path)
            for member in extract_zip_to_dir(path, extract_to / level_type):
                if member.suffix != ".nc":
                    continue
                ds = xr.open_dataset(member, chunks={}, decode_timedelta=True)
                parts.append(to_valid_time(rename_by_param_id(ds, level_type)))
        if not parts:
            raise ValueError(f"{self.name}: nothing to process for {day:%Y-%m-%d}")
        merged = xr.merge(parts, compat="no_conflicts", join="exact", combine_attrs="drop")
        times = self.valid_times(day)
        if not merged.indexes["time"].equals(times):
            raise IncompleteDay(
                f"{self.name}: {day:%Y-%m-%d} has times {list(merged['time'].values)}"
            )
        padded = pad_to_schema(
            merged,
            times,
            merged["latitude"].values,
            merged["longitude"].values,
            merged["leadtime_hour"].values,
        )
        padded.attrs = self.root_attrs()
        return finalise(padded, append_dim=self.append_dim)

    def root_attrs(self) -> dict[str, str]:
        """The store's title, summary and provenance (the licence is :data:`LICENCE`)."""
        return {
            "title": (
                "CAMS global atmospheric composition: aerosol and reactive-gas fields not in "
                "cams_analysis_and_forecast"
            ),
            "summary": (
                "Copernicus Atmosphere Monitoring Service global analyses and forecasts on a 0.4 "
                "degree grid every 3 hours (00Z/12Z analyses and their 3, 6 and 9 hour "
                "forecasts; leadtime_hour says which): PM1/PM2.5/PM10, organic and secondary "
                "organic AOD, volcanic SO2, aerosol burdens, the aerosol budget (sources, dry "
                "and wet deposition, sedimentation), seventy chemical total columns, aerosol "
                "and reactive-gas mixing ratios on 25 pressure levels and on the lowest model "
                "level. Variables the ADS did not yet serve on a date are NaN."
            ),
            "source": f"Copernicus Atmosphere Data Store, {GLOBAL_COMPOSITION_DATASET}",
            "source_url": SOURCE_URL,
            "institution": "European Centre for Medium-Range Weather Forecasts (CAMS)",
            "doi": "10.24381/04a0b097",
            "references": "Inness et al. (2019), Atmos. Chem. Phys. 19, 3515-3556",
        }

    def prepare_for_write(self, processed: xr.Dataset) -> xr.Dataset:
        """Round as :attr:`keepbits_by_variable` says and note how on each variable."""
        rounded = super().prepare_for_write(processed)
        for name in rounded.data_vars:
            if KEEPBITS_ATTR in rounded[name].attrs:
                rounded[name].attrs[KEEPBITS_NOTE_ATTR] = KEEPBITS_NOTE
        return rounded

    def record_rounding(self, unrounded_days: list[str]) -> list[str]:
        """Add the rounding attributes to a store created before rounding was.

        Appends leave an array's attributes as the store's first write set them, so a store
        that began unrounded never gains :data:`KEEPBITS_ATTR` by itself. This sets it and
        the note on every variable that lacks them, and lists the days written before
        rounding (still full precision) in the root attribute ``bitround_unrounded_days``.
        Run it with no writer on the store.

        Args:
            unrounded_days: ISO dates of the days already written at full precision.

        Returns:
            The variables whose attributes were added.
        """
        import zarr

        session = self.get_icechunk_repo().writable_session("main")
        root = zarr.open_group(session.store, mode="r+")
        changed = []
        for name in self.variables:
            if name not in root or KEEPBITS_ATTR in root[name].attrs:
                continue
            keep = self.keepbits_for(name)
            if keep is None or keep >= 23:
                continue
            root[name].attrs.update({KEEPBITS_ATTR: keep, KEEPBITS_NOTE_ATTR: KEEPBITS_NOTE})
            changed.append(name)
        days = ", ".join(sorted(unrounded_days))
        if root.attrs.get("bitround_unrounded_days") != days:
            root.attrs["bitround_unrounded_days"] = days
        if session.has_uncommitted_changes:
            session.commit(f"bit-rounding attributes for {len(changed)} variables")
        return changed

    def write_to_icechunk(self, repo, processed: xr.Dataset) -> bool:
        """Write the day, then delete its downloads unless :attr:`keep_downloads`."""
        written = super().write_to_icechunk(repo, processed)
        if written and not self.keep_downloads:
            day = pd.Timestamp(processed["time"].values[0]).normalize()
            for key in self.download_keys():
                self.target_path(day, key).unlink(missing_ok=True)
        return written

    def download_keys(self) -> tuple[str, ...]:
        """The per-request keys a day's downloads are named by (see :meth:`target_path`)."""
        return tuple(LEVEL_TYPES)
