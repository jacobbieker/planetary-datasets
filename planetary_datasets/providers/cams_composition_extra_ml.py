"""CAMS composition-extra species on all 137 model levels.

The companion of :mod:`planetary_datasets.providers.cams_composition_extra`: the same 29
aerosol and reactive-gas species plus the three dust bins, on every level of the L137
model (``bkr/cams/cams_global_composition_extra_ml.icechunk``), where that store keeps
the 25 pressure levels and the lowest model level only.

The layout follows the other store: one UTC day per partition, eight valid times (the
00Z and 12Z analyses and their 3, 6 and 9 hour forecasts, ``leadtime_hour`` on
``time``), float32, variables the ADS did not serve on a day written as NaN. Levels are
``model_level`` 1 (top) to 137 (surface), with the hybrid coefficients as coordinates:
``hybrid_a_half``/``hybrid_b_half`` on the 138 half levels (``model_level_half`` 0-137)
and their means ``hybrid_a``/``hybrid_b`` on the full levels, so that the pressure of a
level is ``a + b * surface_pressure``. They come from the ``pv`` array of the GRIB
messages the ADS converted.

A day is 32 x 137 x 8 = 35,072 fields, past the ADS's 10,000-field limit, so it is four
requests of eight species each, sent at most :attr:`max_parallel_requests` at a time.
Only days on the 137-level model (from 2019-07-09) are served; earlier ones are skipped.
"""

from __future__ import annotations

import pathlib
from typing import Any, List

import dask.array as dsa
import icechunk
import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.dataset import make_lat_lon_coords_consistent
from planetary_datasets.common.store import split_manifests_along
from planetary_datasets.providers.cams import extract_zip_to_dir
from planetary_datasets.providers.cams_composition_extra import (
    LEAD_HOURS,
    MODEL_LEVEL,
    RUNS,
    SOURCE_URL,
    CAMSCompositionExtraProvider,
    IncompleteDay,
    _dates,
    store_name,
    to_valid_time,
    units_of,
)
from planetary_datasets.providers.cams_composition_extra_keepbits import ML_KEEPBITS

STORE_PREFIX = "bkr/cams/cams_global_composition_extra_ml.icechunk"

#: Levels of the L137 model, top to surface.
MODEL_LEVELS = np.arange(1, 138, dtype="int16")
#: Species per request: 8 x 137 levels x 8 steps = 8,768 fields, inside the 10,000 limit.
SPECIES_PER_REQUEST = 8
#: Model levels per stored chunk: 20 x 451 x 900 float32 is ~32 MB raw.
LEVEL_CHUNK = 20
#: Read a step and a level block at a time: unchunked, a variable is one ~1.8 GB block.
READ_CHUNKS = {"forecast_period": 1, "forecast_reference_time": 1, "model_level": LEVEL_CHUNK}
#: Days per manifest piece: a day is ~1,800 chunks, so a piece covers ~54,000.
MANIFEST_SPLIT_DAYS = 30


def served_on_all_levels(constraints: list[dict], day: pd.Timestamp) -> list[str]:
    """ADS names of :data:`MODEL_LEVEL` species served on ``day`` on every L137 level."""
    date = pd.Timestamp(day).date()
    need_levels = {str(level) for level in MODEL_LEVELS}
    leads: dict[tuple[str, str], set[str]] = {}
    for entry in constraints:
        if "model_level" not in entry or not need_levels <= set(entry["model_level"]):
            continue
        if not any(first <= date <= last for first, last in _dates(entry)):
            continue
        for variable in set(entry.get("variable", [])) & set(MODEL_LEVEL):
            for run in entry.get("time", []):
                leads.setdefault((variable, run), set()).update(entry.get("leadtime_hour", []))
    need = {str(h) for h in LEAD_HOURS}
    return [n for n in MODEL_LEVEL if all(need <= leads.get((n, run), set()) for run in RUNS)]


def hybrid_coordinates(pv) -> dict[str, tuple]:
    """Half- and full-level hybrid coefficients from a GRIB ``pv`` array (a then b)."""
    pv = np.asarray(pv, dtype="float64")
    if pv.size != 2 * (len(MODEL_LEVELS) + 1):
        raise ValueError(f"expected {2 * (len(MODEL_LEVELS) + 1)} pv values, got {pv.size}")
    a_half, b_half = pv[: pv.size // 2], pv[pv.size // 2 :]
    return {
        "hybrid_a_half": (
            "model_level_half",
            a_half,
            {"units": "Pa", "long_name": "hybrid a at half levels"},
        ),
        "hybrid_b_half": (
            "model_level_half",
            b_half,
            {"units": "1", "long_name": "hybrid b at half levels"},
        ),
        "hybrid_a": (
            "model_level",
            (a_half[:-1] + a_half[1:]) / 2,
            {"units": "Pa", "long_name": "hybrid a at full levels"},
        ),
        "hybrid_b": (
            "model_level",
            (b_half[:-1] + b_half[1:]) / 2,
            {"units": "1", "long_name": "hybrid b at full levels"},
        ),
    }


def _variable_attrs(ads_name: str) -> dict[str, Any]:
    return {
        "long_name": ads_name.replace("_", " "),
        "units": units_of(ads_name, "model"),
        "ads_variable": ads_name,
        "GRIB_paramId": MODEL_LEVEL[ads_name],
    }


class CAMSCompositionExtraMLProvider(CAMSCompositionExtraProvider):
    """The composition-extra species on all 137 model levels, one UTC day a partition."""

    name = "cams-global-composition-extra-ml"
    store_prefix = STORE_PREFIX
    archive_subdir = "composition-extra-ml"
    #: Its own ADS budget, separate from the pressure-level lane's.
    max_parallel_requests: int = 2
    keepbits_by_variable = ML_KEEPBITS

    @property
    def variables(self) -> tuple[str, ...]:
        """Every variable the store holds."""
        return tuple(store_name(n, "pressure") for n in MODEL_LEVEL)

    def repository_config(self) -> icechunk.RepositoryConfig:
        """Manifests split along ``time``, a piece per :data:`MANIFEST_SPLIT_DAYS` days."""
        return split_manifests_along("time", MANIFEST_SPLIT_DAYS * len(RUNS) * len(LEAD_HOURS))

    def download_keys(self) -> tuple[str, ...]:
        """One key per request: ``ml0`` to ``ml3``."""
        count = -(-len(MODEL_LEVEL) // SPECIES_PER_REQUEST)
        return tuple(f"ml{i}" for i in range(count))

    def build_requests(self, it: pd.Timestamp) -> dict[str, dict[str, Any]]:
        """The day's requests, eight served species each, every level."""
        day = pd.Timestamp(it).normalize()
        names = served_on_all_levels(self.availability.constraints, day)
        requests = {}
        for index in range(0, len(names), SPECIES_PER_REQUEST):
            requests[f"ml{index // SPECIES_PER_REQUEST}"] = {
                "variable": names[index : index + SPECIES_PER_REQUEST],
                "model_level": [str(level) for level in MODEL_LEVELS],
                "date": [f"{day:%Y-%m-%d}/{day:%Y-%m-%d}"],
                "time": list(RUNS),
                "leadtime_hour": [str(h) for h in LEAD_HOURS],
                "type": ["forecast"],
                "data_format": "netcdf_zip",
            }
        return requests

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Open a day's downloads as the full schema on ``time`` and ``model_level``."""
        day = pd.Timestamp(it).normalize()
        extract_to = (
            pathlib.Path(temp_dir) if temp_dir is not None else self.archive_dir / "extracted"
        )
        by_id = {pid: name for name, pid in MODEL_LEVEL.items()}
        parts, pv = [], None
        for path in input_files:
            for member in extract_zip_to_dir(path, extract_to / self.level_type_of(path)):
                if member.suffix != ".nc":
                    continue
                ds = xr.open_dataset(member, chunks=READ_CHUNKS, decode_timedelta=True)
                renames = {}
                for var in ds.data_vars:
                    pid = int(ds[var].attrs.get("GRIB_paramId", -1))
                    if pid not in by_id:
                        raise ValueError(f"{var!r} (paramId {pid}) is not a requested species")
                    renames[var] = store_name(by_id[pid], "pressure")
                    if pv is None and "GRIB_pv" in ds[var].attrs:
                        pv = ds[var].attrs["GRIB_pv"]
                ds = ds.rename(renames)
                ds = ds.assign_coords(model_level=ds["model_level"].values.astype("int16"))
                parts.append(to_valid_time(ds).reindex(model_level=MODEL_LEVELS))
        if not parts:
            raise ValueError(f"{self.name}: nothing to process for {day:%Y-%m-%d}")
        if pv is None:
            raise IncompleteDay(f"{self.name}: {day:%Y-%m-%d} has no hybrid coefficients (pv)")
        merged = xr.merge(parts, compat="no_conflicts", join="exact", combine_attrs="drop")
        times = self.valid_times(day)
        if not merged.indexes["time"].equals(times):
            raise IncompleteDay(
                f"{self.name}: {day:%Y-%m-%d} has times {list(merged['time'].values)}"
            )

        dims = ("time", "model_level", "latitude", "longitude")
        shape = (len(times), len(MODEL_LEVELS), merged.sizes["latitude"], merged.sizes["longitude"])
        out = {}
        for ads_name in MODEL_LEVEL:
            name = store_name(ads_name, "pressure")
            if name in merged.data_vars:
                variable = merged[name].transpose(*dims).astype("float32")
            else:
                chunks = (1, LEVEL_CHUNK, shape[2], shape[3])
                variable = xr.DataArray(
                    dsa.full(shape, np.nan, dtype="float32", chunks=chunks), dims=dims
                )
            variable.attrs = _variable_attrs(ads_name)
            out[name] = variable
        ds = xr.Dataset(
            out,
            coords={
                "time": times,
                "model_level": ("model_level", MODEL_LEVELS, {"long_name": "model level, 1 = top"}),
                "model_level_half": (
                    "model_level_half",
                    np.arange(len(MODEL_LEVELS) + 1, dtype="int16"),
                ),
                "latitude": merged["latitude"].values,
                "longitude": merged["longitude"].values,
                "leadtime_hour": (
                    "time",
                    np.asarray(merged["leadtime_hour"].values, dtype="int16"),
                ),
                **hybrid_coordinates(pv),
            },
            attrs=self.root_attrs(),
        )
        ds = make_lat_lon_coords_consistent(ds)
        return ds.chunk({"time": 1, "model_level": LEVEL_CHUNK, "latitude": -1, "longitude": -1})

    def root_attrs(self) -> dict[str, str]:
        """Title, summary and provenance (the licence is the companion store's)."""
        return {
            "title": (
                "CAMS global atmospheric composition: aerosol and reactive-gas species on "
                "model levels"
            ),
            "summary": (
                "Copernicus Atmosphere Monitoring Service global analyses and forecasts on a 0.4 "
                "degree grid every 3 hours (00Z/12Z analyses and their 3, 6 and 9 hour "
                "forecasts; leadtime_hour says which): mixing ratios of 16 aerosol species and "
                "bins, volcanic SO2 and 15 reactive gases on all 137 model levels (1 = top), "
                "with the hybrid coefficients (pressure = hybrid_a + hybrid_b * surface "
                "pressure). Species the ADS did not yet serve on a date are NaN."
            ),
            "source": (
                "Copernicus Atmosphere Data Store, cams-global-atmospheric-composition-forecasts"
            ),
            "source_url": SOURCE_URL,
            "institution": "European Centre for Medium-Range Weather Forecasts (CAMS)",
            "doi": "10.24381/04a0b097",
            "companion_store": "bkr/cams/cams_global_composition_extra.icechunk",
        }
