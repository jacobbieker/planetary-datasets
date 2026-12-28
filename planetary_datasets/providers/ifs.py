"""ECMWF IFS HRES operational analysis from the NSF NCAR GDEX archive (ds113.1).

One partition is one day. For each day the provider downloads

* the daily surface analysis file for every surface parameter, and
* the 00/06/12/18 UTC pressure-level analysis files for every upper-air parameter,

merges them into a single dataset and appends it along ``time``.

Two flavours of the archive are supported and differ only in the file suffix requested:

``nc``
    NetCDF files (``engine="h5netcdf"``). This is what the public
    ``bkr/ifs/hres_analysis.icechunk`` store on source.coop was built from.
``grb``
    GRIB files (``engine="cfgrib"``), which can additionally be regridded to a regular
    lat/lon grid with Metview before being read. The regridded output normally goes to a
    different bucket, so :class:`IFSAnalysisProvider` accepts ``bucket``/``region``
    overrides that are layered on top of :func:`~planetary_datasets.config.get_config`.

This replaces the standalone ``ifs.py``, ``ifs_anay.py`` and ``pb/ifs_analysis.py``
scripts.
"""

from __future__ import annotations

import dataclasses
import os
import pathlib
import re
from typing import Iterable, List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.dataset import (
    make_lat_lon_coords_consistent,
    rename_vars_by_long_name,
    sort_vertical_coords,
)
from planetary_datasets.common.download import cleanup_files, download_one
from planetary_datasets.common.store import ALIGNMENT_COORDS, STORE_READ_ERRORS
from planetary_datasets.config import Config

GDEX_BASE_URL = "https://data.gdex.ucar.edu/d113001"

#: Analysis hours available on the pressure-level archive.
ANALYSIS_HOURS = ("00", "06", "12", "18")

#: (GRIB parameter number, shortname) for the pressure-level analysis.
ATMOSPHERE_VAR_CODES: tuple[tuple[str, str], ...] = (
    ("129", "z"),
    ("130", "t"),
    ("131", "u"),
    ("132", "v"),
    ("133", "q"),
    ("135", "w"),
    ("157", "r"),
)

#: (GRIB parameter number, shortname) for the surface analysis.
SURFACE_VAR_CODES: tuple[tuple[str, str], ...] = (
    ("031", "ci"),
    ("032", "asn"),
    ("033", "rsn"),
    ("034", "sstk"),
    ("035", "istl1"),
    ("036", "istl2"),
    ("037", "istl3"),
    ("038", "istl4"),
    ("039", "swvl1"),
    ("040", "swvl2"),
    ("041", "swvl3"),
    ("042", "swvl4"),
    ("043", "slt"),
    ("066", "lailv"),
    ("067", "laihv"),
    ("074", "sdfor"),
    ("129", "z"),
    ("134", "sp"),
    ("136", "tcw"),
    ("137", "tcwv"),
    ("139", "stl1"),
    ("141", "sd"),
    ("148", "chnk"),
    ("151", "msl"),
    ("160", "sdor"),
    ("161", "isor"),
    ("162", "anor"),
    ("163", "slor"),
    ("164", "tcc"),
    ("165", "10u"),
    ("166", "10v"),
    ("167", "2t"),
    ("168", "2d"),
    ("170", "stl2"),
    ("173", "sr"),
    ("174", "al"),
    ("183", "stl3"),
    ("186", "lcc"),
    ("187", "mcc"),
    ("188", "hcc"),
    ("198", "src"),
    ("206", "tco3"),
    ("234", "lsrh"),
    ("235", "skt"),
    ("236", "stl4"),
    ("238", "tsn"),
    ("246", "100u"),
    ("247", "100v"),
)

#: Variables kept at full precision: float16 cannot represent their range or the small
#: relative differences that matter for them.
KEEP_FLOAT32_VARS = frozenset(
    {
        "specific_humidity",
        "geopotential",
        "geopotential_sfc",
        "surface_pressure",
        "surface_pressure_sfc",
        "mean_sea_level_pressure",
        "mean_sea_level_pressure_sfc",
        "ozone_mass_mixing_ratio",
    }
)

#: Time-invariant fields. They are dropped rather than stored once per timestep.
STATIC_VARS = frozenset(
    {
        "low_vegetation_cover",
        "high_vegetation_cover",
        "type_of_low_vegetation",
        "type_of_high_vegetation",
        "soil_type",
        "standard_deviation_of_filtered_subgrid_orography",
        "geopotential_at_the_surface",
        "standard_deviation_of_orography",
        "anisotropy_of_sub-gridscale_orography",
        "angle_of_sub-gridscale_orography",
        "slope_of_sub-gridscale_orography",
        "land-sea_mask",
        "surface_roughness",
        "logarithm_of_surface_roughness_length_for_heat",
    }
)

#: Fields that are not worth the storage for the downstream forecasting use case.
DROP_VARS = frozenset(
    {
        "ozone_mass_mixing_ratio",
        "divergence",
        "vorticity_relative",
        "potential_vorticity",
        "charnock",
        "uv_visible_albedo_for_direct_radiation",
        "uv_visible_albedo_for_diffuse_radiation",
        "near_ir_albedo_for_direct_radiation",
        "near_ir_albedo_for_diffuse_radiation",
        "leaf_area_index,_high_vegetation",
        "leaf_area_index,_low_vegetation",
    }
)

#: Bookkeeping variables the NetCDF files carry that have no place in the store. Dropped
#: before the long-name rename, so these are the raw names.
_METADATA_VARS = ("utc_date", "quantization_info")

_SURFACE_MARKER = "ec.oper.an.sfc"
_ATMOSPHERE_MARKER = "ec.oper.an.pl"
#: ``...regn1280sc.2026010100.grb`` -> ``2026010100``. Works for regridded names too,
#: which have a ``.regrid_<grid>`` segment inserted before the suffix.
_ANALYSIS_STAMP = re.compile(r"(?<!\d)(\d{10})(?!\d)")


def surface_url(time: pd.Timestamp, var_code: str, var: str, suffix: str = "nc") -> str:
    """URL of the daily surface analysis file for one parameter."""
    # 100m winds live in GRIB table 228, everything else in table 128.
    table = "228" if var in ("100u", "100v") else "128"
    return (
        f"{GDEX_BASE_URL}/ec.oper.an.sfc/{time:%Y%m}/"
        f"ec.oper.an.sfc.{table}_{var_code}_{var}.regn1280sc.{time:%Y%m%d}.{suffix}"
    )


def atmosphere_url(
    time: pd.Timestamp, hour: str, var_code: str, var: str, suffix: str = "nc"
) -> str:
    """URL of the pressure-level analysis file for one parameter and analysis hour."""
    # Wind components are archived on the vector ("uv") reduced Gaussian grid.
    grid_type = "uv" if var in ("u", "v") else "sc"
    return (
        f"{GDEX_BASE_URL}/ec.oper.an.pl/{time:%Y%m}/"
        f"ec.oper.an.pl.128_{var_code}_{var}.regn1280{grid_type}.{time:%Y%m%d}{hour}.{suffix}"
    )


def regrid_grib(input_path: str | os.PathLike, grid: Iterable[float]) -> pathlib.Path:
    """Interpolate a GRIB file onto a regular lat/lon grid with Metview.

    Metview is imported lazily: it is a heavyweight optional dependency and only the
    regridded flavour of this dataset needs it.
    """
    import metview as mv

    grid = list(grid)
    input_path = pathlib.Path(input_path)
    output_path = _regridded_path(input_path, grid)
    if output_path.is_file() and output_path.stat().st_size > 0:
        return output_path
    mv.write(str(output_path), mv.regrid(data=mv.read(str(input_path)), grid=grid))
    return output_path


def _regridded_path(path: pathlib.Path, grid: Iterable[float]) -> pathlib.Path:
    # Every component of the grid goes into the name: an anisotropic target such as
    # [1.0, 0.5] must not collide with [1.0, 1.0] in the skip-if-present check.
    tag = "_".join(str(g) for g in grid)
    return path.with_name(f"{path.stem}.regrid_{tag}{path.suffix}")


def url_is_absent(url: str, timeout: float = 60.0) -> bool:
    """True when the archive answers 404 for ``url``.

    Used to tell "this day was never archived", which is a skip, from "the download
    failed", which is worth retrying. A HEAD that itself fails is reported as present so
    the caller treats the situation as an error rather than a gap.
    """
    try:
        return requests.head(url, allow_redirects=True, timeout=timeout).status_code == 404
    except requests.RequestException as exc:
        logger.debug(f"could not probe {url}: {exc}")
        return False


def _analysis_stamp(path: str | os.PathLike) -> str:
    """Return the ``YYYYMMDDHH`` stamp embedded in a pressure-level filename."""
    match = _ANALYSIS_STAMP.search(pathlib.Path(path).name)
    if match is None:
        raise ValueError(f"no analysis timestamp found in {path}")
    return match.group(1)


def _with_suffix(names: Iterable[str], suffix: str) -> set[str]:
    """The given names, plus their ``suffix``-ed spellings when a suffix is in use."""
    names = set(names)
    if not suffix:
        return names
    return names | {f"{name}{suffix}" for name in names}


#: Root attributes of ``bkr/ifs/hres_analysis*`` stores. The terms are the archive's own and
#: have not been verified, which the text says.
HRES_LICENCE = {
    "license": (
        "Source: ECMWF HRES analysis via NCAR RDA ds113.1; terms: see "
        "https://rda.ucar.edu/datasets/ds113.1 (unverified)"
    ),
    "attribution": "ECMWF operational analysis, distributed by NSF NCAR RDA ds113.1",
    "source": "https://rda.ucar.edu/datasets/ds113.1",
}


def check_level_order(
    ds: xr.Dataset, level_dim: str = "pressure_level", points: int = 64
) -> None:
    """Raise when geopotential does not fall with pressure along ``level_dim``.

    A pressure-level axis can arrive in either order and a descending slab appended under
    ascending labels is silent; geopotential must rise as pressure falls. Reads the first
    and last level at one time step and an evenly spaced sample of points, ignoring NaN,
    so the check costs a few kilobytes rather than two full levels.

    Args:
        ds: Dataset about to be written.
        level_dim: The pressure axis.
        points: How many grid points to sample.

    Raises:
        ValueError: The data runs the other way to the labels.
    """
    name = next((n for n in ("geopotential", "z") if n in ds.data_vars), None)
    if name is None:
        logger.warning("level-order check skipped: the dataset has no geopotential")
        return
    if level_dim not in ds[name].dims or ds[level_dim].size < 2:
        return
    labels = ds[level_dim].values
    ends = ds[name].isel({level_dim: [0, -1]})
    for dim in ends.dims:
        if dim not in (level_dim, "time"):
            step = max(ends.sizes[dim] // int(np.sqrt(points)), 1)
            ends = ends.isel({dim: slice(step // 2, None, step)})
    if "time" in ends.dims:
        ends = ends.isel(time=0)
    values = ends.transpose(level_dim, ...).values.reshape(2, -1)
    if np.isnan(values).all(axis=1).any():
        logger.warning(f"level-order check skipped: {name} is all NaN at an end level")
        return
    first, last = (float(v) for v in np.nanmean(values, axis=1))
    if (first > last) != bool(labels[0] < labels[-1]):
        raise ValueError(
            f"{name} at {level_dim}={labels[0]:g} is {first:.0f} and at {labels[-1]:g} is "
            f"{last:.0f}: the level axis is reversed against its labels"
        )


def to_float16_except(ds: xr.Dataset, keep: Iterable[str] = ()) -> xr.Dataset:
    """Downcast every data variable to float16 except the named ones.

    ``common.dataset.reduce_precision`` selects variables to downcast by substring hint;
    here the selection is an exclusion list, which that helper cannot express.
    """
    keep = set(keep)
    out = ds.copy()
    for var in out.data_vars:
        if str(var) in keep:
            continue
        out[var] = out[var].astype(np.float16)
    return out


def merge_surface_and_atmosphere(
    surface_ds: xr.Dataset,
    atmos_ds: xr.Dataset,
    surface_suffix: str = "",
    float16: bool = True,
    drop_unused: bool = True,
) -> xr.Dataset:
    """Merge the surface and pressure-level analyses into one store-ready dataset.

    With ``drop_unused`` False the fields in :data:`DROP_VARS` and :data:`STATIC_VARS` are
    kept, for a store that was created holding them.

    Variables are renamed from their GRIB shortname to a slugified ``long_name`` so the
    store is self-describing. Surface names get ``surface_suffix`` appended, which the
    GRIB flavour needs because cfgrib reports the same ``long_name`` for a field at the
    surface and on pressure levels.
    """
    surface_ds = surface_ds.drop_vars(_METADATA_VARS, errors="ignore")
    atmos_ds = atmos_ds.drop_vars(_METADATA_VARS, errors="ignore")

    surface_ds = rename_vars_by_long_name(surface_ds, suffix=surface_suffix)
    atmos_ds = rename_vars_by_long_name(atmos_ds)

    # The surface archive is hourly and the pressure-level archive 6-hourly, so the time
    # axes genuinely differ; an outer join is what keeps both.
    ds = xr.merge([surface_ds, atmos_ds], join="outer", compat="no_conflicts")

    # The drop and keep lists name variables as they appear without a surface suffix, so
    # the suffixed spellings have to be generated too or they slip through.
    if drop_unused:
        ds = ds.drop_vars(_with_suffix(DROP_VARS | STATIC_VARS, surface_suffix), errors="ignore")

    if float16:
        ds = to_float16_except(ds, keep=_with_suffix(KEEP_FLOAT32_VARS, surface_suffix))

    ds = make_lat_lon_coords_consistent(ds)
    ds = sort_vertical_coords(ds)
    ds = sort_vertical_coords(ds, level_name="isobaricInhPa")

    # cfgrib presents a native reduced Gaussian field as a 1-D ``values`` dimension with
    # latitude and longitude as non-dimension coordinates, so chunk only what is a dim.
    chunks = {
        dim: (1 if dim == "time" else -1)
        for dim in ("time", "level", "isobaricInhPa", "latitude", "longitude", "values")
        if dim in ds.dims
    }
    return ds.chunk(chunks)


class IFSAnalysisProvider(BaseProvider):
    """ECMWF IFS HRES operational analysis, one day per partition."""

    name = "ifs_analysis"
    append_dim = "time"
    store_prefix = "bkr/ifs/hres_analysis.icechunk"

    #: A day of N1280 analysis is far larger than memory, but it is dask-backed and
    #: written chunk by chunk, so the whole-dataset size check does not apply.
    guard_memory = False

    #: Drop the fields in DROP_VARS and STATIC_VARS before writing. False for the regridded
    #: stores, which were created holding all 48 surface fields.
    drop_unused = True

    #: The store is kept in time order, so an append of a day before the last stored one is
    #: refused (logged at error level, and the Dagster asset then fails). A hole in the dense
    #: grid is filled by ``write_dense_region`` into its existing slot, which does not go
    #: through this path.
    require_monotonic = True
    licence = HRES_LICENCE
    alignment_coords = (*ALIGNMENT_COORDS, "pressure_level")

    def __init__(
        self,
        config: Config | None = None,
        *,
        store_prefix: str | None = None,
        suffix: str = "nc",
        grid: Iterable[float] | None = None,
        surface_suffix: str | None = None,
        float16: bool = True,
        bucket: str | None = None,
        region: str | None = None,
        hours: Iterable[str] = ANALYSIS_HOURS,
    ):
        """Configure which flavour of the archive this instance reads and where it writes.

        Args:
            config: Override configuration. Defaults to the process-wide config.
            store_prefix: Store location relative to the bucket. Defaults to the class
                attribute.
            suffix: ``nc`` or ``grb``; selects the archive flavour and the reader.
            grid: Target ``[dlat, dlon]`` for Metview regridding. GRIB only; ``None``
                keeps the native reduced Gaussian grid.
            surface_suffix: Appended to surface variable names. Defaults to ``_sfc`` for
                GRIB, where surface and pressure-level long names collide, and to ``""``
                for NetCDF, whose long names already distinguish them.
            float16: Downcast variables outside :data:`KEEP_FLOAT32_VARS`.
            bucket: Alternate S3 bucket for this store, layered over the configured one.
            region: Alternate S3 region, used with ``bucket``.
            hours: Analysis hours to fetch from the pressure-level archive.
        """
        super().__init__(config=config)
        if suffix not in ("nc", "grb"):
            raise ValueError(f"suffix must be 'nc' or 'grb', got {suffix!r}")
        if grid is not None and suffix != "grb":
            raise ValueError("regridding is only supported for the 'grb' flavour")
        if store_prefix is not None:
            self.store_prefix = store_prefix
        self.suffix = suffix
        self.grid = list(grid) if grid is not None else None
        self.surface_suffix = surface_suffix if surface_suffix is not None else (
            "_sfc" if suffix == "grb" else ""
        )
        self.float16 = float16
        self.hours = tuple(hours)
        self._bucket = bucket
        self._region = region

    @property
    def config(self) -> Config:
        """Configuration, with the per-provider bucket/region override applied."""
        cfg = super().config
        if self._bucket is None and self._region is None:
            return cfg
        return dataclasses.replace(
            cfg,
            bucket=self._bucket or cfg.bucket,
            region=self._region or cfg.region,
        )

    @property
    def engine(self) -> str:
        """The xarray backend that reads this flavour's files."""
        return "h5netcdf" if self.suffix == "nc" else "cfgrib"

    def urls(self, it: pd.Timestamp) -> list[str]:
        """Every source URL needed for one day, surface first then pressure levels."""
        urls = [
            surface_url(it, code, var, suffix=self.suffix) for code, var in SURFACE_VAR_CODES
        ]
        for hour in self.hours:
            urls.extend(
                atmosphere_url(it, hour, code, var, suffix=self.suffix)
                for code, var in ATMOSPHERE_VAR_CODES
            )
        return urls

    def fetch(
        self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs
    ) -> List[str]:
        """Download (and optionally regrid) a day of analysis files.

        Returns an empty list when the archive genuinely does not hold a file for this
        day: a partial day would be written as a timestep that can never be completed,
        since the store is append-only. A download that fails for any other reason raises
        instead of quietly yielding nothing, so the caller retries rather than recording
        the partition as done.
        """
        temp_dir = pathlib.Path(temp_dir or self.config.scratch_dir) / f"{it:%Y%m%d}_hres"
        temp_dir.mkdir(parents=True, exist_ok=True)

        paths: list[str] = []
        for url in self.urls(it):
            dest = temp_dir / url.rsplit("/", 1)[-1]
            if self.grid is not None:
                regridded = _regridded_path(dest, self.grid)
                if regridded.is_file() and regridded.stat().st_size > 0:
                    paths.append(str(regridded))
                    continue
            downloaded = download_one(url, dest)
            if downloaded is None:
                if url_is_absent(url):
                    logger.warning(
                        f"{self.name}: {url} is not in the archive, skipping {it:%Y-%m-%d}"
                    )
                    return []
                raise RuntimeError(f"{self.name}: failed to download {url} for {it:%Y-%m-%d}")
            if self.grid is not None:
                regridded = regrid_grib(downloaded, self.grid)
                # The native file can be several GB; a whole day of them plus their
                # regridded copies does not need to sit in scratch at once.
                if regridded != downloaded:
                    cleanup_files(downloaded)
                downloaded = regridded
            paths.append(str(downloaded))
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Merge a day's downloaded files into one dataset, ready to append."""
        surface_files = [f for f in input_files if _SURFACE_MARKER in pathlib.Path(f).name]
        atmosphere_files = [f for f in input_files if _ATMOSPHERE_MARKER in pathlib.Path(f).name]
        if not surface_files or not atmosphere_files:
            raise ValueError(
                f"{self.name}: expected both surface and pressure-level files for {it}, "
                f"got {len(surface_files)} and {len(atmosphere_files)}"
            )

        surface_ds = xr.open_mfdataset(
            surface_files, engine=self.engine, compat="override", chunks={}
        )
        atmos_ds = self._open_atmosphere(atmosphere_files)
        return merge_surface_and_atmosphere(
            surface_ds,
            atmos_ds,
            surface_suffix=self.surface_suffix,
            float16=self.float16,
            drop_unused=self.drop_unused,
        )

    def prepare_for_write(self, processed: xr.Dataset) -> xr.Dataset:
        """Put each grid axis in the order the store already holds it.

        ``bkr/ifs/hres_analysis.icechunk`` was built by the original scripts, which shifted
        longitude onto -180..180 without sorting it and kept the archive's ascending
        pressure levels, so the store runs 0..180 then -180..0 in longitude and 1..1000 hPa
        in level. :func:`make_lat_lon_coords_consistent` and :func:`sort_vertical_coords`
        now sort both the other way, and the alignment guard refused every day from
        2026-09-22 on. An axis holding the same values in another order is permuted to the
        stored one; a store created in the sorted order is left alone.
        """
        processed = super().prepare_for_write(processed)
        try:
            stored = xr.open_zarr(
                self.get_icechunk_repo().readonly_session("main").store, consolidated=False
            )
        except STORE_READ_ERRORS:
            return processed
        for axis in self.alignment_coords:
            if axis not in stored.dims or axis not in processed.dims:
                continue
            want = stored[axis].values
            have = processed[axis].values
            if want.shape != have.shape or np.array_equal(want, have):
                continue
            order = np.argsort(have)
            positions = order[np.searchsorted(have, want, sorter=order).clip(0, len(have) - 1)]
            if not np.array_equal(have[positions], want):
                raise ValueError(
                    f"{self.store_path}: {axis} differs from the store's in values, not just "
                    f"order; refusing to write it under the stored labels"
                )
            processed = processed.isel({axis: positions})
            if processed.chunks:
                processed = processed.chunk({axis: -1})
        for level_dim in ("pressure_level", "isobaricInhPa", "level"):
            if level_dim in processed.dims:
                check_level_order(processed, level_dim)
        return processed

    def _open_atmosphere(self, atmosphere_files: List[str]) -> xr.Dataset:
        """Open the pressure-level files, merging per analysis hour then concatenating.

        ``open_mfdataset(combine="by_coords")`` cannot be used: cfgrib does not always
        expose a dimension coordinate xarray can order the files by, so the files are
        grouped explicitly by the timestamp in their name.
        """
        by_hour: dict[str, list[str]] = {}
        for path in atmosphere_files:
            by_hour.setdefault(_analysis_stamp(path), []).append(path)

        hour_datasets = []
        for stamp in sorted(by_hour):
            dsets = [
                xr.open_dataset(path, engine=self.engine, chunks={}) for path in by_hour[stamp]
            ]
            hour_datasets.append(xr.merge(dsets, compat="override"))
        if len(hour_datasets) == 1:
            return hour_datasets[0]
        return xr.concat(hour_datasets, dim="time")


class IFSRegriddedAnalysisProvider(IFSAnalysisProvider):
    """IFS HRES analysis interpolated to a regular lat/lon grid.

    The regridded stores sit beside the native one on source.coop (``bkr/ifs/``), in the
    configured bucket; ``bucket``/``region`` redirect a run elsewhere.
    """

    name = "ifs_analysis_regrid"
    store_prefix = ""
    drop_unused = False

    #: Store of each supported grid spacing, in degrees.
    STORES = {
        1.0: "bkr/ifs/hres_analysis_1deg.icechunk",
        0.25: "bkr/ifs/hres_analysis_025deg.icechunk",
    }

    def __init__(
        self,
        config: Config | None = None,
        *,
        grid: Iterable[float] = (1.0, 1.0),
        bucket: str | None = None,
        region: str | None = None,
        **kwargs,
    ):
        """Default to GRIB input, writing to the store that matches ``grid``.

        The regridded stores on Source Coop hold float32, so float16 is refused: an append
        cannot change an array's dtype. The store follows the grid spacing, so a 0.25
        degree run cannot land in the 1 degree store; ``store_prefix`` overrides it.

        Raises:
            ValueError: ``float16`` is requested, or the grid has no store and no
                ``store_prefix`` is given.
        """
        if kwargs.pop("float16", False):
            raise ValueError("the regridded stores are float32; float16 would be refused")
        grid = list(grid)
        if kwargs.get("store_prefix") is None:
            if len(set(grid)) != 1 or grid[0] not in self.STORES:
                raise ValueError(f"no store for grid {grid}; pass store_prefix")
            kwargs["store_prefix"] = self.STORES[grid[0]]
        super().__init__(
            config,
            suffix=kwargs.pop("suffix", "grb"),
            grid=grid,
            bucket=bucket,
            region=region,
            float16=False,
            **kwargs,
        )

    def preflight(self, processed: xr.Dataset | None = None) -> list[str]:
        """What would stop an append to the store, without writing; empty when it fits.

        Every stored variable must be float32. Given ``processed``, a day's dataset as
        :meth:`process` returns it, its variable names (after the store's naming tables) and
        the dtype of each are compared with the store's. Without it only the number of
        variables is compared, against the provider's code tables. Meant to be run on the
        backfill host before the first append, since a mismatch is refused at write time.
        """
        repo = self.get_icechunk_repo()
        stored = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
        problems = [
            f"{name} is {var.dtype}, not float32"
            for name, var in stored.data_vars.items()
            if var.dtype != np.float32
        ]
        if processed is None:
            expected = len(SURFACE_VAR_CODES) + len(ATMOSPHERE_VAR_CODES)
            if len(stored.data_vars) != expected:
                problems.append(
                    f"store has {len(stored.data_vars)} variables, provider writes {expected}"
                )
            return problems
        named = self.prepare_names(processed, repo)
        missing = sorted(set(stored.data_vars) - set(named.data_vars))
        extra = sorted(set(named.data_vars) - set(stored.data_vars))
        if missing:
            problems.append(f"in the store but not in the data: {missing[:6]}")
        if extra:
            problems.append(f"in the data but not in the store: {extra[:6]}")
        for name in sorted(set(stored.data_vars) & set(named.data_vars)):
            if named[name].dtype != stored[name].dtype:
                problems.append(f"{name}: data is {named[name].dtype}, store {stored[name].dtype}")
        return problems
