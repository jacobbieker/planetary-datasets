"""CERES SYN1deg daily fluxes and Terra SSF footprints (Edition 4), from ASDC.

CERES measures reflected shortwave and emitted longwave radiation at the top of the
atmosphere; ASDC serves the products as HDF4 files, copied here (HDF4 cannot be read by
range). Each UTC day is a partition::

    bkr/polar/ceres_syn1deg_day.icechunk        SYN1deg-Day, Terra+Aqua+NOAA-20, Edition 4B
    bkr/polar/ceres_ssf_terra_fm1.icechunk      SSF, Terra FM1 with MODIS, Edition 4A

SYN1deg-Day is a 1 degree grid (``time``, ``latitude`` 89.5 to -89.5, ``longitude`` -179.5
to 179.5) of every published field: observed and computed fluxes (TOA, surface, adjusted),
cloud properties by ``cloud_layer`` (5), fluxes by ``level`` (6) and spectral band
(``sw_band`` 4, ``lw_band`` 5), UV, PAR, entropy and counts. Fill (3.4e38) is NaN.

SSF is the footprint product (about 100 000 CERES footprints an hour, 20 km at nadir), kept
as a flat table: ``time`` (UTC) with latitude, longitude, viewing geometry, filtered and
unfiltered radiances, TOA and surface fluxes, surface type, and the MODIS cloud and aerosol
properties of the footprint (two cloud layers, ``layer``). Names are the published ones in
snake case. Fill is NaN for floats; integer flags keep theirs.

Needs ``pyhdf`` (extra ``calipso``) and an Earthdata login (``EARTHDATA_USERNAME`` /
``EARTHDATA_PASSWORD`` or ``~/.netrc``).

Source: https://ceres.larc.nasa.gov (doi:10.5067/Terra-Aqua-NOAA20/CERES/SYN1degDay_L3.004B,
doi:10.5067/TERRA/CERES/SSF_Terra-FM1_L2.004A)
"""

from __future__ import annotations

import argparse
import pathlib
import re
from concurrent.futures import ThreadPoolExecutor
from typing import Any, List, Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.earthdata import granules
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    naive_utc,
)
from planetary_datasets.providers.polar.calipso import download_file, hdf4_reader

DOWNLOADS = 4
#: Unix time of Julian day 0 offset: JD 2440587.5 is 1970-01-01T00:00.
JD_UNIX = 2440587.5
LICENSE = (
    "NASA EOSDIS open data: data use and citation guidance at "
    "https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance "
    "(CMR: FreeAndOpenData); cite the CERES Science Team and ASDC"
)
#: Leading dimension of a 3-D SYN1deg field, by the start of its name.
SYN_LEADING = (
    ("cloud_layer", ("obs_cld", "init_cld", "adj_cld")),
    ("sw_band", ("adj_all_toa_spec_sw", "adj_all_sfc_spec_sw")),
    ("lw_band", ("adj_all_toa_spec_lw", "adj_all_sfc_spec_lw")),
)
SYN_AXES = ("latitude", "longitude", "cloud_layer", "level", "sw_band", "lw_band")
SSF_PROFILE = {
    "Time of observation": "time_jd",
    "Colatitude of CERES FOV at surface": "colatitude",
    "Longitude of CERES FOV at surface": "longitude",
    "CERES viewing zenith at surface": "viewing_zenith",
    "CERES solar zenith at surface": "solar_zenith",
    "CERES relative azimuth at surface": "relative_azimuth",
    "Altitude of surface above sea level": "surface_altitude",
    "Surface type index": "surface_type_index",
    "Surface type percent coverage": "surface_type_percent",
    "CERES SW ADM type for inversion process": "sw_adm_type",
    "CERES LW ADM type for inversion process": "lw_adm_type",
    "Cloud Classification": "cloud_classification",
    "CERES TOT filtered radiance - upwards": "tot_filtered_radiance",
    "CERES SW filtered radiance - upwards": "sw_filtered_radiance",
    "CERES WN filtered radiance - upwards": "wn_filtered_radiance",
    "Radiance and Mode flags": "radiance_mode_flags",
    "CERES SW radiance - upwards": "sw_radiance",
    "CERES LW radiance - upwards": "lw_radiance",
    "CERES WN radiance - upwards": "wn_radiance",
    "CERES SW TOA flux - upwards": "sw_toa_flux_up",
    "TOA Incoming Solar Radiation": "toa_incoming_solar",
    "CERES LW TOA flux - upwards": "lw_toa_flux_up",
    "CERES WN TOA flux - upwards": "wn_toa_flux_up",
    "CERES downward SW surface flux - Model B": "sw_sfc_flux_down_model_b",
    "CERES downward SW surface flux - Model B, clearsky": "sw_sfc_flux_down_model_b_clear",
    "CERES downward LW surface flux - Model B": "lw_sfc_flux_down_model_b",
    "CERES downward LW surface flux - Model B, clearsky": "lw_sfc_flux_down_model_b_clear",
    "CERES net SW surface flux - Model B": "sw_sfc_flux_net_model_b",
    "CERES net LW surface flux - Model B": "lw_sfc_flux_net_model_b",
    "CERES broadband surface albedo": "surface_albedo",
    "CERES LW surface emissivity": "lw_surface_emissivity",
    "Imager percent coverage": "imager_percent_coverage",
    "Surface wind - U-vector": "surface_wind_u",
    "Surface wind - V-vector": "surface_wind_v",
    "Surface skin temperature": "skin_temperature",
    "Surface pressure": "surface_pressure",
    "Precipitable water": "precipitable_water",
    "Clear area percent coverage at subpixel resolution": "clear_percent",
    "Total aerosol A optical depth - visible": "aerosol_optical_depth_visible",
    "Clear/layer/overlap percent coverages": "clear_layer_overlap_percent",
}
SSF_LAYER = {
    "Mean visible optical depth for cloud layer": "cloud_optical_depth",
    "Mean cloud infrared emissivity for cloud layer": "cloud_ir_emissivity",
    "Mean liquid water path for cloud layer (3.7)": "cloud_liquid_water_path",
    "Mean ice water path for cloud layer (3.7)": "cloud_ice_water_path",
    "Mean cloud top pressure for cloud layer": "cloud_top_pressure",
    "Mean cloud top temperature for cloud layer": "cloud_top_temperature",
    "Mean cloud top height for cloud layer": "cloud_top_height",
    "Mean cloud effective pressure for cloud layer": "cloud_effective_pressure",
    "Mean cloud effective temperature for cloud layer": "cloud_effective_temperature",
    "Mean cloud effective height for cloud layer": "cloud_effective_height",
    "Mean cloud base pressure for cloud layer": "cloud_base_pressure",
    "Mean water particle radius for cloud layer (3.7)": "cloud_water_radius",
    "Mean ice particle effective radius for cloud layer (3.7)": "cloud_ice_radius",
    "Mean cloud particle phase for cloud layer (3.7)": "cloud_phase",
}
SSF_DIMS = {
    "surface_type_index": "surface_type",
    "surface_type_percent": "surface_type",
    "clear_layer_overlap_percent": "coverage",
}


def asdc_link(entry: dict[str, Any]) -> str:
    """The data link of a CMR entry (ASDC files may carry no extension)."""
    for link in entry.get("links", []):
        href = link.get("href", "")
        if (
            href.startswith("http")
            and "-protected/" in href
            and not href.endswith((".xml", ".json", ".met", ".pdf"))
            and "/s3credentials" not in href
        ):
            return href
    raise ValueError(f"{entry.get('title')}: no protected-bucket data link")


def read_sds(sd, name: str) -> np.ndarray:
    """One SDS as an array, float fills (3.4e38 and 1.8e308) as NaN."""
    values = sd.select(name).get()
    if values.dtype.kind == "f":
        values = np.where(np.abs(values) > 1e30, np.nan, values)
    return values


def leading_dim(name: str, size: int) -> str:
    """The name of the first dimension of a 3-D SYN1deg field."""
    for dim, prefixes in SYN_LEADING:
        if name.startswith(prefixes):
            return dim
    if size != 6:
        raise ValueError(f"{name}: unexpected leading size {size}")
    return "level"


def read_syn1deg(path: pathlib.Path, day: np.datetime64) -> xr.Dataset:
    """A SYN1deg-Day file as one ``time`` step."""
    sd = hdf4_reader(path)
    data = {}
    for name in sd.datasets():
        if name in SYN_AXES:
            continue
        values = read_sds(sd, name)
        if values.ndim == 2:
            data[name] = (("latitude", "longitude"), values)
        elif values.ndim == 3:
            data[name] = ((leading_dim(name, values.shape[0]), "latitude", "longitude"), values)
    coords = {
        "latitude": read_sds(sd, "latitude"),
        "longitude": read_sds(sd, "longitude"),
        "cloud_layer": read_sds(sd, "cloud_layer"),
        "level": read_sds(sd, "level"),
        "sw_band": read_sds(sd, "sw_band"),
        "lw_band": read_sds(sd, "lw_band"),
    }
    ds = xr.Dataset(data, coords=coords)
    return ds.expand_dims(time=[np.datetime64(day, "ns")])


def read_ssf(path: pathlib.Path) -> xr.Dataset:
    """An hour of SSF footprints: selected fields, two cloud layers."""
    sd = hdf4_reader(path)
    data = {}
    for published, name in SSF_PROFILE.items():
        values = read_sds(sd, published)
        dims = ("time",) if values.ndim == 1 else ("time", SSF_DIMS[name])
        data[name] = (dims, values)
    for prefix, name in SSF_LAYER.items():
        data[name] = (("time", "layer"), read_sds(sd, prefix))
    ds = xr.Dataset(data)
    jd = ds["time_jd"].values
    unix = np.round((jd - JD_UNIX) * 86400e9).astype("int64").astype("datetime64[ns]")
    ds = ds.drop_vars("time_jd").assign_coords(time=("time", unix))
    ds["latitude"] = ("time", (90.0 - ds["colatitude"]).values.astype("float32"))
    ds["longitude"] = (
        "time",
        np.where(ds["longitude"] > 180, ds["longitude"] - 360, ds["longitude"]),
    )
    return ds.drop_vars("colatitude")


class CeresSyn1degDayProvider(BaseProvider):
    """A UTC day of the CERES SYN1deg-Day grid."""

    name = "ceres_syn1deg_day"
    append_dim = "time"
    store_prefix = "bkr/polar/ceres_syn1deg_day.icechunk"
    short_name = "CER_SYN1deg-Day_Terra-Aqua-NOAA20"
    version = "Edition4B"
    doi = "10.5067/Terra-Aqua-NOAA20/CERES/SYN1degDay_L3.004B"
    start = "2000-03-01"
    alignment_coords = ("latitude", "longitude")

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the day's file; ``[]`` when ASDC lists none."""
        day = naive_utc(it).normalize()
        entries = list(granules(self.short_name, self.version, day, day + pd.Timedelta(1, "D")))
        if not entries:
            return []
        return [str(download_file(asdc_link(entries[0]), pathlib.Path(temp_dir), self.config))]

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The file as one ``time`` step, chunked by plane."""
        day = naive_utc(it).normalize().to_datetime64()
        ds = read_syn1deg(pathlib.Path(input_files[0]), day)
        ds.attrs.update(
            title=self.short_name,
            source="NASA CERES SYN1deg Edition 4B, ASDC",
            source_url="https://ceres.larc.nasa.gov",
            doi=self.doi,
            license=LICENSE,
        )
        return ds.chunk({"time": 1})


class CeresSsfProvider(PointObservationProvider):
    """A UTC day of CERES SSF footprints from Terra FM1."""

    name = "ceres_ssf_terra_fm1"
    append_dim = "time"
    store_prefix = "bkr/polar/ceres_ssf_terra_fm1.icechunk"
    partition_freq = "D"
    clevel = 3
    short_name = "CER_SSF_Terra-FM1-MODIS"
    version = "Edition4A"
    doi = "10.5067/TERRA/CERES/SSF_Terra-FM1_L2.004A"
    start = "2000-03-01"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the day's hourly files; ``[]`` when none are listed."""
        day = naive_utc(it).normalize()
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir(self.name)
        links = [
            asdc_link(e)
            for e in granules(self.short_name, self.version, day, day + pd.Timedelta(1, "D"))
        ]
        with ThreadPoolExecutor(max(1, min(DOWNLOADS, len(links)))) as pool:
            return [
                str(p) for p in pool.map(lambda u: download_file(u, directory, self.config), links)
            ]

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The day's footprints, clipped to the day."""
        start, end = self.partition_bounds(it)
        hours = []
        for path in input_files:
            ds = read_ssf(pathlib.Path(path))
            t = ds["time"].values
            keep = (t >= np.datetime64(start, "ns")) & (t < np.datetime64(end, "ns"))
            hours.append(ds if keep.all() else ds.isel(time=np.flatnonzero(keep)))
        ds = xr.concat(hours, dim="time")
        times = ds["time"].values
        if times.size > 1 and not (times[1:] > times[:-1]).all():
            order = np.argsort(times, kind="stable")
            ds = ds.isel(time=order)
        ds.attrs.update(
            title=self.short_name,
            source="NASA CERES SSF Terra FM1 Edition 4A, ASDC",
            source_url="https://ceres.larc.nasa.gov",
            doi=self.doi,
            license=LICENSE,
        )
        return ds.chunk({"time": min(20_000, max(1, ds.sizes["time"]))})


def main(argv: Sequence[str] | None = None) -> None:
    """Ingest the days ``--start`` to ``--end`` (inclusive) of ``--product`` (syn1deg or ssf)."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--product", choices=("syn1deg", "ssf"), default="syn1deg")
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = CeresSyn1degDayProvider() if args.product == "syn1deg" else CeresSsfProvider()
    for day in pd.date_range(args.start, args.end, freq="D"):
        provider.run_partition(day)


if __name__ == "__main__":
    main()
