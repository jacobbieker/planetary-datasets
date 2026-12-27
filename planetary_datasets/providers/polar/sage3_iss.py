"""SAGE III on the ISS (v6.0): solar and lunar occultation species profiles, from ASDC.

The Stratospheric Aerosol and Gas Experiment III on the International Space Station (2017-06 on)
measures sunlight and moonlight through the limb at sunrise and sunset, about 15 solar events a day.
Each event is a vertical profile on 200 altitudes (0.5 km bins) of aerosol extinction at nine
wavelengths (384-1543 nm), ozone (three retrievals), water vapour, nitrogen dioxide (and, in the
lunar product, nitrate radical), with temperature and pressure from MERRA-2, the aerosol particle
size distribution moments and the stratospheric aerosol optical depth. Two stores, one UTC month
per partition::

    bkr/obs/sage3_iss_solar.icechunk    g3bsmnc v006, monthly solar event species profiles
    bkr/obs/sage3_iss_lunar.icechunk    g3blmnc v006, monthly lunar event species profiles

A flat event table on ``time`` (UTC, ascending) with the file's every variable under its own
name: per event the location (``latitude``, ``longitude``), ``event_id``, event type and
instrument and processing flags; per ground-track altitude (``ground_track_altitude``, 11 levels)
the ray's time, position and direction and the spacecraft's; per ``altitude`` (km) the species
(``o3``, ``h2o``, ``no2``, ``aerosol_extinction`` on ``nominal_aerosol_wavelength``) with their
``*_uncertainty``, ``temperature``, ``pressure``, ``geopotential_altitude`` and the aerosol size
moments (``*_p5``, ``*_median``, ``*_p95``, ``*_mad``). Float fill (3.4028235e+38) is NaN; integer
fill is 2147483647 as in the product (its flags use it too); the product's ``flag`` variables say
which levels to trust (``derived_aerosol_flag``, ``disturbance``, ``interpolated_data``). Units and
descriptions of the variables are kept as attributes.

An event that crosses midnight at a month's end sits in the earlier month's file, so a month
takes its events from its own file and the previous one, clipped to the month.

The monthly auxiliary aerosol product (g3baer) holds the same retrievals' aerosol columns again and
is not copied. Copied, not referenced: a month is 25 to 35 MB.
Needs an Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``).

Licence: NASA EOSDIS open data (https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance),
ASDC SAGE III/ISS data are open without restriction. Cite: NASA/LARC/SD/ASDC, SAGE III/ISS L2
Solar Event Species Profiles (NetCDF) V006, doi:10.5067/ISS/SAGEIII/SOLAR_NetCDF4_L2-V6.0 (lunar:
doi:10.5067/ISS/SAGEIII/LUNAR_NetCDF4_L2-V6.0); Damadeo et al., SAGE III/ISS v5.x/6.0 algorithm
papers cited in the file attributes.

Source: https://sage.nasa.gov/missions/sage-iii-iss/, https://asdc.larc.nasa.gov/project/SAGE%20III-ISS
"""

from __future__ import annotations

import argparse
import pathlib
from typing import Any, List, Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.earthdata import EarthdataHttpStore, download_object, granules
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    widen_string_vars,
)

#: The product's float fill (float32 maximum), masked even where a variable has no ``_FillValue``.
FLOAT_FILL = 3.4e38
HOST = "https://data.asdc.earthdata.nasa.gov"
LICENSE = (
    "NASA EOSDIS open data: data use and citation guidance at "
    "https://www.earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance "
    "(CMR: FreeAndOpenData; ASDC SAGE III/ISS data are open); cite the product DOI"
)
FLOAT_FILL = np.float32(3.4028235e38)


def epoch_of(units: str) -> np.datetime64:
    """The origin of a ``seconds since <ISO time>`` unit string as UTC ``datetime64[ns]``."""
    return np.datetime64(pd.Timestamp(units.split("since", 1)[1].strip()).isoformat(), "ns")


def decode_variable(var: xr.Variable) -> tuple[np.ndarray, dict[str, Any]]:
    """A file variable's values (times as UTC, float fill as NaN, strings as ``str``) and attributes."""
    values = var.values
    fill = var.attrs.get("_FillValue")
    attrs = {k: v for k, v in var.attrs.items() if k in ("description", "unit", "units")}
    if "unit" in attrs:
        attrs["units"] = attrs.pop("unit")
    if "since" in str(var.attrs.get("units", "")):
        seconds = values.astype("int64")
        times = epoch_of(var.attrs["units"]) + seconds * np.timedelta64(1, "s")
        if fill is not None:
            times = np.where(seconds == fill, np.datetime64("NaT"), times)
        return times.astype("datetime64[ns]"), {"description": attrs.get("description", "")}
    if values.dtype.kind == "f":
        missing = np.abs(values) >= FLOAT_FILL
        for code in (fill, var.attrs.get("missing_value")):
            if code is not None:
                missing |= values == code
        values = np.where(missing, np.nan, values).astype(values.dtype)
    elif values.dtype.kind in ("O", "U", "S"):
        values = values.astype(str)
    return values, attrs


def read_month(path: pathlib.Path) -> xr.Dataset:
    """A monthly event file as a ``time`` table, ascending."""
    data: dict[str, Any] = {}
    with xr.open_dataset(path, decode_times=False, mask_and_scale=False) as raw:
        for name, var in raw.variables.items():
            values, attrs = decode_variable(var)
            if name == "datetime":
                data["time"] = ("time", values, attrs)
                continue
            dims = tuple("time" if d == "datetime" else d for d in var.dims)
            data[name] = (dims, values, attrs)
        file_attrs = {k: str(v) for k, v in raw.attrs.items()}
    coords = {"time": data.pop("time")}
    for name in ("altitude", "ground_track_altitude", "nominal_aerosol_wavelength"):
        if name in data:
            coords[name] = data.pop(name)
    ds = xr.Dataset(data, coords=coords)
    ds = ds.isel(time=np.argsort(ds["time"].values, kind="stable"))
    ds.attrs.update(file_attrs)
    return ds


class Sage3IssProvider(PointObservationProvider):
    """A UTC month of SAGE III/ISS events of one type."""

    append_dim = "time"
    partition_freq = "MS"
    clevel = 3
    start = "2017-06-01"
    short_name: str
    version = "6"
    doi: str
    title: str

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the month's file and the previous month's; ``[]`` when ASDC lists none."""
        start, end = self.partition_bounds(it)
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir(self.name)
        entries = list(granules(self.short_name, self.version, start - pd.Timedelta(35, "D"), end))
        own = [e for e in entries if f"_{start:%Y%m}.nc" in e["title"]]
        if not own:
            return []
        prior = [e for e in entries if f"_{start - pd.DateOffset(months=1):%Y%m}.nc" in e["title"]]
        store = EarthdataHttpStore(HOST, self.config)
        out = []
        for entry in prior + own:
            link = next(
                link["href"]
                for link in entry["links"]
                if link.get("href", "").startswith(f"{HOST}/") and link["href"].endswith(".nc")
            )
            key = link[len(HOST) + 1 :]
            dest = download_object(store, key, directory)
            out.append(str(dest))
        return out

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The month's events from its file and the previous one, clipped to the month."""
        start, end = self.partition_bounds(it)
        parts = [read_month(pathlib.Path(p)) for p in input_files]
        ds = xr.concat(parts, dim="time", data_vars="all", join="exact") if len(parts) > 1 else parts[0]
        ds = ds.isel(time=np.argsort(ds["time"].values, kind="stable"))
        t = ds["time"].values
        keep = (t >= np.datetime64(start, "ns")) & (t < np.datetime64(end, "ns"))
        ds = ds if keep.all() else ds.isel(time=np.flatnonzero(keep))
        _, unique = np.unique(ds["event_id"].values, return_index=True)
        ds = ds.isel(time=np.sort(unique)) if unique.size < ds.sizes["time"] else ds
        ds = widen_string_vars(ds)
        ds.attrs = {
            "title": self.title,
            "source": f"NASA SAGE III/ISS {self.short_name} v006, ASDC",
            "source_url": "https://asdc.larc.nasa.gov/project/SAGE%20III-ISS",
            "doi": self.doi,
            "license": LICENSE,
        }
        return ds.chunk({"time": max(1, ds.sizes["time"])})


class Sage3IssSolarProvider(Sage3IssProvider):
    """Solar occultation events."""

    name = "sage3_iss_solar"
    store_prefix = "bkr/obs/sage3_iss_solar.icechunk"
    short_name = "g3bsmnc"
    doi = "10.5067/ISS/SAGEIII/SOLAR_NetCDF4_L2-V6.0"
    title = "SAGE III/ISS L2 Monthly Solar Event Species Profiles (NetCDF) V006"


class Sage3IssLunarProvider(Sage3IssProvider):
    """Lunar occultation events."""

    name = "sage3_iss_lunar"
    store_prefix = "bkr/obs/sage3_iss_lunar.icechunk"
    short_name = "g3blmnc"
    doi = "10.5067/ISS/SAGEIII/LUNAR_NetCDF4_L2-V6.0"
    title = "SAGE III/ISS L2 Monthly Lunar Event Species Profiles (NetCDF) V006"


def main(argv: Sequence[str] | None = None) -> None:
    """Ingest ``--event`` (solar or lunar) months from ``--start`` to ``--end``."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--event", choices=("solar", "lunar"), default="solar")
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = {"solar": Sage3IssSolarProvider, "lunar": Sage3IssLunarProvider}[args.event]()
    for month in pd.date_range(args.start, args.end, freq="MS"):
        provider.run_partition(month)


if __name__ == "__main__":
    main()
