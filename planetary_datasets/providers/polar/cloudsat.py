"""CloudSat 2B-GEOPROF radar reflectivity and cloud mask (P_R06), from GES DISC.

CloudSat's 94 GHz Cloud Profiling Radar (2006-06-02 to 2023-12-20, after 2011 daytime-only)
profiles every cloud along its track at 1.1 km, 125 range bins of 240 m. GES DISC serves
one netCDF-4 file (7 MB) per orbit (about 15 a day). Each UTC day is a partition of a flat
profile store, decoded (scale factors applied, fills NaN)::

    bkr/polar/cloudsat_2b_geoprof.icechunk

Dims: ``time`` (one entry per radar profile, UTC, ascending) and ``bin`` (125 range bins,
top first). ``Radar_Reflectivity`` (dBZ), ``Gaseous_Attenuation`` (dB), ``CPR_Cloud_mask``
(0-40, as published), ``Height`` (m above the geoid) and ``Sigma_Zero`` are (``time``, ``bin``)
or (``time``); also latitude, longitude, DEM elevation, land/sea flag, data quality/status,
MODIS cloud fraction and the surface bin. ``orbit`` (``time``) is the CloudSat orbit number.

Copied, not referenced: each variable is one gzip chunk of the orbit's own length.

Not stored: 2B-CLDCLASS, which is not on Earthdata (it is distributed by the CloudSat Data
Processing Center, which needs its own registration), and the constant-sensitivity variant.
Needs an Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``).

Source: https://disc.gsfc.nasa.gov/datasets/CLDSAT_2B_GEOPROF_P_R06/summary
(doi:10.5067/CLDSAT_2B_GEOPROF/P_R06)
"""

from __future__ import annotations

import argparse
import pathlib
from concurrent.futures import ThreadPoolExecutor
from typing import Any, List, Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.common.earthdata import EarthdataHttpStore, granules
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    naive_utc,
)

HOST = "https://data.gesdisc.earthdata.nasa.gov/data"
#: An orbit file starts up to this long before the day whose profiles it holds.
LOOKBACK = pd.Timedelta(2, "h")
#: Orbit files fetched at once.
DOWNLOADS = 8
DATA = (
    "CPR_Cloud_mask",
    "Radar_Reflectivity",
    "Gaseous_Attenuation",
    "Sigma_Zero",
    "CPR_Echo_Top",
    "Data_quality",
    "Data_status",
    "MODIS_Cloud_Fraction",
    "MODIS_cloud_flag",
    "Navigation_land_sea_flag",
    "SurfaceHeightBin",
    "SurfaceHeightBin_fraction",
)
GEO = ("Height", "Latitude", "Longitude", "DEM_elevation", "Vertical_binsize")
ATTRS = {
    "source": "NASA CloudSat 2B-GEOPROF P_R06, GES DISC",
    "source_url": "https://disc.gsfc.nasa.gov/datasets/CLDSAT_2B_GEOPROF_P_R06/summary",
    "doi": "10.5067/CLDSAT_2B_GEOPROF/P_R06",
    "license": (
        "NASA EOSDIS open data: data use and citation guidance at "
        "https://earthdata.nasa.gov/engage/open-data-services-software-policies/data-use-guidance "
        "and https://disc.gsfc.nasa.gov/data-guidelines (CMR UseConstraints)"
    ),
    "attribution": (
        "CloudSat 2B-GEOPROF Radar Reflectivity and Cloud Mask, P_R06. "
        "CloudSat Data Processing Center, CIRA / Colorado State University; NASA GES DISC. "
        "doi:10.5067/CLDSAT_2B_GEOPROF/P_R06"
    ),
}


def read_orbit(path: pathlib.Path) -> xr.Dataset:
    """One orbit file as a (``time``, ``bin``) dataset with decoded floats."""
    parts = []
    for group, names in (("Data_Fields", DATA), ("Geolocation_Fields", GEO)):
        with xr.open_dataset(path, group=group, engine="h5netcdf", decode_times=False) as raw:
            parts.append(raw[[n for n in names if n in raw]].load())
        parts[-1] = parts[-1].drop_vars([v for v in parts[-1].coords])
    with xr.open_dataset(
        path, group="Geolocation_Fields", engine="h5netcdf", decode_times=False
    ) as g:
        seconds = g["Profile_time"].load().values.astype("float64")
        epoch = g["Profile_time"].attrs["units"].split("since", 1)[1].strip()
    ds = xr.merge(parts).rename({"nray": "time", "nbin": "bin"})
    when = pd.Timestamp(epoch) + pd.to_timedelta(seconds, unit="s")
    when = np.where(seconds < 0, np.datetime64("NaT"), when.values)
    ds = ds.assign_coords(time=("time", when.astype("datetime64[ns]")))
    ds = ds.isel(time=np.flatnonzero(~np.isnat(ds["time"].values)))
    for name, var in ds.data_vars.items():
        if var.dtype == np.float64:
            ds[name] = var.astype("float32")
    with xr.open_dataset(path, engine="h5netcdf") as top:
        orbit = int(np.asarray(top.attrs.get("OrbitNumber", [0])).ravel()[0])
    ds["orbit"] = ("time", np.full(ds.sizes["time"], orbit, "int32"))
    return ds


def combine_orbits(parts: Sequence[xr.Dataset]) -> xr.Dataset:
    """Orbits in time order, a profile two files both hold kept once.

    Concatenated files that are already in strict time order are not copied again.
    """
    ds = xr.concat(list(parts), dim="time")
    times = ds["time"].values
    if times.size < 2 or (times[1:] > times[:-1]).all():
        return ds.assign_attrs(ATTRS)
    order = np.argsort(times, kind="stable")
    sorted_times = times[order]
    keep = np.r_[True, sorted_times[1:] != sorted_times[:-1]]
    return ds.isel(time=order[keep]).assign_attrs(ATTRS)


def in_window(ds: xr.Dataset, start, end) -> xr.Dataset:
    """The profiles of ``ds`` in ``[start, end)`` (``ds`` itself when all are)."""
    t = ds["time"].values
    keep = (t >= np.datetime64(start, "ns")) & (t < np.datetime64(end, "ns"))
    return ds if keep.all() else ds.isel(time=np.flatnonzero(keep))


def data_link(entry: dict[str, Any]) -> str:
    """The orbit file's HTTPS link from its CMR entry."""
    for link in entry.get("links", []):
        href = link.get("href", "")
        if href.startswith(HOST + "/") and href.endswith(".nc"):
            return href
    raise ValueError(f"{entry.get('title')}: no GES DISC data link")


class CloudSatGeoprofProvider(PointObservationProvider):
    """A UTC day of CloudSat 2B-GEOPROF profiles."""

    name = "cloudsat_2b_geoprof"
    append_dim = "time"
    store_prefix = "bkr/polar/cloudsat_2b_geoprof.icechunk"
    partition_freq = "D"
    clevel = 3
    #: A day is not a whole number of stored chunks (57,902 rows in the live store), so an
    #: append starts part-way through one and the 20,000-row dask chunks straddle stored
    #: chunk boundaries: "would overlap multiple Dask chunks" from 2006-07-25 without this.
    align_chunks = True
    short_name = "CLDSAT_2B_GEOPROF"
    version = "P_R06"
    start = "2006-06-02"

    def list_orbits(self, day: pd.Timestamp) -> list[dict[str, Any]]:
        """CMR entries of the orbit files that may hold the day's profiles."""
        return list(
            granules(self.short_name, self.version, day - LOOKBACK, day + pd.Timedelta(1, "D"))
        )

    def download(self, url: str, directory: pathlib.Path) -> pathlib.Path:
        """Fetch one orbit file by byte range with the Earthdata login."""
        key = url[len(HOST) + 1 :]
        store = EarthdataHttpStore(HOST, self.config)
        dest = directory / key.rsplit("/", 1)[1]
        size = store.head(key)["size"]
        with open(dest, "wb") as out:
            for start in range(0, size, 64 << 20):
                out.write(store.get_range(key, start=start, end=min(size, start + (64 << 20))))
        return dest

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the orbit files touching the day; ``[]`` when none are listed."""
        day = naive_utc(it).normalize()
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir(self.name)
        links = [data_link(e) for e in self.list_orbits(day)]
        with ThreadPoolExecutor(max(1, min(DOWNLOADS, len(links)))) as pool:
            return [str(p) for p in pool.map(lambda u: self.download(u, directory), links)]

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The day's profiles, clipped to the day."""
        start, end = self.partition_bounds(it)
        orbits = (in_window(read_orbit(pathlib.Path(p)), start, end) for p in input_files)
        ds = combine_orbits(list(orbits))
        return ds.chunk({"time": min(20_000, max(1, ds.sizes["time"]))})


def main(argv: Sequence[str] | None = None) -> None:
    """Ingest the days ``--start`` to ``--end`` (inclusive)."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True)
    args = parser.parse_args(argv)
    provider = CloudSatGeoprofProvider()
    for day in pd.date_range(args.start, args.end, freq="D"):
        provider.run_partition(day)


if __name__ == "__main__":
    main()
