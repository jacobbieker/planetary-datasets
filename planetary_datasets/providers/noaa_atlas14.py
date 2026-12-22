"""NOAA Atlas 14 precipitation-frequency estimates, CONUS (NWS HDSC).

Source: ``https://hdsc.nws.noaa.gov/pub/hdsc/data/tx/NOAA_Atlas_14_CONUS.nc``, HDSC's own
CONUS NetCDF of the Precipitation Frequency Data Server grids (30 arc-second, 3121 x 7081):
the mean (point) estimate of the annual-maximum-series depth for 10 durations (1-168 h) and
9 average recurrence intervals (2-1000 yr), in inches. In the file each of the ``ARI``
slices is its own 49 x 111 x 1 HDF5 chunk, about 370 000 tiny ranges, so a byte-range
virtual store over it would be unusably slow to read. The file is 0.3 GB, so it is copied
and rechunked instead (the least-copy option that is usable).

Store ``bkr/noaa/atlas14_conus.icechunk``, variable ``precip_freq(duration, ari, lat, lon)``
float32 in inches (``mm`` = x 25.4), NaN outside the Atlas 14 study areas of the file.

Not included, deferred: the 90 % confidence bounds, the 5-60 min durations and the
annual-exceedance-probability and partial-duration-series tables (per-region ASCII zips in
``/pub/hdsc/data/<region>/``), and Alaska, Hawaii, Guam, American Samoa, Puerto Rico and the
US Virgin Islands. Atlas 14 Volume 12 (Texas update) postdates the file and may not be in it.

NOAA Atlas 15 is not final: only the Atlas 15 Pilot exists, and Volume 1 (which will supersede
Atlas 14) is still to be published after peer review (water.noaa.gov/about/atlas15).

Licence: NOAA / NWS work, US Government, public domain.
"""

from __future__ import annotations

import pathlib

import numpy as np
import xarray as xr

SOURCE_URL = "https://hdsc.nws.noaa.gov/pub/hdsc/data/tx/NOAA_Atlas_14_CONUS.nc"
STORE_PREFIX = "bkr/noaa/atlas14_conus.icechunk"
USER_AGENT = "planetary-datasets (atlas14)"
LICENSE = "US Government work, public domain (NOAA/NWS/OWP/HDSC)"
ATTRIBUTION = "NOAA/NWS Office of Water Prediction, Hydrometeorological Design Studies Center"
CHUNKS = {"duration": 1, "ari": 9, "lat": 512, "lon": 512}


def download(dest: str | pathlib.Path) -> pathlib.Path:
    """Fetch the HDSC NetCDF to ``dest``."""
    from planetary_datasets.common.download import download_one

    got = download_one(
        SOURCE_URL, dest, storage_options={"headers": {"User-Agent": USER_AGENT}}, retries=5
    )
    if got is None:
        raise RuntimeError(f"could not download {SOURCE_URL}")
    return got


def build_dataset(path: str | pathlib.Path) -> xr.Dataset:
    """Lazy ``precip_freq(duration, ari, lat, lon)`` from the file's ``pf_<hhh>_hr`` variables."""
    raw = xr.open_dataset(path, chunks={"lat": 512, "lon": 512}, mask_and_scale=True)
    names = sorted(v for v in raw.data_vars if v.startswith("pf_") and v.endswith("_hr"))
    if not names:
        raise ValueError(f"{path} has no pf_<hhh>_hr variables")
    hours = np.array([int(n.split("_")[1]) for n in names], dtype="int16")
    stack = xr.concat([raw[n] for n in names], dim="duration")
    stack = stack.assign_coords(duration=("duration", hours)).transpose(
        "duration", "ari", "lat", "lon"
    )
    ds = xr.Dataset(
        {"precip_freq": stack.astype("float32").chunk(CHUNKS)},
        attrs={
            "title": "NOAA Atlas 14 precipitation frequency estimates, CONUS",
            "source": "NOAA/NWS/OWP/HDSC PF Data Server (NOAA_Atlas_14_CONUS.nc)",
            "source_url": SOURCE_URL,
            "license": LICENSE,
            "attribution": ATTRIBUTION,
            "estimate": "mean (point) precipitation frequency estimate, annual maximum series",
            "status": "NOAA Atlas 14; NOAA Atlas 15 is not yet final (Pilot only)",
            "Conventions": "CF-1.6",
        },
    )
    ds["precip_freq"].attrs = {
        "long_name": "precipitation depth for the given duration and average recurrence interval",
        "units": "inches",
    }
    ds["duration"].attrs = {"long_name": "duration", "units": "hours"}
    ds["ari"].attrs = {"long_name": "average recurrence interval", "units": "years"}
    ds["lat"].attrs = {"units": "degrees_north"}
    ds["lon"].attrs = {"units": "degrees_east"}
    return ds


def write_store(ds: xr.Dataset, repo) -> bool:
    """Create the store from ``ds``; refuses a repository that already holds data."""
    from icechunk.xarray import to_icechunk

    from planetary_datasets.common.store import has_committed_data

    if has_committed_data(repo):
        raise RuntimeError("store already holds data; Atlas 14 is written once, never over it")
    session = repo.writable_session("main")
    to_icechunk(ds, session, mode="w-")
    session.commit("NOAA Atlas 14 CONUS precipitation frequency estimates")
    return True


def main(nc_path: str, prefix: str = STORE_PREFIX) -> None:
    """Write the store at ``prefix`` from the downloaded NetCDF at ``nc_path``."""
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(prefix)
    write_store(build_dataset(nc_path), repo)


if __name__ == "__main__":
    import sys

    main(*sys.argv[1:])
