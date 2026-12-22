"""NOAA Atlas 14 precipitation-frequency estimates, CONUS (NWS HDSC).

Source: ``https://hdsc.nws.noaa.gov/pub/hdsc/data/tx/NOAA_Atlas_14_CONUS.nc``, HDSC's own
CONUS NetCDF of the Precipitation Frequency Data Server grids (30 arc-second, 3121 x 7081):
the mean (point) estimate of the annual-maximum-series depth for 10 durations (1-168 h) and
9 average recurrence intervals (2-1000 yr), in inches. The host supports HTTP range requests.

Two stores; the virtual one is canonical and :func:`open_atlas14` opens it by default.
``bkr/noaa/atlas14_conus_virtual.icechunk`` is a VirtualiZarr store whose chunks
reference that URL by byte range (no copy; the file is stable, last modified 2024-08). Each
ARI slice is its own 49 x 111 x 1 HDF5 chunk (about 370 000 ranges), so reads are slow; the
copy ``bkr/noaa/atlas14_conus.icechunk`` holds the same values rechunked and is the fast one.

Both: ``precip_freq`` in inches (``mm`` = x 25.4), NaN outside the study areas of the file; the
copy is ``(duration, ari, lat, lon)`` float32, the virtual one ``(duration, lat, lon, ari)``
int16-packed (HDF5 chunks cannot be reordered; transpose after opening).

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
VIRTUAL_STORE_PREFIX = "bkr/noaa/atlas14_conus_virtual.icechunk"
HOST = "https://hdsc.nws.noaa.gov/"
USER_AGENT = "planetary-datasets (atlas14)"
LICENSE = "US Government work, public domain (NOAA/NWS/OWP/HDSC)"
ATTRIBUTION = "NOAA/NWS Office of Water Prediction, Hydrometeorological Design Studies Center"
CHUNKS = {"duration": 1, "ari": 9, "lat": 512, "lon": 512}


_VAR_ATTRS = {
    "long_name": "precipitation depth for the given duration and average recurrence interval",
    "units": "inches",
}


def _attrs(virtual: str | None = None) -> dict:
    out = {
        "title": "NOAA Atlas 14 precipitation frequency estimates, CONUS",
        "source": "NOAA/NWS/OWP/HDSC PF Data Server (NOAA_Atlas_14_CONUS.nc)",
        "source_url": SOURCE_URL,
        "license": LICENSE,
        "attribution": ATTRIBUTION,
        "estimate": "mean (point) precipitation frequency estimate, annual maximum series",
        "status": "NOAA Atlas 14; NOAA Atlas 15 is not yet final (Pilot only)",
        "Conventions": "CF-1.6",
    }
    if virtual:
        out["virtual_source"] = f"chunks reference {virtual} by byte range; no data copied"
    return out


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
        attrs=_attrs(),
    )
    ds["precip_freq"].attrs = dict(_VAR_ATTRS)
    ds["duration"].attrs = {"long_name": "duration", "units": "hours"}
    ds["ari"].attrs = {"long_name": "average recurrence interval", "units": "years"}
    ds["lat"].attrs = {"units": "degrees_north"}
    ds["lon"].attrs = {"units": "degrees_east"}
    return ds


def virtual_config(url_prefix: str = HOST, store=None):
    """Repository config with the HDSC host registered as a virtual chunk container.

    Readers need the same container, and the no-auth sentinel (the host is anonymous): pass
    ``authorize_virtual_chunk_access=icechunk.containers_credentials(
    {HOST: icechunk.credentials.HttpAccess})`` to ``Repository.open``.
    """
    import icechunk

    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(url_prefix, store or icechunk.http_store())
    )
    return config


def build_virtual_dataset(url: str = SOURCE_URL, registry=None) -> xr.Dataset:
    """Virtual ``precip_freq(duration, lat, lon, ari)``: chunk references into the HDSC file.

    HDF5 chunks cannot be reordered, so the dimension order is the file's, with ``duration``
    in front (``.transpose("duration", "ari", "lat", "lon")`` after opening). Values stay the
    file's packed int16 with ``scale_factor`` 0.01 and ``_FillValue`` -9, so xarray decodes them
    to inches and NaN. Parsing the 0.3 GB file's chunk index takes about two minutes.
    """
    from obstore.store import HTTPStore
    from virtualizarr import open_virtual_dataset
    from virtualizarr.parsers import HDFParser

    if registry is None:
        from obspec_utils.registry import ObjectStoreRegistry

        host = url.split("/", 3)
        registry = ObjectStoreRegistry({"/".join(host[:3]): HTTPStore.from_url("/".join(host[:3]))})
    raw = open_virtual_dataset(
        url, registry=registry, parser=HDFParser(), loadable_variables=["lat", "lon", "ari"]
    )
    names = sorted(v for v in raw.data_vars if v.startswith("pf_") and v.endswith("_hr"))
    if not names:
        raise ValueError(f"{url} has no pf_<hhh>_hr variables")
    hours = np.array([int(n.split("_")[1]) for n in names], dtype="int16")
    stack = xr.concat([raw[n].rename("precip_freq") for n in names], dim="duration")
    ds = xr.Dataset(
        {"precip_freq": stack.drop_vars("duration", errors="ignore")},
        coords={"duration": ("duration", hours)},
        attrs=_attrs(virtual=url),
    )
    ds["precip_freq"].attrs.update(_VAR_ATTRS)
    ds["duration"].attrs = {"long_name": "duration", "units": "hours"}
    return ds


def open_atlas14(prefix: str = VIRTUAL_STORE_PREFIX, anonymous: bool = True) -> xr.Dataset:
    """Open the canonical (virtual) store as ``precip_freq(duration, ari, lat, lon)``, lazily.

    Reads go to the HDSC host by byte range, authorised here with the no-auth ``HttpAccess``
    sentinel. Pass ``prefix=STORE_PREFIX`` for the faster rechunked copy. ``anonymous`` reads
    the public bucket without credentials.
    """
    import icechunk

    if anonymous:
        storage = icechunk.s3_storage(
            bucket="us-west-2.opendata.source.coop",
            prefix=prefix,
            region="us-west-2",
            anonymous=True,
        )
    else:
        from planetary_datasets.config import get_config

        storage = get_config().icechunk_storage(prefix)
    repo = icechunk.Repository.open(
        storage,
        config=virtual_config(),
        authorize_virtual_chunk_access=icechunk.containers_credentials(
            {HOST: icechunk.credentials.HttpAccess}
        ),
    )
    ds = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    return ds.transpose("duration", "ari", "lat", "lon")


def write_virtual_store(ds: xr.Dataset, repo) -> bool:
    """Write the virtual dataset; refuses a repository that already holds data."""
    from planetary_datasets.common.store import has_committed_data

    if has_committed_data(repo):
        raise RuntimeError("store already holds data; Atlas 14 is written once, never over it")
    session = repo.writable_session("main")
    ds.vz.to_icechunk(session.store)
    session.commit("NOAA Atlas 14 CONUS precipitation frequency estimates (virtual, HDSC URL)")
    return True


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
    """Write the copy store at ``prefix`` from the downloaded NetCDF at ``nc_path``."""
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(prefix)
    write_store(build_dataset(nc_path), repo)


def main_virtual(url: str = SOURCE_URL, prefix: str = VIRTUAL_STORE_PREFIX) -> None:
    """Write the virtual store at ``prefix`` referencing ``url``."""
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(prefix, config=virtual_config())
    write_virtual_store(build_virtual_dataset(url), repo)


if __name__ == "__main__":
    import sys

    if sys.argv[1:2] == ["virtual"]:
        main_virtual(*sys.argv[2:])
    else:
        main(*sys.argv[1:])
