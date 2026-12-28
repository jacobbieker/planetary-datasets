"""GHRSST Level 2P swath SST from PO.DAAC, referenced in place (one store per sensor).

``bkr/obs/ghrsst_l2p/<sensor>.icechunk`` holds chunk references into the L2P NetCDF4
granules in PO.DAAC's Earthdata Cloud bucket, ``s3://podaac-ops-cumulus-protected/``. A
reader needs temporary S3 keys from an Earthdata login (valid in us-west-2 only), which the
store does not hold::

    creds = requests.get("https://archive.podaac.earthdata.nasa.gov/s3credentials",
                         auth=(user, password)).json()
    repo = icechunk.Repository.open(
        storage,
        authorize_virtual_chunk_access=icechunk.containers_credentials({
            "s3://podaac-ops-cumulus-protected/": icechunk.s3_credentials(
                access_key_id=creds["accessKeyId"],
                secret_access_key=creds["secretAccessKey"],
                session_token=creds["sessionToken"],
            )
        }),
    )

Layout. Granules are stacked on a leading ``granule`` dimension (the granule's reference
time), each keeping its own ``nj`` x ``ni`` swath, padded along ``nj`` to a fixed length
(:attr:`Sensor.nj_pad`) with absent chunks, which read as fill. ``nj_valid`` is each
granule's own line count: lines past it are padding, and the last chunk of a granule can hold
undefined values there. Every GDS2 variable is kept under its source name and nothing is
filtered, so ``quality_level >= 4`` (or any other cut) is the reader's choice. The per-pixel
observation time is ``granule + sst_dtime``; ``lat``/``lon`` are per pixel, the scan position
is ``ni`` and the view geometry is ``satellite_zenith_angle`` (and ``solar_zenith_angle``
where the product carries it).

Building the references reads each granule's headers only, by byte range over HTTPS with the
Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``).

Source: https://podaac.jpl.nasa.gov/GHRSST
"""

from __future__ import annotations

import pathlib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, List

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.earthdata import EarthdataHttpStore, granules
from planetary_datasets.providers.virtualized.earthdata_virtual import data_link, https_to_s3
from planetary_datasets.providers.virtualized.virtual_repo import (
    OutOfOrderPartition,
    committed_times,
)

BUCKET = "podaac-ops-cumulus-protected"
HOST = "https://archive.podaac.earthdata.nasa.gov"
BUCKET_PREFIX = f"s3://{BUCKET}/"
REGION = "us-west-2"
#: Granules per manifest split along ``granule``: a day of ten-minute VIIRS granules.
MANIFEST_GRANULES = 288
#: Granules opened concurrently (each is a handful of small range reads).
WORKERS = 16
STORE_ROOT = "bkr/obs/ghrsst_l2p"
#: ACSPO's derived front fields are chunked in proportion to each granule's length, so they
#: cannot share one array across granules; they are not GDS2 core variables and are left out.
SKIP = frozenset({"sst_gradient_magnitude", "sst_front_position"})


#: Store attributes naming the licence and the provider (the granules' own copies are not kept).
LICENCE_ATTRS = {
    "license": "GHRSST data are open and free of restrictions (NASA Earth Science Data and "
    "Information Policy, PO.DAAC); acknowledge the GHRSST project and the producing agency "
    "(NOAA/STAR ACSPO, OSI SAF/EUMETSAT or JAXA, per source_collection)",
    "source": "NASA PO.DAAC GHRSST Level 2P, https://podaac.jpl.nasa.gov/GHRSST",
    "references": "https://www.ghrsst.org/",
}


@dataclass(frozen=True)
class Sensor:
    """One L2P collection and the swath geometry its granules are padded to."""

    key: str
    short_name: str
    version: str
    platform: str
    instrument: str
    #: Lines every granule is padded to; a longer granule is refused.
    nj_pad: int
    #: ``skin`` or ``subskin`` (GDS2 ``sst_type``), from the collection.
    depth: str
    start: str


SENSORS = {
    s.key: s
    for s in (
        Sensor(
            "viirs_npp",
            "VIIRS_NPP-STAR-L2P-v2.80",
            "2.80",
            "Suomi-NPP",
            "VIIRS",
            6144,
            "subskin",
            "2012-02-01",
        ),
        Sensor(
            "viirs_n20",
            "VIIRS_N20-STAR-L2P-v2.80",
            "2.80",
            "NOAA-20",
            "VIIRS",
            6144,
            "subskin",
            "2018-01-05",
        ),
        Sensor(
            "viirs_n21",
            "N21-VIIRS-L2P-ACSPO-v2.80",
            "2.80",
            "NOAA-21",
            "VIIRS",
            6144,
            "subskin",
            "2023-03-19",
        ),
        Sensor(
            "avhrr_metop_b",
            "AVHRR_SST_METOP_B-OSISAF-L2P-v1.0",
            "1",
            "Metop-B",
            "AVHRR",
            3072,
            "subskin",
            "2016-01-19",
        ),
    )
}
# AMSR2 (AMSR2-REMSS-L2P) is deliberately not here: AMSR2 is deferred.
# MODIS Aqua (MODIS_A-JPL-L2P-v2019.0) is not here either: its HDF5 chunk shape follows each
# granule's own size, so granules cannot be stacked on one array of references; it needs a
# group per granule.


def _pad_array(array: Any, nj_pad: int) -> Any:
    """``array`` ((nj, ni) or (1, nj, ni) chunk references) on a (1, nj_pad, ni) grid."""
    from virtualizarr.manifests import ChunkManifest, ManifestArray
    from virtualizarr.manifests.utils import copy_and_replace_metadata

    meta = array.metadata
    chunks = tuple(meta.chunks)
    shape = tuple(array.shape)
    if len(shape) == 2:
        shape, chunks = (1, *shape), (1, *chunks)
        lead = "0."
    else:
        lead = ""
    if shape[0] != 1 or chunks[0] != 1:
        raise ValueError(f"granule array is not one step deep: {array.shape} / {meta.chunks}")
    if shape[1] > nj_pad:
        raise ValueError(f"granule has {shape[1]} lines, more than the {nj_pad} the store holds")
    grid = (1, -(-nj_pad // chunks[1]), -(-shape[2] // chunks[2]))
    entries = {f"{lead}{k}" if lead else k: v for k, v in array.manifest.dict().items()}
    new_meta = copy_and_replace_metadata(
        meta, new_shape=[1, nj_pad, shape[2]], new_chunks=list(chunks)
    )
    return ManifestArray(chunkmanifest=ChunkManifest(entries, shape=grid), metadata=new_meta)


def pad_granule(vds: xr.Dataset, sensor: Sensor, name: str) -> xr.Dataset:
    """One opened granule as a one-step dataset on the store's ``(granule, nj, ni)`` grid."""
    vds = vds.rename({"time": "granule"}) if "granule" not in vds.dims else vds
    nj_valid = int(vds.sizes["nj"])
    data_vars: dict[str, xr.DataArray] = {}
    coords: dict[str, Any] = {}
    for key, var in vds.variables.items():
        if key in ("granule", "ni", "nj") or key in SKIP:
            continue
        if "nj" in var.dims and "ni" in var.dims:
            padded = xr.DataArray(
                _pad_array(var.data, sensor.nj_pad),
                dims=("granule", "nj", "ni"),
                attrs=var.attrs,
            )
            (coords if key in ("lat", "lon") else data_vars)[key] = padded
        else:
            raise ValueError(f"{name}: variable {key} has dims {var.dims}, not (granule, nj, ni)")
    start = pd.Timestamp(vds.attrs["time_coverage_start"])
    stop = pd.Timestamp(vds.attrs["time_coverage_end"])
    scalars = {
        "nj_valid": ("granule", np.array([nj_valid], dtype="int32")),
        "granule_start": ("granule", np.array([start.to_datetime64()], dtype="datetime64[ns]")),
        "granule_stop": ("granule", np.array([stop.to_datetime64()], dtype="datetime64[ns]")),
    }
    out = xr.Dataset(data_vars, coords={**coords, "granule": vds["granule"].values})
    for key, value in scalars.items():
        out[key] = value
    out["granule"].attrs.update(vds["granule"].attrs)
    return out


class GhrsstL2pProvider(BaseProvider):
    """One UTC day of a sensor's L2P granules per partition, as references."""

    append_dim = "granule"
    guard_memory = False

    def __init__(self, sensor: str, config=None, workers: int = WORKERS):
        """Build the provider for one sensor of :data:`SENSORS`."""
        if sensor not in SENSORS:
            raise ValueError(f"unknown GHRSST L2P sensor {sensor!r}; known: {sorted(SENSORS)}")
        self.sensor = SENSORS[sensor]
        self.name = f"ghrsst_l2p_{sensor}"
        self.store_prefix = f"{STORE_ROOT}/{sensor}.icechunk"
        super().__init__(config=config)
        self.workers = workers
        self._http = EarthdataHttpStore(f"{HOST}/{BUCKET}", self.config)

    # ------------------------------------------------------------------ repo

    def repository_config(self) -> icechunk.RepositoryConfig:
        """The bucket as a virtual chunk container (no credentials) and day-sized manifests."""
        splits = {
            icechunk.config.ManifestSplitDimCondition.DimensionName("granule"): MANIFEST_GRANULES
        }
        config = icechunk.RepositoryConfig(
            manifest=icechunk.config.ManifestConfig(
                splitting=icechunk.config.ManifestSplittingConfig.from_dict(
                    {icechunk.config.ManifestSplitCondition.AnyArray(): splits}
                )
            )
        )
        config.set_virtual_chunk_container(
            icechunk.VirtualChunkContainer(
                url_prefix=BUCKET_PREFIX, store=icechunk.s3_store(region=REGION)
            )
        )
        return config

    # ------------------------------------------------------------------ partitions

    def missing_timesteps(self, desired: pd.DatetimeIndex) -> List[pd.Timestamp]:
        """Days in ``desired`` with no granule stored; a day is committed whole."""
        have = committed_times(self.get_icechunk_repo(), dim="granule")
        days = set(pd.DatetimeIndex(have).normalize()) if len(have) else set()
        return [d for d in desired if pd.Timestamp(d).normalize() not in days]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """``s3://`` links of the granules whose reference time falls on UTC day ``it``."""
        day = pd.Timestamp(it).normalize()
        urls: dict[str, str] = {}
        for entry in granules(
            self.sensor.short_name, self.sensor.version, day, day + pd.Timedelta(1, "D")
        ):
            url = https_to_s3(data_link(entry))[2]
            urls.setdefault(url, url)
        return sorted(urls, key=lambda u: u.rsplit("/", 1)[1])

    def _open(self, url: str) -> xr.Dataset:
        import virtualizarr as vz
        from obspec_utils.registry import ObjectStoreRegistry
        from virtualizarr.parsers import HDFParser

        registry = ObjectStoreRegistry({BUCKET_PREFIX.rstrip("/"): self._http})
        vds = vz.open_virtual_dataset(
            url, registry=registry, parser=HDFParser(), loadable_variables=["time"]
        )
        return pad_granule(vds, self.sensor, url.rsplit("/", 1)[1])

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The day's granules stacked on ``granule``, in time order, as references."""
        with ThreadPoolExecutor(self.workers) as pool:
            parts = list(pool.map(self._open, input_files))
        names = [u.rsplit("/", 1)[1] for u in input_files]
        order = np.argsort([p["granule"].values[0] for p in parts], kind="stable")
        parts = [parts[i] for i in order]
        names = [names[i] for i in order]
        keep = np.r_[True, np.diff([p["granule"].values[0] for p in parts]) > np.timedelta64(0)]
        if not keep.all():
            logger.warning(
                f"{self.name}: {it:%Y-%m-%d}: {int((~keep).sum())} duplicate granule times"
            )
        parts = [p for p, k in zip(parts, keep) if k]
        names = [n for n, k in zip(names, keep) if k]
        ds = xr.concat(
            parts,
            dim="granule",
            data_vars="minimal",
            coords="minimal",
            compat="override",
            combine_attrs="override",
        )
        ds.attrs = {}
        ds["granule_name"] = ("granule", np.array(names, dtype=str))
        ds.attrs.update(
            platform=self.sensor.platform,
            instrument=self.sensor.instrument,
            sst_depth=self.sensor.depth,
            source_collection=f"{self.sensor.short_name} {self.sensor.version}",
            note="Granules padded along nj to a fixed length; lines >= nj_valid are padding.",
            **LICENCE_ATTRS,
        )
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the day's references: first write creates the arrays, later ones extend them."""
        have = committed_times(repo, dim="granule")
        first = processed["granule"].values[0]
        if len(have) and first <= have.max():
            raise OutOfOrderPartition(
                f"{self.name}: {first} is not after the store's newest granule {have.max()}"
            )
        session = repo.writable_session("main")
        kwargs: dict[str, Any] = {"append_dim": "granule"} if len(have) else {}
        processed.vz.to_icechunk(session.store, **kwargs)
        session.commit(
            f"{self.name}: {pd.Timestamp(first):%Y-%m-%d} ({processed.sizes['granule']} granules)"
        )
        return True
