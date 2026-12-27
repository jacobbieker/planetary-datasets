"""Virtual Icechunk store over the NOAA National Water Model v3.0 CONUS retrospective.

``s3://noaa-nwm-retrospective-3-0-pds/CONUS/zarr/<product>.zarr`` (us-east-1, anonymous) holds
the 44 year (1979-02 to 2023-01) WRF-Hydro/NWM v3.0 simulation forced by AORC v1.1 as Zarr (v2)
stores on the 1 km Lambert conformal NWM grid (3840 x 4608). This module references those
chunks without copying them: each product is a group of ``bkr/obs/hydrology/nwm_retro_v3.icechunk``
whose variables are Icechunk virtual chunk references, with ``time``, ``x`` and ``y``
materialised. Products are independent groups so one can be added later without touching
another; ``ldasout`` (3-hourly land surface: snow water equivalent, snow depth, snow cover
fraction, soil moisture and temperature-related fluxes, 20 variables) is the one supported.

The variables keep NOAA's packing (int32 with ``scale_factor``/``missing_value`` attributes,
which xarray decodes). ``time`` is the valid time of the 3 hourly output.

Source: https://registry.opendata.aws/nwm-archive/ ; documentation
https://github.com/NOAA-Big-Data-Program/bdp-data-docs/blob/main/nwm/README.md. The forcing
files labelled v2.1 in NOAA's metadata are v3.0 (AORC v1.1) per the registry.

Licence: NOAA Open Data Dissemination, "NOAA data disseminated through NODD are open to the
public and can be used as desired." NOAA requests attribution for unaltered NOAA data and that
endorsement is not implied.
"""

from __future__ import annotations

import pathlib
import time
import warnings
from typing import List

import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.providers.virtualized.virtual_repo import open_virtual_repo

BUCKET = "noaa-nwm-retrospective-3-0-pds"
SOURCE_REGION = "us-east-1"
STORE_PREFIX = "bkr/obs/hydrology/nwm_retro_v3.icechunk"
#: Products of ``CONUS/zarr`` this module can reference (each becomes a group).
#: Only ``ldasout`` is supported: ``chrtout``, ``gwout`` and ``lakeout`` are indexed by
#: ``feature_id`` rather than ``x``/``y`` and need their own coordinate set.
PRODUCT_COORDINATES = {"ldasout": ("time", "x", "y")}
PRODUCTS = tuple(PRODUCT_COORDINATES)
COMMIT_ATTEMPTS = 5
#: Manifest split along ``time``, counted in chunks (not steps): 64 chunks of 224 three-hourly
#: steps is about 4.9 years, giving 9 manifests per array (192 for the 21 arrays written).
SPLIT_CHUNKS = 64
START = pd.Timestamp("1979-02-01")
CITATION = (
    "NOAA Office of Water Prediction, National Water Model CONUS Retrospective Dataset, "
    "version 3.0 (1979-2023), NOAA Open Data Dissemination program, "
    "https://registry.opendata.aws/nwm-archive/."
)
STORE_ATTRS = {
    "title": "NOAA National Water Model v3.0 CONUS retrospective (virtual references)",
    "source": "NOAA OWP NWM v3.0 retrospective, s3://noaa-nwm-retrospective-3-0-pds/CONUS/zarr",
    "source_url": "https://registry.opendata.aws/nwm-archive/",
    "license": "NOAA Open Data Dissemination: open to the public, attribution requested; "
    "do not imply NOAA endorsement or present modified data as original",
    "attribution": CITATION,
}


def product_url(product: str) -> str:
    """The source Zarr of one product."""
    return f"s3://{BUCKET}/CONUS/zarr/{product}.zarr"


def _registry():
    from obstore.store import S3Store
    from virtualizarr.registry import ObjectStoreRegistry

    return ObjectStoreRegistry(
        {f"s3://{BUCKET}": S3Store(BUCKET, region=SOURCE_REGION, skip_signature=True)}
    )


def product_dataset(product: str, loadable: tuple[str, ...]) -> xr.Dataset:
    """One product as virtual references; ``loadable`` coordinates are read into memory."""
    import virtualizarr as vz

    url = product_url(product)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        ds = vz.open_virtual_dataset(
            url,
            registry=_registry(),
            parser=vz.parsers.ZarrParser(),
            loadable_variables=list(loadable),
        )
    ds.attrs.update(STORE_ATTRS)
    ds.attrs["virtual_source"] = url
    return ds


def stored_products(repo) -> set[str]:
    """Products that already have a committed group in ``repo``."""
    import zarr

    try:
        root = zarr.open_group(repo.readonly_session("main").store, mode="r", zarr_format=3)
    except (FileNotFoundError, KeyError, ValueError, zarr.errors.GroupNotFoundError):
        return set()
    return set(root.group_keys())


class NwmRetroProvider(BaseProvider):
    """NWM v3.0 retrospective references for one product (a group of the store)."""

    name = "nwm-retro-v3"
    append_dim = "time"
    store_prefix = STORE_PREFIX
    guard_memory = False
    names_in_writer = True
    #: Bucket prefix the references point into.
    virtual_bucket = f"s3://{BUCKET}"

    def __init__(self, product: str = "ldasout", config=None):
        """Select the ``CONUS/zarr`` product to reference."""
        if product not in PRODUCTS:
            raise ValueError(f"unknown product {product!r}; choose from {PRODUCTS}")
        super().__init__(config)
        self.product = product
        self.name = f"nwm-retro-v3-{product}"

    def get_icechunk_repo(self):
        """Open or create the store with the anonymous bucket as a virtual container."""
        if self._repo is None:
            self._repo = open_virtual_repo(
                self.store_prefix,
                virtual_buckets=[self.virtual_bucket],
                split_size=SPLIT_CHUNKS,
                split_dim="time",
                source_region=SOURCE_REGION,
                config=self.config,
            )
        return self._repo

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Everything requested until the product's group exists."""
        if self.product in stored_products(self.get_icechunk_repo()):
            return []
        return list(desired)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The source Zarr; nothing is downloaded."""
        return [product_url(self.product)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The product as virtual references."""
        return product_dataset(self.product, PRODUCT_COORDINATES[self.product])

    def write_to_icechunk(self, repo, processed: xr.Dataset) -> bool:
        """Write the product as its own group, rebasing and retrying on commit conflicts."""
        import icechunk

        for attempt in range(1, COMMIT_ATTEMPTS + 1):
            if self.product in stored_products(repo):
                logger.info(f"{self.name}: group already in the store")
                return False
            session = repo.writable_session("main")
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                processed.vz.to_icechunk(session.store, group=self.product, mode="w")
            try:
                session.commit(
                    f"{self.name}: references to {product_url(self.product)}",
                    rebase_with=icechunk.ConflictDetector(),
                )
            except (icechunk.ConflictError, icechunk.RebaseFailedError) as exc:
                if attempt == COMMIT_ATTEMPTS:
                    raise
                logger.warning(f"{self.name}: commit conflicted ({exc}); retrying")
                time.sleep(2**attempt)
                continue
            logger.info(f"{self.name}: wrote group {self.product} to {self.store_path}")
            return True
        return False


def open_nwm_retro(product: str = "ldasout", repo=None) -> xr.Dataset:
    """One product of the store, lazily (reads go straight to NOAA's chunks)."""
    if repo is None:
        repo = open_virtual_repo(
            STORE_PREFIX,
            virtual_buckets=[f"s3://{BUCKET}"],
            source_region=SOURCE_REGION,
            create=False,
        )
    return xr.open_zarr(repo.readonly_session("main").store, group=product, consolidated=False)


__all__ = ["NwmRetroProvider", "open_nwm_retro", "product_dataset", "PRODUCTS"]
