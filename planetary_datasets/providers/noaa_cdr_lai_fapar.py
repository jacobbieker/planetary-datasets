"""NOAA CDR Leaf Area Index and FAPAR (AVHRR 1981-2023, VIIRS 2012-present) as a virtual store.

Source: NOAA NCEI Climate Data Record of LAI/FAPAR, mirrored on the NOAA Open Data Dissemination
bucket ``s3://noaa-cdr-leaf-area-index-fapar-pds`` (anonymous, us-east-1): one daily NetCDF-4 per
day and sensor on a 0.05 degree global grid (3600 x 7200), ``LAI`` and ``FAPAR`` int16 with
scale 0.001 and ``QA`` uint16, gzip chunks of 1200 x 2400 (about 5 MB a day, 113 GB in all).
AVHRR (``AVHRR-Land_v005``, NOAA-07 to NOAA-19) and VIIRS (``VIIRS-Land_v001``, S-NPP, NOAA-20)
are different products, so they live in separate groups ``avhrr`` and ``viirs`` of one store.

Store ``bkr/obs/landcover/noaa_cdr_lai_fapar_virtual.icechunk``: VirtualiZarr references to the
source files by byte range (no copy; the bucket is the NOAA-hosted archive). Each group has
``LAI``/``FAPAR``/``QA`` ``(time, latitude, longitude)``, appended one day-range at a time.
Several satellites can report on one date: only the first file by name is referenced, so
``time`` stays unique and increasing.

Licence: NOAA CDR Program "Open Data Policy" (UseAgreement_01B-20c.pdf): "the CDR data sets are
non-proprietary, publicly available, and no restrictions are placed upon their use". Cite
Claverie et al. (2016) Remote Sensing 8(3):263; AVHRR doi:10.7289/V5TT4P69, VIIRS
doi:10.25921/9x3m-0e02.

    python -m planetary_datasets.providers.noaa_cdr_lai_fapar \
        --product viirs --start 2020-01-01 --end 2020-01-31
"""

from __future__ import annotations

import argparse
import re
import warnings
from concurrent.futures import ThreadPoolExecutor
from datetime import date

import xarray as xr
from loguru import logger

BUCKET = "noaa-cdr-leaf-area-index-fapar-pds"
REGION = "us-east-1"
CONTAINER = f"s3://{BUCKET}/"
STORE_PREFIX = "bkr/obs/landcover/noaa_cdr_lai_fapar_virtual.icechunk"
PRODUCTS = {"avhrr": "AVHRR-Land_", "viirs": "VIIRS-Land_"}
LICENSE = (
    "NOAA CDR Program open data policy: non-proprietary, publicly available, no restrictions on use"
)
CITATION = (
    "Claverie et al. (2016) Remote Sensing 8(3):263; NOAA CDR of LAI/FAPAR, NOAA NCEI; "
    "AVHRR v5 doi:10.7289/V5TT4P69, VIIRS v1 doi:10.25921/9x3m-0e02"
)
LOADABLE = ["time", "latitude", "longitude", "lat_bnds", "lon_bnds"]
_DATE = re.compile(r"_(\d{8})_c\d+\.nc$")


def list_files(product: str, start: date, end: date, fs=None) -> dict[date, str]:
    """Return ``{day: s3 url}`` for ``product`` from ``start`` to ``end``, first file by name."""
    if fs is None:
        import s3fs

        fs = s3fs.S3FileSystem(anon=True, client_kwargs={"region_name": REGION})
    prefix = PRODUCTS[product]
    found: dict[date, str] = {}
    for year in range(start.year, end.year + 1):
        for key in sorted(fs.ls(f"{BUCKET}/data/{year}", detail=False)):
            name = key.rsplit("/", 1)[-1]
            m = _DATE.search(name)
            if not name.startswith(prefix) or not m:
                continue
            day = date(int(m[1][:4]), int(m[1][4:6]), int(m[1][6:]))
            if start <= day <= end:
                found.setdefault(day, f"s3://{key}")
    return found


def make_registry(container: str = CONTAINER, store=None):
    """Object-store registry for the anonymous NOAA bucket (or ``store`` for tests)."""
    from obspec_utils.registry import ObjectStoreRegistry
    from obstore.store import S3Store

    return ObjectStoreRegistry(
        {container: store or S3Store(BUCKET, region=REGION, skip_signature=True)}
    )


def open_one(url: str, registry) -> xr.Dataset:
    """Virtual dataset of one daily file; coordinates are loaded, the data stay references."""
    from virtualizarr import open_virtual_dataset
    from virtualizarr.parsers import HDFParser

    return open_virtual_dataset(
        url, registry=registry, parser=HDFParser(), loadable_variables=LOADABLE
    )


def build_virtual_dataset(urls: list[str], registry, product: str, workers: int = 4) -> xr.Dataset:
    """Virtual ``LAI/FAPAR/QA(time, latitude, longitude)`` over ``urls`` (sorted by time)."""
    if not urls:
        raise ValueError("no files")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        with ThreadPoolExecutor(workers) as pool:
            parts = list(pool.map(lambda u: open_one(u, registry), urls))
    ds = xr.concat(
        parts,
        dim="time",
        coords="minimal",
        data_vars="minimal",
        compat="override",
        combine_attrs="drop_conflicts",
    )
    ds = ds[[v for v in ("LAI", "FAPAR", "QA") if v in ds]]
    ds = ds.sortby("time")
    ds.attrs = {
        "title": f"NOAA CDR Leaf Area Index and FAPAR, {product.upper()}, 0.05 degree daily",
        "source": "NOAA NCEI Climate Data Record of LAI/FAPAR (NOAA Open Data Dissemination)",
        "source_url": f"https://{BUCKET}.s3.amazonaws.com/index.html",
        "license": LICENSE,
        "citation": CITATION,
        "attribution": CITATION,
        "virtual_source": f"chunks reference {CONTAINER} by byte range; no data copied",
        "Conventions": "CF-1.6",
    }
    return ds


def virtual_config(container: str = CONTAINER, store=None):
    """Repository config registering the anonymous source bucket as a virtual chunk container."""
    import icechunk

    config = icechunk.RepositoryConfig.default()
    config.set_virtual_chunk_container(
        icechunk.VirtualChunkContainer(
            container, store or icechunk.s3_store(region=REGION, anonymous=True)
        )
    )
    return config


def open_lai(
    product: str = "viirs", prefix: str = STORE_PREFIX, anonymous: bool = True
) -> xr.Dataset:
    """Open one product group of the canonical store lazily; reads go to the NOAA bucket."""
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
            {CONTAINER: icechunk.s3_anonymous_credentials()}
        ),
    )
    return xr.open_zarr(repo.readonly_session("main").store, group=product, consolidated=False)


def append_days(repo, product: str, urls: list[str], registry, workers: int = 4) -> int:
    """Append the files after the group's last time (creating the group); returns days added."""
    import numpy as np
    import zarr

    session = repo.writable_session("main")
    last = None
    try:
        zarr.open_group(session.store, path=product, mode="r")
    except (FileNotFoundError, zarr.errors.GroupNotFoundError):
        pass
    else:
        last = xr.open_zarr(session.store, group=product, consolidated=False).time.values[-1]
    if last is not None:
        urls = [u for u in urls if _url_day(u) > np.datetime64(last, "D")]
    if not urls:
        return 0
    ds = build_virtual_dataset(urls, registry, product, workers)
    if last is None:
        ds.vz.to_icechunk(session.store, group=product)
    else:
        ds.vz.to_icechunk(session.store, group=product, append_dim="time")
    first, final = _url_day(urls[0]), _url_day(urls[-1])
    session.commit(f"{product} LAI/FAPAR {first}..{final} (virtual)")
    return len(urls)


def _url_day(url: str):
    import numpy as np

    d = _DATE.search(url)[1]
    return np.datetime64(f"{d[:4]}-{d[4:6]}-{d[6:]}", "D")


def main(argv=None) -> None:
    """Append ``--product`` days from ``--start`` to ``--end``, ``--chunk-days`` per commit."""
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--product", choices=sorted(PRODUCTS), required=True)
    p.add_argument("--start", type=date.fromisoformat, required=True)
    p.add_argument("--end", type=date.fromisoformat, required=True)
    p.add_argument("--chunk-days", type=int, default=31, help="days appended per commit")
    p.add_argument("--workers", type=int, default=4)
    a = p.parse_args(argv)
    from planetary_datasets.config import get_config

    repo = get_config().icechunk_repo(STORE_PREFIX, config=virtual_config())
    files = list_files(a.product, a.start, a.end)
    days = sorted(files)
    registry = make_registry()
    total = 0
    for i in range(0, len(days), a.chunk_days):
        n = append_days(
            repo, a.product, [files[d] for d in days[i : i + a.chunk_days]], registry, a.workers
        )
        total += n
        logger.info(f"{a.product}: {days[i]} +{n} days (total {total})")


if __name__ == "__main__":
    main()
