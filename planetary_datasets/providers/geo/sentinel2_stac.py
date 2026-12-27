"""On-demand Sentinel-2 L2A band reader over the public Earth Search STAC catalogue.

Nothing is mirrored and no store is written: a call searches the anonymous Element 84
Earth Search catalogue (``https://earth-search.aws.element84.com/v1``, collection
``sentinel-2-l2a``) and reads the requested bands of the matching scenes straight from the
public Cloud Optimized GeoTIFFs in ``s3://sentinel-cogs`` (us-west-2, anonymous HTTPS), cut to
the bounding box. No account or token is needed.

Level 1C is not offered: Earth Search lists it only as JPEG2000 in the requester-pays bucket
``s3://sentinel-s2-l1c`` and the Planetary Computer carries no L1C collection, so there is no
anonymous cloud-native L1C source. Asking for it raises ``NotImplementedError``.

Licence: Copernicus Sentinel data are free, full and open under Regulation (EU) No 1159/2013
and the Copernicus Sentinel Data Terms and Conditions. Acknowledge as "Contains modified
Copernicus Sentinel data [year]"; the COG conversion is by Element 84 / Earth Search.
"""

from __future__ import annotations

from typing import Any, Iterable, Sequence

import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.download import _with_retries

STAC_URL = "https://earth-search.aws.element84.com/v1"
COLLECTION = "sentinel-2-l2a"
USER_AGENT = "planetary-datasets-sentinel2-reader"
ATTEMPTS = 4
BACKOFF = 2.0
#: Earth Search asset names of the spectral bands (scaled to reflectance) by Sentinel-2 band.
BAND_ALIASES = {
    "B01": "coastal",
    "B02": "blue",
    "B03": "green",
    "B04": "red",
    "B05": "rededge1",
    "B06": "rededge2",
    "B07": "rededge3",
    "B08": "nir",
    "B8A": "nir08",
    "B09": "nir09",
    "B11": "swir16",
    "B12": "swir22",
    "SCL": "scl",
    "AOT": "aot",
    "WVP": "wvp",
    "TCI": "visual",
}
SPECTRAL = frozenset(
    {
        "coastal", "blue", "green", "red", "rededge1", "rededge2", "rededge3",
        "nir", "nir08", "nir09", "swir16", "swir22",
    }
)  # fmt: skip
ATTRIBUTION = (
    "Contains modified Copernicus Sentinel data {years}, processed by ESA; Cloud Optimized "
    "GeoTIFFs by Element 84 (Earth Search, s3://sentinel-cogs on the AWS Registry of Open Data)."
)
LICENSE = (
    "Copernicus Sentinel data: free, full and open access under Regulation (EU) No 1159/2013 "
    "and the Copernicus Sentinel Data Terms and Conditions; acknowledge the source"
)


def band_names(bands: Iterable[str]) -> list[str]:
    """Earth Search asset names for ``bands`` (``B04`` style or asset names, e.g. ``red``)."""
    names = []
    for band in bands:
        name = BAND_ALIASES.get(str(band).upper(), str(band).lower())
        if name not in SPECTRAL and name not in set(BAND_ALIASES.values()):
            raise ValueError(f"unknown Sentinel-2 band {band!r}")
        if name not in names:
            names.append(name)
    if not names:
        raise ValueError("no bands requested")
    return names


def _open_catalog(url: str = STAC_URL):
    import pystac_client

    return pystac_client.Client.open(url, headers={"User-Agent": USER_AGENT})


def search_items(
    bbox: Sequence[float],
    start: str | pd.Timestamp,
    end: str | pd.Timestamp,
    *,
    max_cloud: float | None = None,
    catalog: Any = None,
) -> list:
    """The L2A scenes intersecting ``bbox`` (lon/lat) between ``start`` and ``end``.

    Retried with backoff; a failure after the last attempt is raised, never turned into an
    empty result.
    """
    query = {"eo:cloud_cover": {"lt": float(max_cloud)}} if max_cloud is not None else None
    interval = f"{pd.Timestamp(start).isoformat()}Z/{pd.Timestamp(end).isoformat()}Z"

    def once():
        client = catalog if catalog is not None else _open_catalog()
        found = client.search(
            collections=[COLLECTION], bbox=list(bbox), datetime=interval, query=query
        )
        return list(found.items())

    items = _retry(once, STAC_URL)
    return sorted(items, key=lambda item: item.datetime)


def _retry(attempt, what: str):
    """Run ``attempt`` with retries on network failures; any other error is raised at once.

    Network failures are ``OSError`` (connection, timeout, GDAL/rasterio read errors) and the
    catalogue client's ``APIError`` (it answers 5xx while overloaded). The last one is
    raised after :data:`ATTEMPTS` tries, never turned into an empty result.
    """
    from pystac_client.exceptions import APIError

    fatal: list[BaseException] = []

    def is_permanent(exc: BaseException) -> bool:
        if isinstance(exc, (OSError, APIError)):
            return False
        fatal.append(exc)
        return True

    result = _with_retries(
        attempt, what, retries=ATTEMPTS, backoff=BACKOFF, is_permanent=is_permanent
    )
    if fatal:
        raise fatal[0]
    return result


def _scale_offset(item, name: str) -> tuple[float, float]:
    """The reflectance scale and offset the catalogue records for one asset of one scene."""
    raster = item.assets[name].extra_fields.get("raster:bands") or [{}]
    return float(raster[0].get("scale", 1.0)), float(raster[0].get("offset", 0.0))


def _to_reflectance(ds: xr.Dataset, items: list, names: list[str]) -> xr.Dataset:
    """Apply each scene's catalogued scale/offset to the spectral bands; nodata becomes NaN."""
    by_time = {pd.Timestamp(item.datetime).tz_convert(None): item for item in items}
    for name in names:
        if name not in SPECTRAL:
            continue
        slices = []
        for stamp in ds.time.values:
            scale, offset = _scale_offset(by_time[pd.Timestamp(stamp)], name)
            raw = ds[name].sel(time=stamp)
            slices.append((raw.where(raw != 0) * scale + offset).astype("float32"))
        ds[name] = xr.concat(slices, dim="time")
        ds[name].attrs = {"units": "1", "long_name": f"{name} surface reflectance"}
    return ds


def load_sentinel2(
    bbox: Sequence[float],
    start: str | pd.Timestamp,
    end: str | pd.Timestamp,
    bands: Sequence[str] = ("red", "green", "blue", "nir"),
    *,
    level: str = "l2a",
    max_cloud: float | None = None,
    resolution: float | None = None,
    crs: str | None = None,
    reflectance: bool = False,
    lazy: bool = False,
    catalog: Any = None,
) -> xr.Dataset:
    """Read Sentinel-2 L2A bands for a box and a time range.

    Args:
        bbox: ``(west, south, east, north)`` in degrees.
        start: First acquisition time (inclusive).
        end: Last acquisition time.
        bands: Band names (``B04``) or Earth Search asset names (``red``, ``scl``, ...).
        level: ``"l2a"`` only; ``"l1c"`` raises (see the module docstring).
        max_cloud: Keep scenes with scene cloud cover below this percentage.
        resolution: Output pixel size in the output CRS units (metres for UTM); default is
            the finest band's native size.
        crs: Output CRS; default is the scenes' UTM zone.
        reflectance: Return spectral bands as float32 reflectance (the catalogued scale and
            offset applied, nodata NaN) instead of the stored integers.
        lazy: Return dask arrays that read on compute (no retry around those reads).
        catalog: A ``pystac_client.Client``-like object, for tests.

    Returns:
        A dataset with ``time``, ``y`` and ``x`` and one variable per band. ``time`` is each
        scene's acquisition time, so overlapping scenes of one day are separate slices.

    Raises:
        NotImplementedError: For ``level="l1c"``.
        LookupError: When no scene matches.
    """
    if str(level).lower() != "l2a":
        raise NotImplementedError(
            "only Sentinel-2 L2A is offered: L1C exists only as JPEG2000 in a requester-pays "
            "bucket, so there is no anonymous cloud-native source"
        )
    import odc.stac
    import rasterio

    names = band_names(bands)
    items = search_items(bbox, start, end, max_cloud=max_cloud, catalog=catalog)
    if not items:
        raise LookupError(f"no Sentinel-2 L2A scenes for {tuple(bbox)} from {start} to {end}")
    logger.info(f"sentinel2: {len(items)} scenes for {tuple(bbox)}")
    kwargs = {"bands": names, "bbox": tuple(bbox), "groupby": "id", "chunks": {}}
    if resolution is not None:
        kwargs["resolution"] = resolution
    if crs is not None:
        kwargs["crs"] = crs

    def build() -> xr.Dataset:
        ds = odc.stac.load(items, **kwargs)
        if reflectance:
            ds = _to_reflectance(ds, items, names)
        return ds if lazy else ds.load()

    env = {
        "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR",
        "GDAL_HTTP_MAX_RETRY": "4",
        "GDAL_HTTP_RETRY_DELAY": "1",
        "AWS_NO_SIGN_REQUEST": "YES",
        "CPL_VSIL_CURL_ALLOWED_EXTENSIONS": ".tif",
    }
    with rasterio.Env(**env):
        ds = _retry(build, STAC_URL)
    years = sorted({str(pd.Timestamp(item.datetime).year) for item in items})
    ds.attrs.update(
        {
            "title": "Sentinel-2 L2A (Earth Search COGs)",
            "source": f"{STAC_URL}, collection {COLLECTION}",
            "level": "L2A",
            "license": LICENSE,
            "attribution": ATTRIBUTION.format(years=", ".join(years)),
            "stac_items": [item.id for item in items],
            "reflectance": bool(reflectance),
        }
    )
    return ds


__all__ = ["load_sentinel2", "search_items", "band_names", "BAND_ALIASES"]
