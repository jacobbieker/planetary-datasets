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

from planetary_datasets.common.download import with_retries

STAC_URL = "https://earth-search.aws.element84.com/v1"
COLLECTION = "sentinel-2-l2a"
USER_AGENT = "planetary-datasets-sentinel2-reader"
ATTEMPTS = 4
#: Largest eager result, in bytes.
MAX_EAGER_BYTES = 4 * 2**30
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
    from planetary_datasets.common.stac_client import open_client

    return open_client(url, headers={"User-Agent": USER_AGENT})


def _utc(value: str | pd.Timestamp) -> pd.Timestamp:
    """``value`` as a timezone-aware UTC timestamp (naive input is taken as UTC)."""
    stamp = pd.Timestamp(value)
    return stamp.tz_localize("UTC") if stamp.tzinfo is None else stamp.tz_convert("UTC")


def _interval(start: str | pd.Timestamp, end: str | pd.Timestamp) -> str:
    """The STAC ``datetime`` interval; a date-only ``end`` includes that whole day."""
    last = _utc(end)
    date_only = (isinstance(end, str) and len(end.strip()) == 10) or (
        not isinstance(end, str) and last == last.normalize() and pd.Timestamp(end).tzinfo is None
    )
    if date_only:
        last = last + pd.Timedelta(days=1) - pd.Timedelta(seconds=1)
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    return f"{_utc(start).strftime(fmt)}/{last.strftime(fmt)}"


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
    interval = _interval(start, end)

    def once():
        client = catalog if catalog is not None else _open_catalog()
        found = client.search(
            collections=[COLLECTION], bbox=list(bbox), datetime=interval, query=query
        )
        return list(found.items())

    items = _retry(once, STAC_URL)
    return sorted(items, key=lambda item: (item.datetime, item.id))


GDAL_OPTIONS = {
    "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR",
    "GDAL_HTTP_MAX_RETRY": "4",
    "GDAL_HTTP_RETRY_DELAY": "1",
    "CPL_VSIL_CURL_ALLOWED_EXTENSIONS": ".tif",
}
S3_HTTPS = "https://{bucket}.s3.us-west-2.amazonaws.com/{key}"


def gdal_env():
    """A scoped GDAL environment (HTTP retries, no directory listing) for reading the COGs.

    Nothing is set process-wide and no credentials are touched: the COGs are plain public
    HTTPS objects, so no anonymous-access flag is needed either. ``load_sentinel2`` uses it
    for eager loads; wrap the ``compute`` of a ``lazy=True`` result in it to get the same
    retries (it is thread-local, so it must surround the compute call itself).
    """
    import rasterio

    return rasterio.Env(**GDAL_OPTIONS)


def _https_hrefs(items: list) -> list:
    """The items with any ``s3://`` asset href turned into the public HTTPS URL.

    Earth Search already lists HTTPS hrefs for L2A; this keeps anonymous access independent
    of any AWS signing state in the process.
    """
    for item in items:
        for asset in item.assets.values():
            if asset.href.startswith("s3://"):
                bucket, _, key = asset.href.removeprefix("s3://").partition("/")
                asset.href = S3_HTTPS.format(bucket=bucket, key=key)
    return items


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

    result = with_retries(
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
    """Apply each scene's catalogued scale/offset to the spectral bands; nodata becomes NaN.

    ``ds`` holds one time slice per item, in the order of ``items`` (odc-stac keeps the input
    order with ``groupby="id"``), so the pairing is by position: scenes sharing a timestamp
    or mixing processing baselines each get their own scale and offset.
    """
    if ds.sizes["time"] != len(items):
        raise RuntimeError("odc-stac returned a different number of slices than scenes")
    for name in names:
        if name not in SPECTRAL:
            continue
        slices = []
        for position, item in enumerate(items):
            scale, offset = _scale_offset(item, name)
            raw = ds[name].isel(time=position)
            slices.append((raw.where(raw != 0) * scale + offset).astype("float32"))
        ds[name] = xr.concat(slices, dim="time", coords="minimal", compat="override")
        ds[name].attrs = {"units": "1", "long_name": f"{name} surface reflectance"}
    return ds


def _mask_nodata(ds: xr.Dataset, names: list[str]) -> xr.Dataset:
    """Turn the catalogue's nodata value 0 into NaN (float32) in the bands still integer."""
    for name in names:
        if ds[name].dtype.kind in "iu":
            attrs = {k: v for k, v in ds[name].attrs.items() if k != "nodata"}
            ds[name] = ds[name].where(ds[name] != 0).astype("float32")
            ds[name].attrs = attrs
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
    mask_nodata: bool = True,
    lazy: bool = False,
    max_bytes: int = MAX_EAGER_BYTES,
    catalog: Any = None,
) -> xr.Dataset:
    """Read Sentinel-2 L2A bands for a box and a time range.

    Args:
        bbox: ``(west, south, east, north)`` in degrees.
        start: First acquisition time (inclusive; naive times are UTC).
        end: Last acquisition time (inclusive). A date-only value, or a naive timestamp at
            exactly midnight, is treated as date-only and includes that whole day.
        bands: Band names (``B04``) or Earth Search asset names (``red``, ``scl``, ...).
        level: ``"l2a"`` only; ``"l1c"`` raises (see the module docstring).
        max_cloud: Keep scenes with scene cloud cover below this percentage.
        resolution: Output pixel size in the output CRS units (metres for UTM); default is
            the finest band's native size.
        crs: Output CRS; default is the scenes' UTM zone.
        reflectance: Return spectral bands as float32 reflectance (the catalogued scale and
            offset applied, nodata NaN) instead of the stored integers.
        mask_nodata: Turn the nodata value 0 into NaN (integer bands become float32, so a
            zero is never mistaken for data). False returns the stored integers, whose
            ``nodata`` attribute is 0.
        lazy: Return dask arrays that read on compute, without retries unless the compute
            runs inside :func:`gdal_env`.
        max_bytes: Largest eager result (as returned, in bytes); bigger requests raise and
            should use ``lazy=True`` or a smaller box.
        catalog: A ``pystac_client.Client``-like object, for tests.

    Returns:
        A dataset with ``time``, ``y`` and ``x`` and one variable per band. There is one slice
        per scene, ordered by acquisition time then scene id, so scenes of one datatake share
        a ``time`` value and are told apart by the ``stac_item`` coordinate. Scenes in
        different UTM zones are resampled onto one grid (the most common zone unless
        ``crs`` is given).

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

    names = band_names(bands)
    items = search_items(bbox, start, end, max_cloud=max_cloud, catalog=catalog)
    if not items:
        raise LookupError(f"no Sentinel-2 L2A scenes for {tuple(bbox)} from {start} to {end}")
    logger.info(f"sentinel2: {len(items)} scenes for {tuple(bbox)}")
    kwargs = {
        "bands": names,
        "bbox": tuple(bbox),
        "groupby": "id",
        "chunks": {},
        "preserve_original_order": True,
    }
    if resolution is not None:
        kwargs["resolution"] = resolution
    if crs is not None:
        kwargs["crs"] = crs
    items = _https_hrefs(items)

    def build() -> xr.Dataset:
        ds = odc.stac.load(items, **kwargs)
        ds = ds.assign_coords(stac_item=("time", [item.id for item in items]))
        if reflectance:
            ds = _to_reflectance(ds, items, names)
        if mask_nodata or reflectance:
            ds = _mask_nodata(ds, names)
        if not lazy:
            if ds.nbytes > max_bytes:
                raise ValueError(
                    f"the result would be {ds.nbytes / 2**30:.1f} GiB (limit "
                    f"{max_bytes / 2**30:.1f} GiB); use lazy=True or a smaller box"
                )
            ds = ds.load()
        return ds

    with gdal_env():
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
            "nodata_masked": bool(mask_nodata or reflectance),
        }
    )
    return ds


__all__ = ["load_sentinel2", "search_items", "band_names", "BAND_ALIASES"]
