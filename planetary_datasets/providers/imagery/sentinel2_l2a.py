"""Sentinel-2 L2A scenes, searched and read in place from the Element84 Earth Search COGs.

Earth Search (https://earth-search.aws.element84.com/v1, collection ``sentinel-2-l2a``) is an
anonymous STAC API over the Sentinel-2 L2A Cloud-Optimized GeoTIFFs in the open
``sentinel-cogs`` bucket on AWS (us-west-2): global, 2015 to now, 10/20/60 m, one scene per
granule and date. Nothing is copied: ``search`` returns one row per scene, and ``read`` range-reads
just the window of each band COG that covers a box.

Reflectance is scaled from each asset's ``raster:bands`` metadata (scale 0.0001 and, for
processing baselines 04.00 and later, offset -0.1, as published); 0 is nodata and becomes NaN. The
scene classification layer ``scl`` is returned as float32 codes (nodata 0 becomes
NaN), not scaled. Bands of
20 m and 60 m are resampled to the 10 m grid by nearest neighbour.

Licence: the collection's licence is "proprietary" and links the Legal Notice on the Use of
Copernicus Sentinel Data and Service Information
(https://sentinels.copernicus.eu/documents/247904/690755/Sentinel_Data_Legal_Notice), which
grants free, full and open access including adaptation and modification. It asks for "Copernicus
Sentinel data [Year]" where data are distributed or communicated, and "Contains modified
Copernicus Sentinel data [Year]" where they have been adapted or modified; the reflectance
arrays read here are modified, so they carry the second form with the scene's year.

Environment: ``pystac-client`` and ``rasterio``; no credentials. Planetary Computer
is not used (it needs signed asset URLs).
"""

from __future__ import annotations

from collections.abc import Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers.imagery import _cog

STAC_URL = "https://earth-search.aws.element84.com/v1"
COLLECTION = "sentinel-2-l2a"
LICENSE = "Legal Notice on the Use of Copernicus Sentinel Data and Service Information"
LICENSE_URL = "https://sentinels.copernicus.eu/documents/247904/690755/Sentinel_Data_Legal_Notice"
RESOLUTION = 10.0
ASSETS = {
    "B02": "blue",
    "B03": "green",
    "B04": "red",
    "B05": "rededge1",
    "B06": "rededge2",
    "B07": "rededge3",
    "B08": "nir",
    "B8A": "nir08",
    "B11": "swir16",
    "B12": "swir22",
    "SCL": "scl",
}


def attribution(year: int) -> str:
    """The notice for modified Sentinel data, as the Copernicus legal notice words it."""
    return f"Contains modified Copernicus Sentinel data {year}"


def search(
    bbox: Sequence[float],
    start: str | pd.Timestamp,
    end: str | pd.Timestamp,
    max_cloud: float = 100.0,
    limit: int = 200,
    client=None,
) -> pd.DataFrame:
    """Scenes whose footprint meets ``bbox`` (west, south, east, north) from ``start`` to ``end``.

    Columns: ``id``, ``datetime``, ``cloud_cover`` (percent), ``crs``, ``mgrs`` (grid code),
    ``baseline`` and a ``href_<band>`` plus ``scale_<band>`` and ``offset_<band>`` for every band
    the scene has (bands as in :data:`ASSETS`). Sorted by time. ``client`` may be any object with
    a ``search`` method like ``pystac_client.Client`` (default: Earth Search, anonymous).
    """
    _cog.check_bbox(bbox)
    if client is None:
        from pystac_client import Client

        client = Client.open(STAC_URL)
    interval = f"{pd.Timestamp(start):%Y-%m-%d}/{pd.Timestamp(end):%Y-%m-%d}"
    found = client.search(
        collections=[COLLECTION],
        bbox=list(bbox),
        datetime=interval,
        query={"eo:cloud_cover": {"lte": max_cloud}},
        max_items=limit,
    )
    rows = []
    for item in found.items():
        row = {
            "id": item.id,
            "datetime": pd.Timestamp(item.datetime).tz_convert("UTC").tz_localize(None),
            "cloud_cover": item.properties.get("eo:cloud_cover"),
            "crs": item.properties.get("proj:code"),
            "mgrs": item.properties.get("grid:code"),
            "baseline": item.properties.get("s2:processing_baseline"),
        }
        for band, key in ASSETS.items():
            asset = item.assets.get(key)
            if asset is None:
                continue
            info = (asset.extra_fields.get("raster:bands") or [{}])[0]
            row[f"href_{band}"] = asset.href
            row[f"scale_{band}"] = info.get("scale")
            row[f"offset_{band}"] = info.get("offset")
        rows.append(row)
    return (
        pd.DataFrame(rows).sort_values("datetime").reset_index(drop=True)
        if rows
        else (pd.DataFrame(columns=["id", "datetime", "cloud_cover", "crs", "mgrs", "baseline"]))
    )


def reflectance_offset(scene: pd.Series, band: str) -> float:
    """The band's additive offset: the published one, else from the processing baseline.

    Baselines 04.00 and later add -0.1 to the scaled value. A scene with neither the offset nor
    a baseline raises, since guessing 0 would shift every reflectance silently.
    """
    offset = scene.get(f"offset_{band}")
    if not pd.isna(offset):
        return float(offset)
    baseline = scene.get("baseline")
    if baseline is None or pd.isna(baseline):
        raise ValueError(f"scene {scene['id']} has neither an offset for {band} nor a baseline")
    return -0.1 if float(str(baseline)) >= 4.0 else 0.0


def read(
    bbox: Sequence[float], scene: pd.Series, bands: Sequence[str] = ("B04", "B03", "B02")
) -> xr.DataArray:
    """One scene's ``bands`` over ``bbox`` as a ``(band, y, x)`` float32 array on the 10 m grid.

    ``scene`` is a row of :func:`search`. Reflectance bands are scaled by the asset's scale and
    offset, with nodata (0) as NaN; ``SCL`` is returned as float32 codes with NaN for nodata.
    Windows are read from the scene's COGs by HTTP range requests.
    """
    unknown = [b for b in bands if b not in ASSETS or f"href_{b}" not in scene.index]
    if unknown:
        raise ValueError(f"scene {scene['id']} has no bands {unknown}")
    bounds = _cog.query_bounds(bbox, scene["crs"])
    layers, transform = [], None
    for band in bands:
        href = scene[f"href_{band}"]
        dtype = "uint8" if band == "SCL" else "uint16"
        data, transform = _cog.read_window([href], bounds, nodata=0, dtype=dtype, res=RESOLUTION)
        raw = data[0]
        if band == "SCL":
            layers.append(np.where(raw == 0, np.nan, raw.astype("float32")))
            continue
        scale = scene.get(f"scale_{band}")
        scale = 0.0001 if pd.isna(scale) else float(scale)
        offset = reflectance_offset(scene, band)
        layers.append(np.where(raw == 0, np.nan, raw.astype("float32") * scale + offset))
    array = np.stack(layers).astype("float32")
    y, x = _cog.grid(transform, *array.shape[1:])
    year = pd.Timestamp(scene["datetime"]).year
    return xr.DataArray(
        array,
        dims=("band", "y", "x"),
        coords={"band": list(bands), "y": y, "x": x},
        name="reflectance",
        attrs={
            "crs": scene["crs"],
            "scene": scene["id"],
            "datetime": str(scene["datetime"]),
            "units": "surface reflectance (SCL: class code)",
            "license": LICENSE,
            "license_url": LICENSE_URL,
            "attribution": attribution(year),
            "source_url": STAC_URL,
        },
    )
