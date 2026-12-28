"""Sentinel-1 radiometrically terrain-corrected (RTC) SAR, read in place from Planetary Computer.

The Planetary Computer ``sentinel-1-rtc`` collection holds ESA Sentinel-1 IW GRD scenes
terrain-corrected by Catalyst to gamma-naught (linear power, 10 m, VV and VH, float32,
nodata -32768) as Cloud-Optimized GeoTIFFs in Azure blob storage, from 2014 to within about a day
of acquisition. Nothing is copied: :func:`search` returns one row per scene with its footprint,
time, orbit and plain asset links (an index only, cached in memory per query), and :func:`read`
range-reads just the pixels of a box.

Access: the STAC API is anonymous. The blob COGs need a short-lived SAS token that the platform
hands out to anyone without an account (``/api/sas/v1/token/<account>/<container>``). It is
fetched on demand, kept in memory until shortly before it expires, appended to a link only at read
time, and never logged, stored in an index or put in array attributes.

Licence: the collection declares CC-BY-4.0 (``license`` in its STAC record). The scenes derive
from ESA Sentinel-1 GRD products, whose Legal Notice
(https://sentinels.copernicus.eu/documents/247904/690755/Sentinel_Data_Legal_Notice) asks for
"Copernicus Sentinel data [Year]" and, for modified data, "Contains modified Copernicus Sentinel
data [Year]"; terrain-corrected pixels are modified, so arrays carry the second form with the
scene's year, plus the processing credit to Catalyst and the Microsoft Planetary Computer.

Environment: ``pystac-client`` and ``rasterio``; no credentials.
"""

from __future__ import annotations

import json
import time
import urllib.request
from collections.abc import Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers.imagery import _cog

STAC_URL = "https://planetarycomputer.microsoft.com/api/stac/v1"
TOKEN_URL = "https://planetarycomputer.microsoft.com/api/sas/v1/token/{account}/{container}"
COLLECTION = "sentinel-1-rtc"
ACCOUNT, CONTAINER = "sentinel1euwestrtc", "sentinel1-grd-rtc"
LICENSE = "CC-BY-4.0"
LEGAL_NOTICE_URL = (
    "https://sentinels.copernicus.eu/documents/247904/690755/Sentinel_Data_Legal_Notice"
)
USER_AGENT = "planetary-datasets (sentinel1-rtc reader)"
RESOLUTION = 10.0
NODATA = -32768.0
BANDS = ("vv", "vh")
TOKEN_MARGIN_S = 300.0

_TOKENS: dict[tuple[str, str], tuple[str, float]] = {}
_SEARCHES: dict[tuple, pd.DataFrame] = {}


def sas_token(account: str = ACCOUNT, container: str = CONTAINER) -> str:
    """The anonymous SAS query string for a container, cached until shortly before expiry."""
    key = (account, container)
    token, expires = _TOKENS.get(key, ("", 0.0))
    if time.time() < expires - TOKEN_MARGIN_S:
        return token
    request = urllib.request.Request(
        TOKEN_URL.format(account=account, container=container),
        headers={"User-Agent": USER_AGENT},
    )
    with urllib.request.urlopen(request, timeout=60) as response:
        body = json.load(response)
    _TOKENS[key] = (body["token"], pd.Timestamp(body["msft:expiry"]).timestamp())
    return body["token"]


def signed(href: str) -> str:
    """``href`` with the container's SAS token appended (never log or store the result)."""
    return f"{href}?{sas_token()}"


def search(
    bbox: Sequence[float],
    start: str,
    end: str,
    limit: int = 200,
    client=None,
) -> pd.DataFrame:
    """Scenes meeting ``bbox`` (west, south, east, north, degrees) between ``start`` and ``end``.

    One row per scene with ``id``, ``datetime``, the footprint box as ``west``, ``south``,
    ``east`` and ``north``, ``crs``, ``orbit_state``, ``relative_orbit``, ``platform`` and
    ``href_vv`` and ``href_vh`` (plain, unsigned links). Results are kept in memory for the life
    of the process, per query. ``client`` is a ``pystac_client.Client`` (made on demand).
    """
    _cog.check_bbox(bbox)
    key = (tuple(bbox), start, end, limit)
    if key in _SEARCHES:
        return _SEARCHES[key]
    if client is None:
        import pystac_client

        client = pystac_client.Client.open(STAC_URL)
    found = client.search(
        collections=[COLLECTION], bbox=list(bbox), datetime=f"{start}/{end}", max_items=limit
    )
    rows = []
    for item in found.items():
        props = item.properties
        west, south, east, north = item.bbox
        rows.append(
            {
                "id": item.id,
                "datetime": pd.Timestamp(item.datetime),
                "west": west,
                "south": south,
                "east": east,
                "north": north,
                "crs": props["proj:code"],
                "orbit_state": props.get("sat:orbit_state"),
                "relative_orbit": props.get("sat:relative_orbit"),
                "platform": props.get("platform"),
                **{f"href_{b}": item.assets[b].href for b in BANDS if b in item.assets},
            }
        )
    columns = ["id", "datetime", "west", "south", "east", "north", "crs"]
    frame = pd.DataFrame(rows) if rows else pd.DataFrame(columns=columns)
    if rows:
        frame = frame.sort_values("datetime").reset_index(drop=True)
    _SEARCHES[key] = frame
    return frame


def read(
    bbox: Sequence[float], scene: pd.Series, bands: Sequence[str] = BANDS, sign: bool = True
) -> xr.DataArray:
    """One scene's ``bands`` over ``bbox`` as a ``(band, y, x)`` float32 gamma-naught array.

    ``scene`` is a row of :func:`search`. Values are linear power; nodata is NaN. With
    ``sign`` the links get the container's SAS token (False for local files).
    """
    _cog.check_bbox(bbox)
    unknown = [b for b in bands if b not in BANDS or f"href_{b}" not in scene.index]
    if unknown:
        raise ValueError(f"scene {scene['id']} has no bands {unknown}")
    bounds = _cog.query_bounds(bbox, scene["crs"])
    layers, transform = [], None
    for band in bands:
        href = scene[f"href_{band}"]
        data, transform = _cog.read_window(
            [signed(href) if sign else href], bounds, nodata=NODATA, dtype="float32", res=RESOLUTION
        )
        layers.append(np.where(data[0] == NODATA, np.nan, data[0]))
    array = np.stack(layers).astype("float32")
    y, x = _cog.grid(transform, *array.shape[1:])
    year = pd.Timestamp(scene["datetime"]).year
    return xr.DataArray(
        array,
        dims=("band", "y", "x"),
        coords={"band": list(bands), "y": y, "x": x},
        name="gamma0",
        attrs={
            "crs": scene["crs"],
            "scene": scene["id"],
            "datetime": str(scene["datetime"]),
            "units": "gamma naught, linear power",
            "license": LICENSE,
            "license_url": LEGAL_NOTICE_URL,
            "attribution": (
                f"Contains modified Copernicus Sentinel data {year}; radiometric terrain "
                "correction by Catalyst, via the Microsoft Planetary Computer"
            ),
            "source_url": f"{STAC_URL}/collections/{COLLECTION}",
        },
    )
