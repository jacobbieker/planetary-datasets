"""Sentinel-1 radiometrically terrain-corrected (RTC) SAR, read in place from Planetary Computer.

The Planetary Computer ``sentinel-1-rtc`` collection holds ESA Sentinel-1 IW GRD scenes
terrain-corrected by Catalyst to gamma-naught (linear power, 10 m, VV and VH, float32,
nodata -32768) as Cloud-Optimized GeoTIFFs in Azure blob storage, from 2014 to within about a day
of acquisition. Nothing is copied: :func:`search` returns one row per scene with its footprint,
time, orbit and plain asset links (an index only, cached in memory per query), and :func:`read`
range-reads just the pixels of a box.

Access: the STAC API is anonymous. The blob COGs need a short-lived SAS token that the platform
hands out today to anyone without an account (``/api/sas/v1/token/<account>/<container>``). That
is not guaranteed: Planetary Computer documents accounts and rate limits, so the endpoint may
start refusing anonymous callers, in which case :func:`sas_token` raises a clear error. The token
is fetched on demand, kept in memory until shortly before it expires, appended to a link only at
read time, and never logged, stored in an index, put in array attributes or left in an error
message (see :func:`scrub`).

Licence: the collection declares CC-BY-4.0 (``license`` in its STAC record). The scenes derive
from ESA Sentinel-1 GRD products, whose Legal Notice
(https://sentinels.copernicus.eu/documents/247904/690755/Sentinel_Data_Legal_Notice) asks for
"Copernicus Sentinel data [Year]" and, for modified data, "Contains modified Copernicus Sentinel
data [Year]"; terrain-corrected pixels are modified, so arrays carry the second form with the
scene's year, plus the processing credit to Catalyst and the Microsoft Planetary Computer.

Environment: ``pystac-client`` and ``rasterio``; no credentials.
"""

from __future__ import annotations

import contextlib
import json
import logging
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Sequence

import numpy as np
import pandas as pd
import rasterio
import xarray as xr
from loguru import logger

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
BANDS = ("vv", "vh", "hh", "hv")
TOKEN_MARGIN_S = 300.0
CACHE_TTL_S = 900.0
CACHE_MAX = 32
FRESH_DAYS = 1
SAS_FIELD = re.compile(
    r"(?<![A-Za-z])(sig|st|se|sp|sv|sr|skoid|sktid|skt|ske|sks|skv)(=|%3[Dd])[^&\s'\"]+"
)
BLOB_URL = re.compile(r"(https?://[^\s'\"?]*\.blob\.core\.windows\.net/[^\s'\"?]*)\?[^\s'\"]*")

_TOKENS: dict[tuple[str, str], tuple[str, float]] = {}
_SEARCHES: dict[tuple, tuple[float, pd.DataFrame]] = {}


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
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            body = json.load(response)
    except urllib.error.URLError as exc:
        raise RuntimeError(
            f"Planetary Computer refused or failed to issue an anonymous SAS token for "
            f"{account}/{container} ({exc}); it may now require an account"
        ) from None
    _TOKENS[key] = (body["token"], pd.Timestamp(body["msft:expiry"]).timestamp())
    return body["token"]


def scrub(text: str) -> str:
    """``text`` without SAS tokens.

    Drops the query string of any Azure blob URL, then any cached token (also percent-encoded or
    decoded) and any remaining SAS field such as ``sig=`` or ``st=``.
    """
    text = BLOB_URL.sub(r"\1", text)
    for token, _ in _TOKENS.values():
        for variant in {token, urllib.parse.quote(token, safe=""), urllib.parse.unquote(token)}:
            if variant:
                text = text.replace(variant, "<redacted>")
    return SAS_FIELD.sub(lambda m: f"{m.group(1)}{m.group(2)}<redacted>", text)


class _ScrubFilter(logging.Filter):
    """Logging filter that removes SAS tokens from every record it sees."""

    def filter(self, record: logging.LogRecord) -> bool:
        """Rewrite the record's message in place and keep it."""
        record.msg = scrub(record.getMessage())
        record.args = ()
        return True


@contextlib.contextmanager
def quiet_gdal():
    """GDAL debug output off and every ``rasterio`` log record scrubbed for the block."""
    scrubber = _ScrubFilter()
    names = ["rasterio"] + [n for n in logging.root.manager.loggerDict if n.startswith("rasterio.")]
    loggers = [logging.getLogger(n) for n in names]
    for logger_ in loggers:
        logger_.addFilter(scrubber)
    try:
        with rasterio.Env(CPL_DEBUG="OFF", CPL_CURL_VERBOSE="NO"):
            yield
    finally:
        for logger_ in loggers:
            logger_.removeFilter(scrubber)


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
    ``east`` and ``north``, ``crs``, ``orbit_state``, ``relative_orbit``, ``platform``, ``pols``
    (the polarisations with an asset, such as ``vv+vh`` or ``hh+hv``) and one plain, unsigned
    ``href_<pol>`` per polarisation. Scenes without a ``proj:code`` or without any polarisation
    asset are skipped (counted in ``frame.attrs["skipped"]``). Each query is cached for
    ``CACHE_TTL_S`` seconds, at most ``CACHE_MAX`` queries are kept, and a query whose end is
    within a day of now is never cached or served from the cache, since new scenes keep arriving.
    ``client`` is a ``pystac_client.Client`` (made on demand). A copy is returned.
    """
    _cog.check_bbox(bbox)
    key = (tuple(bbox), start, end, limit)
    now = time.time()
    end_time = pd.Timestamp(end)
    if end_time.tzinfo is None:
        end_time = end_time.tz_localize("UTC")
    fresh = end_time.timestamp() >= now - FRESH_DAYS * 86400.0
    cached = _SEARCHES.get(key)
    if cached is not None and not fresh and now - cached[0] < CACHE_TTL_S:
        return cached[1].copy()
    if client is None:
        from planetary_datasets.common.stac_client import open_client

        client = open_client(STAC_URL)
    found = client.search(
        collections=[COLLECTION], bbox=list(bbox), datetime=f"{start}/{end}", max_items=limit
    )
    rows, skipped = [], 0
    for item in found.items():
        props = item.properties
        pols = [b for b in BANDS if b in item.assets]
        if not props.get("proj:code") or not pols:
            skipped += 1
            continue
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
                "pols": "+".join(pols),
                **{f"href_{b}": item.assets[b].href for b in pols},
            }
        )
    if skipped:
        logger.warning(f"sentinel-1 rtc: {skipped} scene(s) without proj:code or assets skipped")
    columns = ["id", "datetime", "west", "south", "east", "north", "crs", "pols"]
    frame = pd.DataFrame(rows) if rows else pd.DataFrame(columns=columns)
    if rows:
        frame = frame.sort_values("datetime").reset_index(drop=True)
    frame.attrs["skipped"] = skipped
    if not fresh:
        if len(_SEARCHES) >= CACHE_MAX:
            _SEARCHES.pop(next(iter(_SEARCHES)))
        _SEARCHES[key] = (now, frame)
    return frame.copy()


def read(
    bbox: Sequence[float],
    scene: pd.Series,
    bands: Sequence[str] | None = None,
    sign: bool = True,
) -> xr.DataArray:
    """One scene's ``bands`` over ``bbox`` as a ``(band, y, x)`` float32 gamma-naught array.

    ``scene`` is a row of :func:`search`; ``bands`` defaults to the scene's own polarisations
    (``pols``). Values are linear power; nodata is NaN. With ``sign`` the links get the
    container's SAS token (False for local files). A failed read raises ``RuntimeError`` naming
    the unsigned link only; the token is scrubbed from the message and the original exception
    is not chained.
    """
    _cog.check_bbox(bbox)
    if bands is None:
        bands = scene["pols"].split("+")
    unknown = [b for b in bands if b not in BANDS or pd.isna(scene.get(f"href_{b}"))]
    if unknown:
        raise ValueError(f"scene {scene['id']} has no bands {unknown}")
    bounds = _cog.query_bounds(bbox, scene["crs"])
    layers, transform = [], None
    for band in bands:
        href = scene[f"href_{band}"]
        failure = None
        try:
            with quiet_gdal():
                data, transform = _cog.read_window(
                    [signed(href) if sign else href],
                    bounds,
                    nodata=NODATA,
                    dtype="float32",
                    res=RESOLUTION,
                )
        except Exception as exc:
            failure = f"{type(exc).__name__}: {scrub(str(exc))}"
        if failure is not None:
            raise RuntimeError(f"could not read {band} of scene {scene['id']} at {href}: {failure}")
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
