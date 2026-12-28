"""Daily MODIS snow cover (MOD10A1 / MYD10A1 v061, 500 m) reduced to a 0.05 degree grid.

The 500 m NDSI snow cover tiles (sinusoidal grid) are copied from the Microsoft Planetary
Computer using only its anonymous SAS token endpoint (no account, no key) and reduced, tile by
tile, to cell statistics on a global regular latitude/longitude grid of 0.05 degrees (about
5.5 km). Raw rasters are not stored. Each cell carries the land-pixel count, the fraction of
clear-sky land pixels that are snow covered, their mean NDSI, and the clear and cloud
fractions of the land pixels. Terra (MOD10A1) and Aqua (MYD10A1) are kept apart on the
``platform`` dimension.

Pixel classes of ``NDSI_Snow_Cover``: 0-100 NDSI snow cover (a clear land observation; 0 is
snow free), 200 missing, 201 no decision, 211 night, 237 inland water, 239 ocean, 250 cloud,
254 detector saturated, 255 fill. Land pixels are every class except 237, 239 and 255; the
observable land pixels, the denominator of ``clear_fraction`` and ``cloud_fraction``, leave out
night (211) and saturated (254) as well.

Licence: NASA MODIS data are open ("NASA EOSDIS data are free of use restrictions"); the
Planetary Computer catalogue lists the collection as ``proprietary`` only as a placeholder.
Cite the product (see :data:`CITATION`).
"""

from __future__ import annotations

import pathlib
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import _with_retries

PC_STAC = "https://planetarycomputer.microsoft.com/api/stac/v1"
PC_SAS = "https://planetarycomputer.microsoft.com/api/sas/v1/token"
COLLECTION = "modis-10A1-061"
#: Storage account and container holding the COGs; the SAS token is requested for them.
SAS_ACCOUNT = "modiseuwest"
SAS_CONTAINER = "modis-061-cogs"
ASSET = "NDSI_Snow_Cover"
USER_AGENT = "planetary-datasets (modis snow)"
START = pd.Timestamp("2000-02-24")
PLATFORMS = ("terra", "aqua")
CELL_DEGREES = 0.05
NLAT = 3600
NLON = 7200
EARTH_RADIUS = 6371007.181
FILL = 255
#: Fewest tiles a day may list: one platform covers about 290 land tiles (about 190 at the
#: least, early in the Terra record).
MIN_TILES = 150
#: Inclusive date ranges the archive does not hold (checked against the catalogue listing on
#: 2026-12-27): Terra lists 101 tiles on 2001-06-15 and none until 2001-07-02. These days are
#: skipped; any other day below :data:`MIN_TILES` fails.
KNOWN_GAPS = ((pd.Timestamp("2001-06-15"), pd.Timestamp("2001-07-02")),)
#: Days the catalogue needs to publish a day: on 2026-12-27 the newest listed day was 12-23 and
#: 12-24 was empty, so a day is only fetched once it is more than four days old.
PUBLICATION_LAG = pd.Timedelta(days=4)
#: Land classes that say nothing about sky or snow: night (211) and detector saturated (254).
UNOBSERVABLE = (211, 254)
CITATION = (
    "Hall, D. K. & Riggs, G. A. MODIS/Terra Snow Cover Daily L3 Global 500m SIN Grid, Version 61 "
    "(MOD10A1), https://doi.org/10.5067/MODIS/MOD10A1.061; MODIS/Aqua Snow Cover Daily L3 Global "
    "500m SIN Grid, Version 61 (MYD10A1), https://doi.org/10.5067/MODIS/MYD10A1.061. NASA NSIDC "
    "DAAC. Accessed through the Microsoft Planetary Computer."
)
_TILE = re.compile(r"^(terra|aqua)__h(\d\d)v(\d\d)\.tif$")


class _Signed(str):
    """A URL carrying a SAS token whose ``repr`` never shows the token.

    loguru prints local variables in tracebacks, so a signed URL must not repr as itself.
    """

    def __repr__(self) -> str:
        return f"<signed {str(self).split('?', 1)[0]}>"


class SasTokenCache:
    """Anonymous Planetary Computer SAS token for one container, refreshed before expiry."""

    def __init__(self, account: str = SAS_ACCOUNT, container: str = SAS_CONTAINER):
        """Remember which container the token is for."""
        self.account = account
        self.container = container
        self._token: str | None = None
        self._expires = 0.0
        self._lock = threading.Lock()

    def _fetch(self) -> None:
        resp = requests.get(
            f"{PC_SAS}/{self.account}/{self.container}",
            headers={"User-Agent": USER_AGENT},
            timeout=60,
        )
        resp.raise_for_status()
        body = resp.json()
        self._token = body["token"]
        self._expires = pd.Timestamp(body["msft:expiry"]).tz_convert("UTC").timestamp()

    def sign(self, url: str) -> str:
        """Return ``url`` with a valid token appended.

        A new token is fetched when less than ten minutes of the current one remain.
        """
        with self._lock:
            if self._token is None or time.time() > self._expires - 600:
                self._fetch()
            return _Signed(f"{url}?{self._token}")

    def invalidate(self, signed: str) -> None:
        """Drop the token ``signed`` used, unless another thread has already replaced it."""
        with self._lock:
            if self._token is not None and str(signed).endswith(f"?{self._token}"):
                self._token = None


def list_tiles(day: pd.Timestamp) -> list[tuple[str, int, int, str]]:
    """List ``(platform, h, v, url)`` of every NDSI snow cover tile of ``day``.

    Uses the Planetary Computer STAC search, which needs no authentication.
    """
    start = pd.Timestamp(day).normalize()
    body = {
        "collections": [COLLECTION],
        "datetime": f"{start:%Y-%m-%dT00:00:00Z}/{start:%Y-%m-%dT23:59:59Z}",
        "limit": 500,
    }
    url, tiles = f"{PC_STAC}/search", []
    headers = {"User-Agent": USER_AGENT}
    while url:
        resp = requests.post(url, json=body, headers=headers, timeout=120)
        resp.raise_for_status()
        page = resp.json()
        for feature in page["features"]:
            props = feature["properties"]
            href = feature["assets"][ASSET]["href"]
            tiles.append(
                (
                    props["platform"],
                    int(props["modis:horizontal-tile"]),
                    int(props["modis:vertical-tile"]),
                    href,
                )
            )
        nxt = next((link for link in page.get("links", []) if link["rel"] == "next"), None)
        url = nxt["href"] if nxt else None
        if nxt:
            body = nxt.get("body", body)
    return tiles


class CellAccumulator:
    """Per-platform pixel counts on the global 0.05 degree grid."""

    def __init__(self):
        """Allocate zeroed count grids."""
        shape = (NLAT, NLON)
        self.land = np.zeros(shape, np.uint16)
        self.observable = np.zeros(shape, np.uint16)
        self.clear = np.zeros(shape, np.uint16)
        self.snow = np.zeros(shape, np.uint16)
        self.cloud = np.zeros(shape, np.uint16)
        self.ndsi_sum = np.zeros(shape, np.uint32)
        self.touched = False

    def add_tile(self, values: np.ndarray, transform) -> None:
        """Add one sinusoidal tile of ``NDSI_Snow_Cover`` values."""
        land = ~np.isin(values, (237, 239, 255))
        rows, cols = np.nonzero(land)
        if rows.size == 0:
            return
        x = transform.c + (cols + 0.5) * transform.a
        y = transform.f + (rows + 0.5) * transform.e
        lat = y / EARTH_RADIUS
        lon = np.degrees(x / (EARTH_RADIUS * np.cos(lat)))
        lat_i = np.clip(((np.degrees(lat) + 90.0) / CELL_DEGREES).astype(np.int64), 0, NLAT - 1)
        lon_i = np.clip(((lon + 180.0) / CELL_DEGREES).astype(np.int64), 0, NLON - 1)
        pix = values[rows, cols]
        lat0, lon0 = lat_i.min(), lon_i.min()
        height, width = lat_i.max() - lat0 + 1, lon_i.max() - lon0 + 1
        local = (lat_i - lat0) * width + (lon_i - lon0)
        size = int(height * width)
        is_clear = pix <= 100
        is_snow = is_clear & (pix > 0)
        window = (slice(lat0, lat0 + height), slice(lon0, lon0 + width))
        for grid, weight in (
            (self.land, None),
            (self.observable, ~np.isin(pix, UNOBSERVABLE)),
            (self.clear, is_clear),
            (self.snow, is_snow),
            (self.cloud, pix == 250),
        ):
            counts = np.bincount(local, weights=weight, minlength=size)
            grid[window] += counts.reshape(height, width).astype(grid.dtype)
        ndsi = np.bincount(local, weights=np.where(is_clear, pix, 0), minlength=size)
        self.ndsi_sum[window] += ndsi.reshape(height, width).astype(np.uint32)
        self.touched = True

    def finalize(self) -> dict[str, np.ndarray]:
        """Turn counts into the stored fields (uint8 percent, 255 where undefined)."""
        observable = self.observable.astype(np.float32)
        clear = self.clear.astype(np.float32)
        with np.errstate(invalid="ignore", divide="ignore"):
            out = {
                "snow_cover_fraction": 100.0 * self.snow / clear,
                "mean_ndsi": self.ndsi_sum / clear,
                "clear_fraction": 100.0 * clear / observable,
                "cloud_fraction": 100.0 * self.cloud / observable,
            }
        packed = {}
        for name, field in out.items():
            bad = ~np.isfinite(field)
            packed[name] = np.where(bad, FILL, np.clip(np.rint(field), 0, 100)).astype(np.uint8)
        packed["land_pixel_count"] = self.land
        return packed


class TileDownloadError(RuntimeError):
    """A tile download failed in a way worth retrying; the message never holds a token."""


def _download(
    url: str,
    dest: pathlib.Path,
    tokens: SasTokenCache,
    retries: int = 5,
    backoff: float = 2.0,
) -> pathlib.Path | None:
    """Stream one tile into ``dest``, retrying transient failures.

    Returns None only for a 404. Every other failure is retried and, once the attempts are
    spent, raised as :class:`TileDownloadError`. Nothing logged or raised carries the SAS
    token: the generic ``download_one`` helper logs the full URL, so it is not used here.
    """
    clean = url.split("?", 1)[0]

    def attempt() -> pathlib.Path:
        signed = tokens.sign(url)
        try:
            with requests.get(
                signed, headers={"User-Agent": USER_AGENT}, stream=True, timeout=(30, 120)
            ) as resp:
                status = resp.status_code
                if status == 404:
                    raise FileNotFoundError(clean)
                if status == 403:
                    tokens.invalidate(signed)
                if status >= 400:
                    raise TileDownloadError(f"HTTP {status} for {clean}")
                part = dest.with_suffix(".part")
                with open(part, "wb") as out:
                    for block in resp.iter_content(1 << 20):
                        out.write(block)
                part.replace(dest)
                return dest
        except requests.RequestException as exc:
            raise TileDownloadError(f"{type(exc).__name__} for {clean}") from None

    return _with_retries(attempt, clean, retries=retries, backoff=backoff)


def _today() -> pd.Timestamp:
    """Today's date in UTC (a seam for tests)."""
    return pd.Timestamp.now(tz="UTC").tz_localize(None).normalize()


class ModisSnowProvider(BaseProvider):
    """Daily MODIS snow cover reduced to a global 0.05 degree grid (Terra and Aqua)."""

    name = "modis-snow"
    append_dim = "time"
    store_prefix = "bkr/obs/modis_snow_v2.icechunk"
    encoding_overrides = {
        name: {"_FillValue": FILL}
        for name in ("snow_cover_fraction", "mean_ndsi", "clear_fraction", "cloud_fraction")
    }
    alignment_coords = ("latitude", "longitude", "platform")
    #: Workers downloading tiles in parallel.
    download_workers = 2

    def __init__(self, config=None):
        """Create a provider with its own SAS token cache."""
        super().__init__(config)
        self.tokens = SasTokenCache()

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download every snow cover tile of the day.

        Days in :data:`KNOWN_GAPS` and days newer than today minus :data:`PUBLICATION_LAG`
        return nothing (skipped, so they are not stored and are retried later).

        Raises:
            RuntimeError: When the catalogue lists fewer than :data:`MIN_TILES` tiles for the
                day (a listing failure) or any listed tile is missing.
        """
        day = pd.Timestamp(it).normalize()
        if day < START:
            return []
        if any(first <= day <= last for first, last in KNOWN_GAPS):
            logger.warning(f"{self.name}: {day:%Y-%m-%d} is in a known archive gap, skipping")
            return []
        if day > _today() - PUBLICATION_LAG:
            logger.warning(f"{self.name}: {day:%Y-%m-%d} is not published yet, deferring")
            return []
        tiles = list_tiles(it)
        if len(tiles) < MIN_TILES:
            raise RuntimeError(
                f"{self.name}: only {len(tiles)} tiles listed for {pd.Timestamp(it):%Y-%m-%d} "
                f"(expected at least {MIN_TILES}); the day is not published or the listing failed"
            )
        root = pathlib.Path(temp_dir)

        def one(tile):
            platform, h, v, url = tile
            return _download(url, root / f"{platform}__h{h:02d}v{v:02d}.tif", self.tokens)

        with ThreadPoolExecutor(self.download_workers) as pool:
            paths = [p for p in pool.map(one, tiles) if p is not None]
        if len(paths) < len(tiles):
            raise RuntimeError(
                f"{self.name}: {len(tiles) - len(paths)} of {len(tiles)} tiles of "
                f"{pd.Timestamp(it):%Y-%m-%d} returned 404; refusing to write a day with holes"
            )
        logger.info(f"{self.name}: {len(paths)}/{len(tiles)} tiles for {it:%Y-%m-%d}")
        return [str(p) for p in paths]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Reduce the day's tiles to the global cell grid."""
        import rasterio

        accumulators = {platform: CellAccumulator() for platform in PLATFORMS}
        for path in sorted(input_files):
            match = _TILE.match(pathlib.Path(path).name)
            if match is None:
                continue
            with rasterio.open(path) as src:
                accumulators[match.group(1)].add_tile(src.read(1), src.transform)
        return self.to_dataset(accumulators, it)

    def to_dataset(self, accumulators: dict[str, CellAccumulator], it: pd.Timestamp) -> xr.Dataset:
        """Stack the per-platform fields into one dataset for the day."""
        fields = {}
        for platform in PLATFORMS:
            acc = accumulators[platform]
            fields[platform] = acc.finalize() if acc.touched else None
        names = ("snow_cover_fraction", "mean_ndsi", "clear_fraction", "cloud_fraction")
        data = {}
        for name in (*names, "land_pixel_count"):
            fill = 0 if name == "land_pixel_count" else FILL
            dtype = np.uint16 if name == "land_pixel_count" else np.uint8
            stack = np.stack(
                [
                    fields[p][name] if fields[p] is not None else np.full((NLAT, NLON), fill, dtype)
                    for p in PLATFORMS
                ]
            )[None]
            data[name] = (("time", "platform", "latitude", "longitude"), stack)
        ds = xr.Dataset(
            data,
            coords={
                "time": [pd.Timestamp(it).normalize()],
                "platform": list(PLATFORMS),
                "latitude": -90 + (np.arange(NLAT) + 0.5) * CELL_DEGREES,
                "longitude": -180 + (np.arange(NLON) + 0.5) * CELL_DEGREES,
            },
        )
        for name in names:
            ds[name].attrs = {
                "units": "percent",
                "valid_range": [0, 100],
                "comment": "255 (the _FillValue) where undefined: no observable land pixels, "
                "or no clear pixels for the snow fields",
            }
        ds["snow_cover_fraction"].attrs["long_name"] = (
            "share of clear-sky land pixels (NDSI snow cover 0-100) that are snow covered"
        )
        ds["mean_ndsi"].attrs["long_name"] = "mean NDSI snow cover over clear-sky land pixels"
        ds["clear_fraction"].attrs["long_name"] = (
            "share of observable land pixels with a clear observation"
        )
        ds["cloud_fraction"].attrs["long_name"] = (
            "share of observable land pixels flagged cloud (250)"
        )
        ds["land_pixel_count"].attrs.update(
            long_name="500 m land pixels reduced into the cell", units="1"
        )
        ds["latitude"].attrs.update(standard_name="latitude", units="degrees_north")
        ds["longitude"].attrs.update(standard_name="longitude", units="degrees_east")
        ds.attrs = {
            "title": "MODIS Terra/Aqua daily snow cover (10A1 v061) on a 0.05 degree grid",
            "source": "NASA NSIDC DAAC MOD10A1/MYD10A1 v061 via the Microsoft Planetary Computer",
            "source_url": f"https://planetarycomputer.microsoft.com/dataset/{COLLECTION}",
            "license": "NASA MODIS data: open, no restrictions on use; cite the data set",
            "attribution": CITATION,
            "grid": "regular latitude/longitude cells of 0.05 degrees, cell centres",
            "reduction": "pixel-count statistics of the 463 m sinusoidal pixels per cell",
            "pixel_classes": "0-100 NDSI snow cover, 200 missing, 201 no decision, 211 night, "
            "237 inland water, 239 ocean, 250 cloud, 254 saturated, 255 fill",
            "land_pixels": "all classes except 237, 239, 255",
            "observable_pixels": "land pixels except night (211) and detector saturated (254); "
            "the denominator of clear_fraction and cloud_fraction",
            "snow_pixel": "NDSI snow cover value 1-100",
        }
        return ds

    def prepare_for_write(self, processed: xr.Dataset) -> xr.Dataset:
        """Chunk each day into 900 x 1800 cell blocks, one platform per chunk."""
        processed = super().prepare_for_write(processed)
        return processed.chunk({"time": 1, "platform": 1, "latitude": 900, "longitude": 1800})
