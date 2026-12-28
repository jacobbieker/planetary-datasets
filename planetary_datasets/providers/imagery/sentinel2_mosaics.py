"""Sentinel-2 quarterly cloudless mosaics, read in place from Source Cooperative.

``tge-labs/sentinel-2-quarterly-cloudless-mosaics`` is an anonymous copy of the Copernicus
Sentinel-2 Global Mosaics (product ``S2MSI_L3__MCQ``, from the Copernicus Data Space Ecosystem,
which needs an account): per quarter and ~100 km MGRS tile, Level-2A surface reflectance
first quartiles of the cloud-masked observations at 10 m, bands B02, B03, B04 and B08, int16
reflectance x 10000, nodata -32768, as Cloud-Optimized GeoTIFFs (2017 Q1 to 2025 Q4).

Nothing is copied. The dataset's own per-quarter ``items.parquet`` is the tile index; ``read``
range-reads only the window of each band COG that covers a box, merges the tiles of each UTM zone
and scales to reflectance (x 0.0001; the GeoTIFFs do not record the scale). 2026 quarters are
refused: the catalog does not cover them (2026 Q2 uses different internal blocks, 2026 Q1 is
incomplete).

Licence: the Legal Notice on the Use of Copernicus Sentinel Data and Service Information
(https://sentinels.copernicus.eu/documents/247904/690755/Sentinel_Data_Legal_Notice), which
grants free, full and open access (reproduction, distribution, communication to the public,
adaptation, modification and combination). It asks for the notice "Copernicus Sentinel data
[Year]" where data are distributed or communicated, and "Contains modified Copernicus Sentinel
data [Year]" where they have been adapted or modified; reflectance mosaics read here are
modified products, so the arrays carry the second form with the mosaic's years. The
collection declares ``license: other``. Source: https://source.coop/tge-labs/sentinel-2-quarterly-cloudless-mosaics

Environment: ``rasterio``, ``pyarrow``, ``fsspec`` (HTTP) and ``pyproj``; no credentials.
"""

from __future__ import annotations

import contextlib
import os
from collections.abc import Sequence

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import rasterio
import xarray as xr
from rasterio.merge import merge
from rasterio.warp import transform_bounds

SOURCE_URL = "https://source.coop/tge-labs/sentinel-2-quarterly-cloudless-mosaics"
BASE_URL = "https://data.source.coop/tge-labs/sentinel-2-quarterly-cloudless-mosaics"
LICENSE = "Legal Notice on the Use of Copernicus Sentinel Data and Service Information"
LICENSE_URL = "https://sentinels.copernicus.eu/documents/247904/690755/Sentinel_Data_Legal_Notice"
FIRST_YEAR, LAST_YEAR = 2017, 2025
BANDS = ("B02", "B03", "B04", "B08")
SCALE = 0.0001
NODATA = -32768
GDAL_ENV = {
    "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR",
    "CPL_VSIL_CURL_ALLOWED_EXTENSIONS": ".tif",
    "GDAL_HTTP_MULTIRANGE": "YES",
}


def attribution(year: int) -> str:
    """The notice for modified Sentinel data, as the Copernicus legal notice words it."""
    return f"Contains modified Copernicus Sentinel data {year}"


def items_url(year: int, quarter: int) -> str:
    """URL of the dataset's tile index for one quarter."""
    return f"{BASE_URL}/mosaics/quarter={year}.Q{quarter}/items.parquet"


def check_quarter(year: int, quarter: int) -> None:
    """Raise unless ``year``/``quarter`` is inside the catalog (2017 Q1 to 2025 Q4)."""
    if not FIRST_YEAR <= year <= LAST_YEAR or quarter not in (1, 2, 3, 4):
        raise ValueError(
            f"{year} Q{quarter} is outside the catalog ({FIRST_YEAR} Q1 to {LAST_YEAR} Q4)"
        )


def find_tiles(
    bbox: Sequence[float], year: int, quarter: int, items: str | os.PathLike | None = None
) -> pd.DataFrame:
    """Tiles of one quarter that intersect ``bbox`` (west, south, east, north in degrees).

    Columns: ``id``, ``crs``, ``bounds`` (the tile's UTM bounds) and one ``<band>_href`` per band.
    """
    check_quarter(year, quarter)
    west, south, east, north = bbox
    if not (west < east and south < north):
        raise ValueError(f"bbox must be (west, south, east, north), got {tuple(bbox)}")
    source = items or items_url(year, quarter)
    columns = ["id", "proj:code", "proj:bbox", *[f"{b}_href" for b in BANDS]]
    if str(source).startswith("http"):
        import fsspec

        handle = fsspec.filesystem("https").open(str(source), block_size=8 << 20)
    else:
        handle = open(source, "rb")
    with handle:
        frame = pq.read_table(handle, columns=columns).to_pandas()
    frame = frame.rename(columns={"proj:code": "crs", "proj:bbox": "bounds"})
    keep = frame["crs"].map(lambda crs: _query_bounds(bbox, crs))
    inside = [
        tile[0] < q[2] and tile[2] > q[0] and tile[1] < q[3] and tile[3] > q[1]
        for tile, q in zip(frame["bounds"], keep, strict=True)
    ]
    return frame[inside].reset_index(drop=True)


def _query_bounds(bbox: Sequence[float], crs: str) -> tuple[float, float, float, float]:
    """The box's bounds (west, south, east, north in degrees) in the projected ``crs``."""
    west, south, east, north = bbox
    return transform_bounds("EPSG:4326", crs, west, south, east, north, densify_pts=21)


def read(
    bbox: Sequence[float],
    year: int,
    quarter: int,
    bands: Sequence[str] = ("B04", "B03", "B02"),
    items: str | os.PathLike | None = None,
) -> list[xr.DataArray]:
    """Surface reflectance of one quarter over ``bbox``, one ``(band, y, x)`` array per UTM zone.

    Reflectance is float32 (0 to about 1) at 10 m in the zone's CRS, with NaN where the mosaic has
    no valid observation. ``attrs`` carry the Copernicus notice, licence and source. A box with
    no coverage returns an empty list.
    """
    unknown = [b for b in bands if b not in BANDS]
    if unknown:
        raise ValueError(f"unknown bands {unknown}; the mosaics have {BANDS}")
    tiles = find_tiles(bbox, year, quarter, items)
    arrays = []
    for crs, group in tiles.groupby("crs"):
        bounds = _query_bounds(bbox, crs)
        layers, transform = [], None
        with rasterio.Env(**GDAL_ENV):
            for band in bands:
                with contextlib.ExitStack() as stack:
                    sources = [
                        stack.enter_context(rasterio.open(_gdal_path(h)))
                        for h in group[f"{band}_href"]
                    ]
                    data, transform = merge(
                        sources, bounds=bounds, nodata=NODATA, dtype="int16", res=sources[0].res
                    )
                layers.append(data[0])
        raw = np.stack(layers)
        reflectance = np.where(raw == NODATA, np.nan, raw.astype("float32") * SCALE)
        height, width = raw.shape[1:]
        arrays.append(
            xr.DataArray(
                reflectance.astype("float32"),
                dims=("band", "y", "x"),
                coords={
                    "band": list(bands),
                    "y": transform.f + (np.arange(height) + 0.5) * transform.e,
                    "x": transform.c + (np.arange(width) + 0.5) * transform.a,
                },
                name="reflectance",
                attrs={
                    "crs": crs,
                    "year": year,
                    "quarter": quarter,
                    "units": "surface reflectance",
                    "license": LICENSE,
                    "license_url": LICENSE_URL,
                    "attribution": attribution(year),
                    "source_url": SOURCE_URL,
                    "product": "Copernicus Sentinel-2 Global Mosaics (S2MSI_L3__MCQ), quarterly",
                },
            )
        )
    return arrays


def _gdal_path(href: str) -> str:
    """The GDAL path of a band COG: HTTPS hrefs go through ``/vsicurl/``, local paths pass."""
    return "/vsicurl/" + href if href.startswith("http") else href
