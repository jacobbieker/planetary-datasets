"""Sentinel-1 global seasonal coherence and backscatter (Earth Big Data), read in place.

Kellndorfer et al. (2022), "Global seasonal Sentinel-1 interferometric coherence and backscatter
data set", Scientific Data 9, 73 (https://doi.org/10.1038/s41597-022-01189-6): median seasonal
repeat-pass coherence (6, 12, 18, 24, 36 and 48 days; VV or HH), mean backscatter (VV and VH, or
HH and HV) and coherence-decay model parameters from about 205,000 Sentinel-1 IW SLC scenes
acquired 1 December 2019 to 30 November 2020, on 1 degree by 1 degree tiles of 1200 x 1200 pixels
(EPSG:4326, 1/1200 degree, about 90 m) in the anonymous AWS bucket
``s3://sentinel-1-global-coherence-earthbigdata``. A static, one-year prior; nothing is copied and
:func:`read` range-reads only the pixels of a box.

Tiles are named by their upper-left corner (``N49E002`` covers 48 to 49 N and 2 to 3 E) and files
``<TILE>_<season>_<pol>_<metric>.tif`` with seasons winter, spring, summer and fall (Northern
Hemisphere names). Tiles over open ocean do not exist. The decay model is
gamma(t) = (1 - rho_inf) exp(-t / tau) + rho_inf with t the repeat interval in days, so tau is in
days; rho, tau and rmse exist for the co-polarisations (vv, hh) only. Digital numbers are
converted with the publication's Table 3; zero is nodata everywhere:

=========  ======  =============================================================
metric     dtype   physical value
=========  ======  =============================================================
COHxx      uint8   coherence = DN / 100
AMP        uint16  gamma0 (linear power) = 10 ** ((20 log10(DN) - 83) / 10)
rho        uint16  long-term coherence (rho_inf, 1) = DN / 1000
tau        uint16  coherence decay time constant in days = DN / 1000
rmse       uint16  rmse of the decay-model fit (coherence units, 1) = DN / 1000
=========  ======  =============================================================

Licence: CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/), per the AWS Open Data registry
entry. Required text: "Contains modified Copernicus Sentinel data", and citation of Kellndorfer,
J. et al., "Global seasonal Sentinel-1 interferometric coherence and backscatter data set",
Sci Data 9, 73 (2022), doi:10.1038/s41597-022-01189-6.

Environment: ``rasterio`` and ``requests``; no credentials.
"""

from __future__ import annotations

import math
from collections.abc import Sequence

import numpy as np
import pandas as pd
import xarray as xr

from planetary_datasets.providers.imagery import _cog

BASE_URL = "https://sentinel-1-global-coherence-earthbigdata.s3.us-west-2.amazonaws.com/data/tiles"
CRS = "EPSG:4326"
RESOLUTION = 1.0 / 1200.0
MAX_TILES = 100
SEASONS = ("winter", "spring", "summer", "fall")
POLARISATIONS = ("vv", "vh", "hh", "hv")
COHERENCE_DAYS = (6, 12, 18, 24, 36, 48)
METRICS = (*(f"COH{d:02d}" for d in COHERENCE_DAYS), "AMP", "rho", "tau", "rmse")
LICENSE = "CC-BY-4.0"
LICENSE_URL = "https://creativecommons.org/licenses/by/4.0/"
UNITS = {
    "AMP": "linear power (gamma0)",
    "tau": "days",
    "1": "1",
}
SOURCE_URL = "https://registry.opendata.aws/ebd-sentinel-1-global-coherence-backscatter/"
ATTRIBUTION = (
    "Contains modified Copernicus Sentinel data. Kellndorfer, J. et al., Global seasonal "
    "Sentinel-1 interferometric coherence and backscatter data set, Sci Data 9, 73 (2022), "
    "doi:10.1038/s41597-022-01189-6 (CC BY 4.0)"
)


def tile_id(north: int, west: int) -> str:
    """Tile name from the upper-left corner in whole degrees, such as ``N49E002``."""
    ns = "N" if north >= 0 else "S"
    ew = "E" if west >= 0 else "W"
    return f"{ns}{abs(north):02d}{ew}{abs(west):03d}"


def tile_href(north: int, west: int, season: str, pol: str, metric: str) -> str:
    """URL of one tile file."""
    tile = tile_id(north, west)
    return f"{BASE_URL}/{tile}/{tile}_{season}_{pol}_{metric}.tif"


def _check(season: str, pol: str, metric: str) -> None:
    if season not in SEASONS or pol not in POLARISATIONS or metric not in METRICS:
        raise ValueError(
            f"season {season!r}, pol {pol!r} or metric {metric!r} not among "
            f"{SEASONS}, {POLARISATIONS}, {METRICS}"
        )
    if metric != "AMP" and pol not in ("vv", "hh"):
        raise ValueError(
            f"{metric} exists for the co-polarisations vv and hh only, not {pol!r}; "
            "only AMP has cross-polarisations"
        )


def to_physical(digital: np.ndarray, metric: str) -> np.ndarray:
    """Float32 physical values from digital numbers (Table 3); zero (nodata) becomes NaN."""
    dn = digital.astype("float64")
    if metric.startswith("COH"):
        value = dn / 100.0
    elif metric == "AMP":
        with np.errstate(divide="ignore"):
            value = 10.0 ** ((20.0 * np.log10(dn) - 83.0) / 10.0)
    else:
        value = dn / 1000.0
    return np.where(digital == 0, np.nan, value).astype("float32")


def tiles(
    bbox: Sequence[float], season: str, pol: str, metric: str, check: bool = True
) -> pd.DataFrame:
    """The tile files covering ``bbox`` (west, south, east, north, degrees) as ``id`` and ``href``.

    With ``check`` each file is probed with a HEAD request and those that do not exist (open
    ocean; 403 or 404) are left out; any other status raises. More than ``MAX_TILES`` tiles
    raises ``ValueError`` before any request.
    """
    _cog.check_bbox(bbox)
    _check(season, pol, metric)
    west, south, east, north = bbox
    lons = range(math.floor(west), math.ceil(east))
    lats = range(math.floor(south) + 1, math.ceil(north) + 1)
    _cog.check_tile_limit(len(lons) * len(lats), MAX_TILES)
    rows = [
        {"id": tile_id(lat, lon), "href": tile_href(lat, lon, season, pol, metric)}
        for lon in lons
        for lat in lats
    ]
    frame = pd.DataFrame(rows, columns=["id", "href"])
    if not check or frame.empty:
        return frame
    return _cog.probe_tiles(frame)


def read(
    bbox: Sequence[float], files: pd.DataFrame, season: str, pol: str, metric: str
) -> xr.DataArray:
    """``bbox`` from the ``files`` of :func:`tiles` as a ``(y, x)`` float32 array in degrees.

    Values are physical (see the table in the module docstring); nodata is NaN. The grid is
    EPSG:4326 at 1/1200 degree.
    """
    _cog.check_bbox(bbox)
    _check(season, pol, metric)
    if files.empty:
        raise ValueError("no coherence tiles cover the box (open ocean has none)")
    dtype = "uint8" if metric.startswith("COH") else "uint16"
    data, transform = _cog.read_window(
        list(files["href"]), tuple(bbox), nodata=0, dtype=dtype, res=RESOLUTION
    )
    values = to_physical(data[0], metric)
    y, x = _cog.grid(transform, *values.shape)
    return xr.DataArray(
        values,
        dims=("y", "x"),
        coords={"y": y, "x": x},
        name=f"{season}_{pol}_{metric}",
        attrs={
            "crs": CRS,
            "season": season,
            "polarisation": pol,
            "metric": metric,
            "period": "2019-12-01 to 2020-11-30",
            "units": UNITS["AMP" if metric == "AMP" else "tau" if metric == "tau" else "1"],
            "license": LICENSE,
            "license_url": LICENSE_URL,
            "attribution": ATTRIBUTION,
            "source_url": SOURCE_URL,
        },
    )
