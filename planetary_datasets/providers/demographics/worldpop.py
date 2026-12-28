"""WorldPop Global 2015-2030 (R2024B) constrained population counts, global 1 km, yearly.

``bkr/obs/demographics/worldpop_r2024b.icechunk``: ``population`` (people per cell) on
``(time, y, x)``, 30 arc-second cells (1/120 degree, about 1 km at the equator), WGS84,
cell centres, 84N to 60S, ``time`` = 1 January of each year 2015-2030 (2026-2030 are
WorldPop projections). Land cells only; ocean and no-data cells are NaN. This is WorldPop's
"constrained, UN-adjusted" 1 km global mosaic (``global_pop_<year>_CN_1km_R2024B_UA_v1.tif``,
the 100 m constrained counts summed to 1 km and adjusted to UN WPP country totals).

Why not virtual references: the files are tiled LZW GeoTIFFs (not COGs) and the host does not
serve HTTP range requests to GDAL, so every year is downloaded (~280 MB) and written.

Complements the 2020-only 100 m WorldPop copy on Source Cooperative; this adds the yearly
series 2015-2030 and projections as one global cube. Age/sex layers and the OpenStreetMap /
Microsoft building-derived (ODbL) layers are not used.

Opt-in (ODbL question open). The constrained counts redistribute population onto settled
cells mapped from building footprints, and WorldPop states that datasets derived from
OpenStreetMap or Microsoft Building Footprints are ODbL (share-alike). Whether the
constrained 1 km mosaic counts as such a derivative is not established in WorldPop's
published terms, so the provider refuses to run unless built with ``accept_odbl=True`` and
no default reader uses the store.

Source: https://data.worldpop.org/GIS/Population/Global_2015_2030/R2024B/

Licence (https://hub.worldpop.org): "WorldPop datasets are available under the Creative
Commons Attribution 4.0 International License. This means that you are free to share ... and
adapt ... for any purpose, even commercially, provided attribution is included (appropriate
credit and a link to the licence)."
"""

from __future__ import annotations

import pathlib
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr

from planetary_datasets.base import BaseProvider

BASE = "https://data.worldpop.org/GIS/Population/Global_2015_2030/R2024B"
USER_AGENT = "planetary-datasets (worldpop)"
YEARS = range(2015, 2031)
STEP = 1.0 / 120.0
LICENSE = (
    "WorldPop datasets are available under the Creative Commons Attribution 4.0 "
    "International License: free to share and adapt for any purpose, even commercially, "
    "provided attribution is included (https://creativecommons.org/licenses/by/4.0/)"
)
CITATION = (
    "WorldPop (www.worldpop.org - School of Geography and Environmental Science, University "
    "of Southampton; Department of Geography and Geosciences, University of Louisville; "
    "Departement de Geographie, Universite de Namur) and Center for International Earth "
    "Science Information Network (CIESIN), Columbia University. Global High Resolution "
    "Population Denominators Project, Funded by The Bill and Melinda Gates Foundation "
    "(INV-045237). Constrained estimates of 2015-2030 total number of people per grid square, "
    "R2024B version v1, https://data.worldpop.org/GIS/Population/Global_2015_2030/R2024B/"
)


def url_for(year: int) -> str:
    """Global constrained UN-adjusted 1 km mosaic for ``year``."""
    return (
        f"{BASE}/{year}/0_Mosaicked/v1/1km_ua/constrained/global_pop_{year}_CN_1km_R2024B_UA_v1.tif"
    )


class _Band:
    """Lazy windowed reader so a year is never held in memory whole."""

    def __init__(self, path: str, shape: tuple[int, int], nodata):
        self.path, self.shape, self.nodata = path, shape, nodata
        self.dtype, self.ndim = np.dtype("float32"), 2

    def __getitem__(self, key):
        import rasterio
        from rasterio.windows import Window

        rows, cols = key
        r0, r1, _ = rows.indices(self.shape[0])
        c0, c1, _ = cols.indices(self.shape[1])
        with rasterio.open(self.path) as src:
            data = src.read(1, window=Window(c0, r0, c1 - c0, r1 - r0)).astype(
                "float32", copy=False
            )
        if self.nodata is not None:
            data[data == self.nodata] = np.nan
        return data


def read_year(path: str, year: int) -> xr.Dataset:
    """One GeoTIFF -> lazy ``(time, y, x)`` dataset (no-data as NaN)."""
    import dask.array as da
    import rasterio

    with rasterio.open(path) as src:
        nodata = src.nodata
        west, north = src.transform.c, src.transform.f
        ny, nx = src.height, src.width
    data = da.from_array(_Band(path, (ny, nx), nodata), chunks=(1024, 1024))[None]
    ds = xr.Dataset(
        {
            "population": (
                ("time", "y", "x"),
                data,
                {
                    "units": "people per cell",
                    "long_name": "population count (constrained, UN-adjusted)",
                    "grid_mapping": "spatial_ref",
                },
            )
        },
        coords={
            "time": [np.datetime64(f"{year}-01-01", "ns")],
            "y": north - STEP * (np.arange(ny) + 0.5),
            "x": west + STEP * (np.arange(nx) + 0.5),
        },
    )  # fmt: skip
    ds["y"].attrs = {"units": "degrees_north", "standard_name": "latitude"}
    ds["x"].attrs = {"units": "degrees_east", "standard_name": "longitude"}
    ds["spatial_ref"] = xr.DataArray(0, attrs={"crs_wkt": "EPSG:4326"})
    ds.attrs = {
        "title": (
            "WorldPop Global 2015-2030 R2024B constrained population counts, 1 km, UN-adjusted"
        ),
        "source": "WorldPop, University of Southampton",
        "source_url": BASE + "/",
        "license": LICENSE,
        "attribution": "WorldPop (www.worldpop.org)",
        "citation": CITATION,
        "snapshot_date": pd.Timestamp.now("UTC").strftime("%Y-%m-%d"),
        "note": "2015-2025 estimates, 2026-2030 projections; NaN = the source's no-data cells",
        "opt_in": "ODbL derivation of the constrained product not established; not read by "
        "any default reader",
    }
    return ds


class WorldPopR2024BProvider(BaseProvider):
    """One partition per year (1 January)."""

    name = "worldpop_r2024b"
    append_dim = "time"
    store_prefix = "bkr/obs/demographics/worldpop_r2024b.icechunk"

    def __init__(self, *args, accept_odbl: bool = False, **kwargs):
        """Build the provider; ``accept_odbl=True`` is required (see the module docstring)."""
        if not accept_odbl:
            raise ValueError(
                "worldpop_r2024b is opt-in: the constrained mosaic may be an ODbL "
                "(share-alike) derivative; pass accept_odbl=True to ingest it"
            )
        super().__init__(*args, **kwargs)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the year's GeoTIFF; ``[]`` unless ``it`` is 1 January 2015-2030."""
        stamp = pd.Timestamp(it).tz_localize(None) if pd.Timestamp(it).tzinfo else pd.Timestamp(it)
        if not (
            stamp.month == 1
            and stamp.day == 1
            and stamp.year in YEARS
            and stamp == stamp.normalize()
        ):
            return []
        path = pathlib.Path(temp_dir) / f"pop_{stamp.year}.tif"
        with requests.get(
            url_for(stamp.year), headers={"User-Agent": USER_AGENT}, timeout=1800, stream=True
        ) as r:
            r.raise_for_status()
            with open(path, "wb") as fh:
                for block in r.iter_content(1 << 20):
                    fh.write(block)
        return [str(path)]

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """Read the GeoTIFF into a chunked dataset."""
        year = pd.Timestamp(it).year
        return read_year(input_files[0], year).chunk({"time": 1, "y": 1024, "x": 1024})
