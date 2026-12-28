"""NASA/JPL Airborne Snow Observatory (ASO) 50 m snow depth and snow water equivalent, from NSIDC.

The Airborne Snow Observatory flies a scanning lidar and imaging spectrometer over mountain
basins of the western US (and Canada) once to a few times a season (2013-04 to 2019-07 here, the
SnowEx-era products). The 50 m L4 grids are lidar snow depth (``ASO_50M_SD`` v1) and the
depth-times-modelled-density snow water equivalent (``ASO_50M_SWE`` v1), 152 flights in all, 3 GB.
Stored as an obs-native pixel table, one UTC year per partition::

    bkr/obs/aso_snow_50m.icechunk    doi:10.5067/STOT5I0U1WVI (depth), doi:10.5067/M4TUH28NHL4Z (SWE)

Every row is one 50 m pixel with data: ``time`` (the flight date, 00:00 UTC; the product gives no
time of day) ascending, ``basin`` (the product's six-letter basin code, e.g. ``USCATB`` for the
Tuolumne), ``latitude`` and ``longitude`` of the pixel centre, ``easting``, ``northing`` and
``utm_epsg`` of the grid, ``snow_depth`` (m) and ``swe`` (m, NaN where only the depth product has the
flight). Fill (-9999) pixels are dropped. A few files in the 50 m collections are on the 3 m grid (297 million pixels) and are skipped. The 3 m depth tiles (``ASO_3M_SD``, 209 GB) are not
copied.

Copied, not referenced: GeoTIFF flights are 4 MB each and are read once.
Needs an Earthdata login (``EARTHDATA_USERNAME``/``EARTHDATA_PASSWORD`` or ``~/.netrc``).

Licence: "These data are freely, openly, and fully available to use without restrictions,
provided that you cite the data according to the recommended citation" (CMR UseConstraints of
both collections; https://nsidc.org/about/use_copyright.html; EOSDIS data use policy). Cite: Painter,
T. H. et al. (2016) The Airborne Snow Observatory, Remote Sensing of Environment 184, 139-152,
and NASA/JPL ASO L4 Lidar Snow Depth 50m UTM Grid V001, doi:10.5067/STOT5I0U1WVI; ASO L4 Lidar
Snow Water Equivalent 50m UTM Grid V001, doi:10.5067/M4TUH28NHL4Z. NSIDC DAAC.

Source: https://nsidc.org/data/aso_50m_swe
"""

from __future__ import annotations

import argparse
import pathlib
import re
from typing import Any, List, Sequence

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.earthdata import EarthdataHttpStore, download_object, granules
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    widen_string_vars,
)

HOST = "https://data.nsidc.earthdatacloud.nasa.gov"
FILL = -9999.0
#: Pixel size (m) of the 50 m products; a few files in them are on the 3 m grid and are skipped (a grid of 50.0001 m is a 50 m grid).
PIXEL_SIZE = 50.0
LICENSE = (
    "NASA EOSDIS open data, NSIDC DAAC: freely, openly and fully available without restrictions "
    "provided the data are cited (https://nsidc.org/about/use_copyright.html; "
    "https://earthdata.nasa.gov/earth-observation-data/data-use-policy); cite ASO L4 50 m snow "
    "depth doi:10.5067/STOT5I0U1WVI and snow water equivalent doi:10.5067/M4TUH28NHL4Z"
)
NAME = re.compile(r"ASO_50M_(?P<kind>SD|SWE)_(?P<basin>[A-Z0-9]+)_(?P<date>\d{8})\.tif$")
#: Variable name of each product in the table.
KINDS = {"SD": "snow_depth", "SWE": "swe"}


def no_pixels() -> xr.Dataset:
    """A table with no rows."""
    return xr.Dataset(coords={"time": np.array([], "datetime64[ns]")})


def utm_epsg(crs) -> int:
    """The EPSG code of a UTM grid, from its zone unless the file's CRS is already a WGS 84 UTM code.

    The code is the WGS 84 UTM zone of the same number (``326zz`` north, ``327zz`` south); pixel
    coordinates are still transformed with the file's own CRS.
    """
    from pyproj import CRS

    code = crs.to_epsg()
    if code is not None and 32601 <= code <= 32760:
        return int(code)
    zone = CRS.from_wkt(crs.to_wkt()).utm_zone
    if zone is not None:
        return (32600 if zone[-1] == "N" else 32700) + int(zone[:-1])
    if code is None:
        raise ValueError(f"not a UTM grid: {crs.to_wkt()[:80]}")
    return int(code)


def flight_pixels(paths: dict[str, pathlib.Path], basin: str, date: str) -> xr.Dataset:
    """One flight's data pixels as a table; ``paths`` maps ``SD``/``SWE`` to the GeoTIFF.

    Args:
        paths: The depth and/or SWE GeoTIFF of the flight, on the same grid.
        basin: The product's basin code.
        date: The flight date, ``YYYYMMDD``.
    """
    import rasterio
    from pyproj import Transformer

    values: dict[str, np.ndarray] = {}
    grid = None
    for kind, path in paths.items():
        with rasterio.open(path) as src:
            if abs(src.transform.a - PIXEL_SIZE) > 0.01:
                logger.warning(f"{basin} {date}: {path.name} is a {src.transform.a} m grid, skipped")
                continue
            values[kind] = src.read(1).astype("float32")
            this = (utm_epsg(src.crs), src.transform, src.shape, src.crs.to_wkt())
            if grid is not None and (
                this[0] != grid[0]
                or this[2] != grid[2]
                or not np.allclose(this[1][:6], grid[1][:6], atol=0.5)
            ):
                logger.warning(f"{basin} {date}: depth and SWE are on different grids, flight skipped")
                return no_pixels()
            grid = grid or this
    if grid is None:
        return no_pixels()
    epsg, transform, (rows, cols), wkt = grid
    valid = np.zeros((rows, cols), bool)
    for array in values.values():
        valid |= (array != FILL) & np.isfinite(array)
    row, col = np.nonzero(valid)
    easting = transform.c + (col + 0.5) * transform.a
    northing = transform.f + (row + 0.5) * transform.e
    lon, lat = Transformer.from_crs(wkt, 4326, always_xy=True).transform(easting, northing)
    n = row.size
    data: dict[str, Any] = {
        "basin": ("time", np.full(n, basin)),
        "latitude": ("time", lat.astype("float32")),
        "longitude": ("time", lon.astype("float32")),
        "easting": ("time", easting.astype("float64")),
        "northing": ("time", northing.astype("float64")),
        "utm_epsg": ("time", np.full(n, epsg, "int32")),
    }
    for kind, name in KINDS.items():
        column = np.full(n, np.nan, "float32")
        if kind in values:
            picked = values[kind][row, col]
            column = np.where(picked == FILL, np.nan, picked).astype("float32")
        data[name] = ("time", column)
    time = np.full(n, np.datetime64(pd.Timestamp(date).isoformat(), "ns"))
    return xr.Dataset(data, coords={"time": time})


class AsoSnowProvider(PointObservationProvider):
    """A UTC year of ASO 50 m snow depth and SWE pixels.

    The year of a partition is the CMR temporal range of the files fetched; the row ``time`` is the
    date in the file name. A flight whose coverage and file-name date fall in different years would
    land in the partition of its coverage (none of the 161 flights do).
    """

    name = "aso_snow_50m"
    store_prefix = "bkr/obs/aso_snow_50m.icechunk"
    append_dim = "time"
    partition_freq = "YS"
    clevel = 3
    start = "2013-01-01"
    #: CMR short name and version of each product.
    products = {"SD": ("ASO_50M_SD", "1"), "SWE": ("ASO_50M_SWE", "1")}

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the year's depth and SWE flights; ``[]`` when NSIDC lists none."""
        start, end = self.partition_bounds(it)
        directory = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir(self.name)
        store = EarthdataHttpStore(HOST, self.config)
        out = []
        for short_name, version in self.products.values():
            for entry in granules(short_name, version, start, end):
                link = next(
                    link["href"]
                    for link in entry["links"]
                    if link.get("href", "").startswith(f"{HOST}/") and link["href"].endswith(".tif")
                )
                key = link[len(HOST) + 1 :]
                dest = download_object(store, key, directory)
                out.append(str(dest))
        return out

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The year's flights as one pixel table, ascending in date."""
        flights: dict[tuple[str, str], dict[str, pathlib.Path]] = {}
        for file in input_files:
            match = NAME.search(file)
            if match is None:
                logger.warning(f"not an ASO 50 m file, skipped: {file}")
                continue
            key = (match["date"], match["basin"])
            flights.setdefault(key, {})[match["kind"]] = pathlib.Path(file)
        parts = [flight_pixels(paths, basin, date) for (date, basin), paths in sorted(flights.items())]
        parts = [part for part in parts if part.sizes["time"]]
        if not parts:
            return no_pixels()
        ds = xr.concat(parts, dim="time", data_vars="all")
        ds = widen_string_vars(ds)
        ds.attrs = {
            "title": "ASO L4 Lidar Snow Depth and Snow Water Equivalent 50m UTM Grid V001 (pixel table)",
            "source": "NASA/JPL Airborne Snow Observatory, NSIDC DAAC",
            "source_url": "https://nsidc.org/data/aso_50m_swe",
            "doi": "10.5067/STOT5I0U1WVI, 10.5067/M4TUH28NHL4Z",
            "pixel_size_m": PIXEL_SIZE,
            "pixel_origin": "easting/northing are pixel centres in the grid's UTM zone (utm_epsg)",
            "license": LICENSE,
        }
        return ds.chunk({"time": max(1, ds.sizes["time"])})


def main(argv: Sequence[str] | None = None) -> None:
    """Ingest ASO years from ``--start`` to ``--end``."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", default="2013-01-01")
    parser.add_argument("--end", default="2019-01-01")
    args = parser.parse_args(argv)
    provider = AsoSnowProvider()
    for year in pd.date_range(args.start, args.end, freq="YS"):
        provider.run_partition(year)


if __name__ == "__main__":
    main()
