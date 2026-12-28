"""Eurostat GEOSTAT 2021 census 1 km population grid (version 3) as a raster store.

``bkr/obs/demographics/geostat_2021_1km.icechunk``: variables on ``(time, y, x)`` in ETRS89-LAEA
(EPSG:3035), 1000 m cells, ``x``/``y`` the cell centres in metres. ``time`` is the census
reference date (2021-01-01). Variables: ``T`` total, ``M``/``F`` sex, ``Y_LT15``/``Y_1564``/
``Y_GE65`` age groups, ``EMP`` employed, ``NAT``/``EU_OTH``/``OTH`` place of birth,
``SAME``/``CHG_IN``/``CHG_OUT`` residence one year before (int32), ``LAND_SURFACE`` (km2,
float32) and ``POPULATED`` (int8). ``-8888`` = withheld for confidentiality, ``-9999`` =
not available (also every cell outside the dataset). Unallocated population rows
(``CC_unallocated``) have no cell and are not stored. EU/EFTA census grid; the page notes
version 3 is "based on data received on the 22/01/2025" and labelled final.

Source: https://ec.europa.eu/eurostat/web/gisco/geodata/population-distribution/population-grids
(``Eurostat_Census-GRID_2021_V3.zip``, CSV).

Licence (zip read.me): "Copyright European Union 2026. The source needs to be indicated and
when re-use involves modifications to the data or text, this must be stated clearly to the
end user of the information." Eurostat's copyright notice
(https://ec.europa.eu/eurostat/help/copyright-notice): "Reuse of statistical data ... for
commercial or non-commercial purposes is authorised provided the source is acknowledged."
"""

from __future__ import annotations

import pathlib
import zipfile
from typing import List

import numpy as np
import pandas as pd
import requests
import xarray as xr

from planetary_datasets.base import BaseProvider

URL = "https://gisco-services.ec.europa.eu/census/2021/Eurostat_Census-GRID_2021_V3.zip"
USER_AGENT = "planetary-datasets (eurostat-geostat)"
CENSUS_DATE = pd.Timestamp("2021-01-01")
CELL = 1000
INT_VARS = {
    "T": "total population",
    "M": "male population",
    "F": "female population",
    "Y_LT15": "age under 15",
    "Y_1564": "age 15 to 64",
    "Y_GE65": "age 65 and over",
    "EMP": "employed persons",
    "NAT": "born in reporting country",
    "EU_OTH": "born in another EU member state",
    "OTH": "born elsewhere",
    "SAME": "same usual residence one year before census",
    "CHG_IN": "moved within the reporting country in the year before census",
    "CHG_OUT": "moved from outside the reporting country in the year before census",
}
LICENSE = (
    "Copyright European Union 2026. The source needs to be indicated and when re-use "
    "involves modifications to the data or text, this must be stated clearly to the end "
    "user of the information. Eurostat: reuse of statistical data for commercial or "
    "non-commercial purposes is authorised provided the source is acknowledged "
    "(https://ec.europa.eu/eurostat/help/copyright-notice)"
)
CSV_NAME = "ESTAT_Census_2021_V3.csv"


def read_grid(path: str) -> xr.Dataset:
    """Census grid CSV -> dense ``(y, x)`` dataset (``-9999`` outside the dataset)."""
    cols = ["GRD_ID", *INT_VARS, "LAND_SURFACE", "POPULATED"]
    df = pd.read_csv(path, usecols=cols, dtype={"GRD_ID": str})
    df = df[df["GRD_ID"].str.startswith("CRS3035RES1000m")]
    parts = df["GRD_ID"].str.extract(r"N(-?\d+)E(-?\d+)").astype("int64")
    ny, nx = parts[0].to_numpy(), parts[1].to_numpy()
    y0, x0 = int(ny.min()), int(nx.min())
    shape = ((int(ny.max()) - y0) // CELL + 1, (int(nx.max()) - x0) // CELL + 1)
    iy, ix = (ny - y0) // CELL, (nx - x0) // CELL
    data = {}
    for name, long_name in INT_VARS.items():
        grid = np.full(shape, -9999, dtype="int32")
        grid[iy, ix] = df[name].to_numpy("int32")
        data[name] = (("time", "y", "x"), grid[None], {"long_name": long_name, "units": "1"})
    land = np.full(shape, np.nan, dtype="float32")
    land[iy, ix] = df["LAND_SURFACE"].to_numpy("float32")
    data["LAND_SURFACE"] = (
        ("time", "y", "x"),
        land[None],
        {"long_name": "land surface", "units": "km2"},
    )
    pop = np.full(shape, -1, dtype="int8")
    pop[iy, ix] = df["POPULATED"].to_numpy("int8")
    data["POPULATED"] = (
        ("time", "y", "x"),
        pop[None],
        {"long_name": "1 populated, 0 not, -1 no cell"},
    )
    coords = {
        "time": [np.datetime64(CENSUS_DATE, "ns")],
        "y": (y0 + CELL // 2 + CELL * np.arange(shape[0])).astype("float64"),
        "x": (x0 + CELL // 2 + CELL * np.arange(shape[1])).astype("float64"),
    }
    ds = xr.Dataset(data, coords=coords)
    ds["y"].attrs = {"units": "m", "standard_name": "projection_y_coordinate"}
    ds["x"].attrs = {"units": "m", "standard_name": "projection_x_coordinate"}
    ds["spatial_ref"] = xr.DataArray(
        0, attrs={"crs_wkt": "EPSG:3035", "grid_mapping_name": "lambert_azimuthal_equal_area"}
    )
    for name in ds.data_vars:
        if name != "spatial_ref":
            ds[name].attrs["grid_mapping"] = "spatial_ref"
    ds.attrs = {
        "title": "Eurostat GEOSTAT 2021 census 1 km population grid, version 3",
        "source": "Eurostat / GISCO, Census 2021 grid",
        "source_url": (
            "https://ec.europa.eu/eurostat/web/gisco/geodata/"
            "population-distribution/population-grids"
        ),
        "license": LICENSE,
        "attribution": "Source: Eurostat, Census 2021 grid (V3, data received 22/01/2025)",
        "citation": "Eurostat, GISCO, Census 2021 population grid, Eurostat_Census-GRID_2021_V3",
        "snapshot_date": pd.Timestamp.now("UTC").strftime("%Y-%m-%d"),
        "crs": "EPSG:3035",
        "nodata": "-8888 withheld for confidentiality; -9999 not available / outside dataset",
    }
    return ds


class Geostat2021Provider(BaseProvider):
    """The single census-2021 reference time."""

    name = "geostat_2021_1km"
    append_dim = "time"
    store_prefix = "bkr/obs/demographics/geostat_2021_1km.icechunk"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the zip and extract the CSV; ``[]`` for any time but 2021-01-01."""
        if pd.Timestamp(it).tz_localize(None) != CENSUS_DATE:
            return []
        dest = pathlib.Path(temp_dir)
        zpath = dest / "grid.zip"
        with requests.get(URL, headers={"User-Agent": USER_AGENT}, timeout=1800, stream=True) as r:
            r.raise_for_status()
            with open(zpath, "wb") as fh:
                for block in r.iter_content(1 << 20):
                    fh.write(block)
        with zipfile.ZipFile(zpath) as zf:
            member = next(n for n in zf.namelist() if n.endswith(CSV_NAME))
            with zf.open(member) as src, open(dest / CSV_NAME, "wb") as out:
                while block := src.read(1 << 20):
                    out.write(block)
        zpath.unlink()
        return [str(dest / CSV_NAME)]

    def process(
        self, input_files: List[str], it: pd.Timestamp, temp_dir=None, **kwargs
    ) -> xr.Dataset:
        """Rasterise the CSV into a chunked dataset."""
        ds = read_grid(input_files[0])
        return ds.chunk({"time": 1, "y": 512, "x": 512})
