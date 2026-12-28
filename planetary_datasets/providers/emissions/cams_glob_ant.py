"""CAMS-GLOB-ANT global anthropogenic emissions (0.1 deg, monthly, by sector).

Source: Copernicus Atmosphere Data Store ``cams-global-emission-inventories`` (ECMWF,
doi:10.24381/1d158bec), anthropogenic source, default version v6.2. Licence CC-BY-4.0 as
stated by the ADS catalogue entry (licence id ``cc-by``, spdx CC-BY-4.0). Needs ADS
credentials (CDSAPI_KEY or ~/.cdsapirc), as for :mod:`planetary_datasets.providers.cams`.

One partition is a year (timestamp = 1 January). The store
``bkr/obs/emissions/cams_glob_ant_v6_2.icechunk``
holds one variable per species (``nox``, ``co``, ...) with dims ``(time, sector, lat, lon)``
in kg m-2 s-1, ``time`` the month start. The per-file ``sum`` total is dropped (it is the
sum over sectors). CO2 is not in the default species: its EDGAR v6 basis uses IEA energy
data, whose IEA-EDGAR CO2 terms are CC BY-NC-ND on the JRC site; ask for it explicitly only
after checking that.
"""

from __future__ import annotations

import pathlib
from typing import List
from zipfile import ZipFile

import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.providers.cams import cds_client

DATASET = "cams-global-emission-inventories"
VERSION = "v6.2"
SPECIES: dict[str, str] = {
    "nitrogen_oxides": "nox",
    "carbon_monoxide": "co",
    "sulphur_dioxide": "so2",
    "ammonia": "nh3",
    "black_carbon": "bc",
    "organic_carbon": "oc",
    "methane": "ch4",
    "non_methane_vocs": "nmvoc",
}
SECTOR_NAMES = {
    "agl": "agriculture livestock",
    "ags": "agriculture soils",
    "awb": "agriculture waste burning",
    "ene": "power generation",
    "fef": "fugitives",
    "ind": "industry",
    "ref": "refineries",
    "res": "residential and other combustion",
    "com": "commercial",
    "shp": "ships",
    "swd": "solid waste and waste water",
    "tnr": "off-road transport",
    "tro": "road transport",
}
SECTORS = tuple(SECTOR_NAMES)
LICENSE = (
    "CC-BY-4.0 (https://creativecommons.org/licenses/by/4.0/). ADS licence text: "
    "'This dataset is released for use under the CC-BY licence.' "
    "(Copernicus Atmosphere Data Store, cams-global-emission-inventories)"
)
CITATION = (
    "Soulie, A., Granier, C., Darras, S., et al. (2024) Global anthropogenic emissions "
    "(CAMS-GLOB-ANT) for the years 2000-2023, Earth Syst. Sci. Data 16, 2261-2279; "
    "CAMS global emission inventories, ECMWF, doi:10.24381/1d158bec"
)
SOURCE_URL = "https://ads.atmosphere.copernicus.eu/datasets/cams-global-emission-inventories"


def open_species(path: str | pathlib.Path, short: str) -> xr.DataArray:
    """One species file as a lazy ``(time, sector, lat, lon)`` array of kg m-2 s-1.

    Args:
        path: CAMS-GLOB-ANT NetCDF (monthly, ``months since <year>-01-01`` time).
        short: Variable name to give the species.

    Returns:
        Float32 array, dask-chunked ``(12, 1, 450, 900)``.
    """
    ds = xr.open_dataset(path, decode_times=False, chunks={})
    units = ds["time"].attrs["units"]
    start = pd.Timestamp(units.split("since")[1].strip())
    time = pd.DatetimeIndex([start + pd.DateOffset(months=int(m)) for m in ds["time"].values])
    arrays = [ds[s].astype("float32") for s in SECTORS if s in ds]
    present = [s for s in SECTORS if s in ds]
    da = xr.concat(arrays, dim=pd.Index(present, name="sector"))
    da = da.transpose("time", "sector", "lat", "lon").assign_coords(time=time)
    da = da.chunk({"time": 12, "sector": 1, "lat": 450, "lon": 900})
    da.attrs = {
        "units": "kg m-2 s-1",
        "long_name": (
            f"{ds[present[0]].attrs.get('long_name', short).split(' for ')[0]} (monthly mean flux)"
        ),
    }
    da.name = short
    return da


class CAMSGlobANTProvider(BaseProvider):
    """CAMS-GLOB-ANT monthly sector emissions, one year per partition."""

    name = "cams_glob_ant"
    append_dim = "time"
    store_prefix = f"bkr/obs/emissions/cams_glob_ant_{VERSION.replace('.', '_')}.icechunk"
    guard_memory = False  # lazy dask arrays, written chunk by chunk
    names_in_writer = True

    def __init__(self, config=None, species: dict[str, str] | None = None, version: str = VERSION):
        super().__init__(config)
        self.species = species or SPECIES
        self.version = version

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download and unzip one year of every configured species.

        Args:
            it: Any timestamp in the wanted year.
            temp_dir: Scratch directory.

        Returns:
            Paths of the NetCDF files, ``[]`` if the year is not published.
        """
        client = cds_client(self.config, quiet=True, timeout=120, retry_max=20, sleep_max=120)
        out = []
        for ads_name in self.species:
            zip_path = pathlib.Path(temp_dir) / f"{ads_name}_{it.year}.zip"
            try:
                client.retrieve(
                    DATASET,
                    {
                        "variable": [ads_name],
                        "source": ["anthropogenic"],
                        "version": [self.version],
                        "year": [str(it.year)],
                    },
                ).download(str(zip_path))
            except Exception as err:  # noqa: BLE001 - ADS raises a generic Exception
                message = str(err).lower()
                if "no data" in message or ("invalid" in message and "year" in message):
                    return []
                raise
            with ZipFile(zip_path) as zf:
                for member in zf.namelist():
                    out.append(zf.extract(member, pathlib.Path(temp_dir) / ads_name))
            zip_path.unlink()
            logger.info(f"{self.name}: {it.year} {ads_name} fetched ({len(out)} file(s) so far)")
        return out

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Merge the species files of one year into one dataset."""
        by_species = {}
        for path in input_files:
            for ads_name, short in self.species.items():
                if f"_{ads_name.replace('_', '-')}_" in pathlib.Path(path).name:
                    by_species[short] = open_species(path, short)
        ds = xr.Dataset(by_species)
        ds["sector"] = ("sector", list(ds["sector"].values))
        ds["sector"].attrs["long_name"] = "; ".join(f"{k}={v}" for k, v in SECTOR_NAMES.items())
        ds.attrs = {
            "title": f"CAMS-GLOB-ANT {self.version} anthropogenic emissions",
            "license": LICENSE,
            "source": "Copernicus Atmosphere Data Store cams-global-emission-inventories",
            "source_url": SOURCE_URL,
            "citation": CITATION,
            "attribution": "Contains modified Copernicus Atmosphere Monitoring Service information",
            "product_version": self.version,
        }
        return ds.sortby("lat")
