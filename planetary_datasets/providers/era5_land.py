"""ERA5-Land hourly land-surface reanalysis from the Copernicus Climate Data Store.

ERA5-Land (Munoz-Sabater et al. 2021, https://doi.org/10.5194/essd-13-4349-2021) replays
the land component of ERA5 at 0.1 degrees (about 9 km), hourly, from 1950 to within about
six days of the present. :class:`ERA5LandProvider` writes one UTC day per partition of a
hydrology-oriented subset (:data:`DEFAULT_VARIABLES`) into ``bkr/ifs/era5_land/hourly.icechunk``
along ``time``, with the grid sorted south to north and longitudes on -180 to 180.

Accumulated fields (precipitation, evaporation, runoff, radiation) are kept as the CDS
delivers them: the value at hour ``h`` accumulates from 00 UTC of the same day, except
00 UTC itself, which holds the previous day's 24-hour total. :func:`deaccumulate` turns a
day's hours into hourly amounts.

Credentials come from ``CDSAPI_URL``/``CDSAPI_KEY``, falling back to ``~/.cdsapirc``.

Licence: ERA5-Land is produced by ECMWF for Copernicus under the Licence to Use Copernicus
Products (open, with attribution, https://cds.climate.copernicus.eu/api/v2/terms/static/
licence-to-use-copernicus-products.pdf). Attribute as "Contains modified Copernicus
Climate Change Service information [year]" and cite doi:10.24381/cds.e2161bac.
"""

from __future__ import annotations

import os
import pathlib
from typing import Any, List, Sequence

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.dataset import make_lat_lon_coords_consistent
from planetary_datasets.config import Config
from planetary_datasets.providers.glofas import (
    cds_client,
    extract_netcdfs,
    retrieve_to,
    variables_token,
)

DATASET = "reanalysis-era5-land"
CDS_URL = "https://cds.climate.copernicus.eu/api"
#: Days ERA5-Land trails the present by.
LATENCY_DAYS = 6
HOURS = tuple(f"{h:02d}:00" for h in range(24))

#: Hydrology subset: temperature, humidity, wind, pressure, precipitation, radiation, snow,
#: soil moisture, evaporation and runoff.
DEFAULT_VARIABLES: tuple[str, ...] = (
    "2m_temperature",
    "2m_dewpoint_temperature",
    "skin_temperature",
    "surface_pressure",
    "10m_u_component_of_wind",
    "10m_v_component_of_wind",
    "total_precipitation",
    "surface_solar_radiation_downwards",
    "surface_thermal_radiation_downwards",
    "snow_depth_water_equivalent",
    "snow_cover",
    "volumetric_soil_water_layer_1",
    "volumetric_soil_water_layer_2",
    "volumetric_soil_water_layer_3",
    "volumetric_soil_water_layer_4",
    "total_evaporation",
    "potential_evaporation",
    "surface_runoff",
    "sub_surface_runoff",
)
#: Short names of the accumulated fields in the NetCDF files.
ACCUMULATED: tuple[str, ...] = ("tp", "ssrd", "strd", "e", "pev", "sro", "ssro")

#: Chunking applied before writing: a day by 450-degree tiles of 4.5 degrees.
DEFAULT_CHUNKS: dict[str, int] = {"time": 24, "latitude": 450, "longitude": 450}

ATTRS = {
    "title": "ERA5-Land hourly land-surface reanalysis",
    "source": "https://doi.org/10.24381/cds.e2161bac",
    "institution": "ECMWF, for the Copernicus Climate Change Service",
    "license": "Licence to Use Copernicus Products",
    "attribution": "Contains modified Copernicus Climate Change Service information; "
    "Munoz Sabater, J. (2019): ERA5-Land hourly data from 1950 to present. Copernicus "
    "Climate Change Service (C3S) Climate Data Store (CDS), doi:10.24381/cds.e2161bac",
    "accumulation": "accumulated fields run from 00 UTC of the day; the 00 UTC value is the "
    "previous day's 24 h total",
}


def deaccumulate(da: xr.DataArray, previous_last: xr.DataArray | None = None) -> xr.DataArray:
    """Hourly amounts from one day of an accumulated field.

    Args:
        da: 24 hourly values, 00 UTC to 23 UTC. Hours 1 to 23 accumulate from 00 UTC; hour 0
            holds the previous day's 24 h total.
        previous_last: The preceding day's 23 UTC value; with it hour 0 becomes the amount
            of the 23-24 UTC hour of the previous day, without it hour 0 is left as the
            24 h total (NaN is returned there instead of a wrong hourly amount).
    """
    values = da.values.astype("float64")
    out = np.empty_like(values)
    out[1] = values[1]
    out[2:] = values[2:] - values[1:-1]
    if previous_last is None:
        out[0] = np.nan
    else:
        out[0] = values[0] - previous_last.values
    return da.copy(data=out.astype(da.dtype))


class ERA5LandProvider(BaseProvider):
    """One UTC day of ERA5-Land, retrieved as a single CDS request.

    Args:
        config: The configuration; defaults to the process-wide one.
        archive_dir: Where retrieved files are kept; defaults under the data directory.
        variables: CDS variable names; defaults to :data:`DEFAULT_VARIABLES`.
        area: ``(north, west, south, east)`` to retrieve a region only. A regional ERA5-Land
            store needs its own ``store_prefix``.
        chunks: Chunk sizes applied before writing.
    """

    name = "era5-land"
    dataset = DATASET
    append_dim = "time"
    store_prefix = "bkr/ifs/era5_land/hourly.icechunk"
    partition_freq = "D"
    start_date = pd.Timestamp("1950-01-01")

    def __init__(
        self,
        config: Config | None = None,
        archive_dir: str | os.PathLike | None = None,
        variables: Sequence[str] = DEFAULT_VARIABLES,
        area: Sequence[float] | None = None,
        chunks: dict[str, int] | None = None,
    ):
        super().__init__(config=config)
        self._archive_dir = pathlib.Path(archive_dir) if archive_dir is not None else None
        self.variables = list(variables)
        self.area = list(area) if area is not None else None
        self.chunks = dict(DEFAULT_CHUNKS if chunks is None else chunks)

    @property
    def archive_dir(self) -> pathlib.Path:
        """Where retrieved files are kept."""
        if self._archive_dir is not None:
            return self._archive_dir
        return self.config.data_dir / "era5_land"

    def request_for(self, it: pd.Timestamp) -> dict[str, Any]:
        """The CDS request for the UTC day starting at ``it``."""
        it = pd.Timestamp(it)
        request: dict[str, Any] = {
            "variable": list(self.variables),
            "year": f"{it.year:04d}",
            "month": f"{it.month:02d}",
            "day": f"{it.day:02d}",
            "time": list(HOURS),
            "data_format": "netcdf",
            "download_format": "unarchived",
        }
        if self.area is not None:
            request["area"] = self.area
        return request

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Retrieve the day, or nothing while it is within :data:`LATENCY_DAYS` of now."""
        it = pd.Timestamp(it)
        if it + pd.Timedelta(days=1 + LATENCY_DAYS) > pd.Timestamp.now(tz="UTC").tz_localize(None):
            logger.debug(f"{self.name}: {it:%Y-%m-%d} is not available yet")
            return []
        client = cds_client(self.config, url=CDS_URL)
        token = variables_token(self.variables)
        target = self.archive_dir / f"era5_land_{it:%Y%m%d}_{token}.nc"
        return [str(retrieve_to(client, self.dataset, self.request_for(it), target))]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The day's file on ``time`` / ``latitude`` / ``longitude``."""
        scratch = pathlib.Path(temp_dir) if temp_dir is not None else self.config.scratch_dir
        members = extract_netcdfs(input_files, scratch / "era5-land-extract")
        if not members:
            raise ValueError(f"{self.name}: no NetCDF members found for {it}")
        ds = xr.merge([xr.open_dataset(m) for m in sorted(members)], compat="override")
        ds = ds.rename({"valid_time": "time"}) if "valid_time" in ds.dims else ds
        ds = ds.drop_vars([v for v in ("expver", "number") if v in ds.variables])
        ds = make_lat_lon_coords_consistent(ds).sortby("time")
        day = pd.Timestamp(it).normalize()
        times = pd.DatetimeIndex(ds["time"].values)
        if len(times) != 24 or times[0] != day or times[-1] != day + pd.Timedelta(hours=23):
            raise ValueError(f"{self.name}: {day:%Y-%m-%d} has {len(times)} hours, expected 24")
        ds.attrs = dict(ATTRS)
        return ds.chunk({dim: size for dim, size in self.chunks.items() if dim in ds.dims})


__all__ = ["ACCUMULATED", "DEFAULT_VARIABLES", "ERA5LandProvider", "deaccumulate"]
