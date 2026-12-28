"""NCEP Stage IV multi-sensor precipitation analysis (CONUS, 4.7625 km).

Stage IV is NCEP's mosaic of the River Forecast Centres' hourly gauge-corrected radar
precipitation analyses. NCEP issues it as 1 h, 6 h and 24 h accumulations on a polar
stereographic grid (HRAP, 1121 x 881 points).

Source: ``https://nomads.ncep.noaa.gov/pub/data/nccf/com/pcpanl/prod/pcpanl.YYYYMMDD/``,
files ``st4_conus.YYYYMMDDHH.{01h,06h,24h}.grb2``, the timestamp being the *end* of the
accumulation. The archive is not on the NOAA Open Data Dissemination AWS buckets, and NOMADS
keeps only about the last 8-10 days, so a byte-range virtual store would dangle as the files
age out. The grids are small (0.3-0.5 MB per file) and so the least-copy option that survives
is to copy them into Icechunk as they are issued. The longer archive (2002 onward) is held by
NCAR's EOL archive behind a login and is not read here.

RFCs re-issue recent hours as late gauge reports and manual QC arrive, so ingest a partition
at least two days after its valid time (the Dagster asset does).

One store per accumulation length (``bkr/precipradar/stage4_conus_{1h,6h,24h}.icechunk``), each
with a ``precip_<acc>`` variable in kg m-2 (= mm), on ``time`` (valid time, end of the
accumulation) x ``y`` x ``x``. ``y``/``x`` are metres in the grid's polar stereographic
projection (``crs`` variable, CF ``grid_mapping``); ``latitude``/``longitude`` are 2-D.

Licence: NOAA / NWS data are US Government works in the public domain.
"""

from __future__ import annotations

import pathlib
from typing import List

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import download_one

NOMADS_ROOT = "https://nomads.ncep.noaa.gov/pub/data/nccf/com/pcpanl/prod"
LICENSE = "US Government work, public domain (NOAA/NWS/NCEP)"
SOURCE_URL = "https://nomads.ncep.noaa.gov/pub/data/nccf/com/pcpanl/prod/"
ATTRIBUTION = "NOAA/NWS/NCEP Stage IV precipitation analysis"
#: The USER_AGENT used for requests: generic, no personal details.
USER_AGENT = "planetary-datasets (stage4)"

#: Accumulation length in hours -> cadence of the valid times in the archive.
ACCUMULATIONS: dict[int, str] = {1: "1h", 6: "6h", 24: "24h"}
#: Hours of the day (UTC) at which each accumulation is issued.
VALID_HOURS: dict[int, tuple[int, ...]] = {
    1: tuple(range(24)),
    6: (0, 6, 12, 18),
    24: (12,),
}
PROJ4 = "+proj=stere +lat_0=90 +lat_ts=60 +lon_0=-105 +R=6371200 +units=m +no_defs"


def stage4_url(valid: pd.Timestamp, acc_hours: int, region: str = "conus") -> str:
    """URL of the Stage IV file for the accumulation ending at ``valid``."""
    v = pd.Timestamp(valid)
    return f"{NOMADS_ROOT}/pcpanl.{v:%Y%m%d}/st4_{region}.{v:%Y%m%d%H}.{acc_hours:02d}h.grb2"


def projected_axes(lat0: float, lon0: float, dx: float, dy: float, nx: int, ny: int):
    """``(x, y)`` in metres of the grid whose first point is ``(lat0, lon0)``."""
    from pyproj import Transformer

    x0, y0 = Transformer.from_crs("EPSG:4326", PROJ4, always_xy=True).transform(lon0, lat0)
    return x0 + dx * np.arange(nx), y0 + dy * np.arange(ny)


def read_grib(path: str | pathlib.Path, acc_hours: int) -> xr.Dataset:
    """Read one Stage IV GRIB2 file into a ``(time, y, x)`` dataset (one time step)."""
    import eccodes

    with open(path, "rb") as fh:
        handle = eccodes.codes_grib_new_from_file(fh)
        if handle is None:
            raise ValueError(f"no GRIB message in {path}")
        try:
            g = {
                k: eccodes.codes_get(handle, k)
                for k in (
                    "Ni",
                    "Nj",
                    "DxInMetres",
                    "DyInMetres",
                    "latitudeOfFirstGridPointInDegrees",
                    "longitudeOfFirstGridPointInDegrees",
                    "jScansPositively",
                    "validityDate",
                    "validityTime",
                )
            }
            length = int(eccodes.codes_get(handle, "lengthOfTimeRange"))
            vals = eccodes.codes_get_double_array(handle, "values")
            missing = eccodes.codes_get(handle, "missingValue")
            lats = eccodes.codes_get_double_array(handle, "latitudes")
            lons = eccodes.codes_get_double_array(handle, "longitudes")
        finally:
            eccodes.codes_release(handle)

    if length != acc_hours:
        raise ValueError(f"{path}: accumulation is {length} h, expected {acc_hours} h")
    ny, nx = g["Nj"], g["Ni"]
    data = np.asarray(vals, dtype="float32").reshape(ny, nx)
    data[np.asarray(vals).reshape(ny, nx) == missing] = np.nan
    lon = np.asarray(lons).reshape(ny, nx)
    lon = np.where(lon > 180, lon - 360, lon).astype("float32")
    lat = np.asarray(lats).reshape(ny, nx).astype("float32")
    sign = 1.0 if g["jScansPositively"] else -1.0
    lon0 = g["longitudeOfFirstGridPointInDegrees"]
    x, y = projected_axes(
        g["latitudeOfFirstGridPointInDegrees"],
        lon0 - 360 if lon0 > 180 else lon0,
        g["DxInMetres"],
        sign * g["DyInMetres"],
        nx,
        ny,
    )
    valid = pd.Timestamp(f"{g['validityDate']:08d} {g['validityTime']:04d}")
    name = f"precip_{ACCUMULATIONS[acc_hours]}"
    ds = xr.Dataset(
        {
            name: (
                ("time", "y", "x"),
                data[None],
                {
                    "long_name": f"Stage IV {acc_hours}-hour precipitation accumulation",
                    "units": "kg m-2",
                    "standard_name": "lwe_thickness_of_precipitation_amount",
                    "cell_methods": f"time: sum (interval: {acc_hours} hours)",
                    "grid_mapping": "crs",
                },
            ),
            "crs": ((), np.int32(0), {"grid_mapping_name": "polar_stereographic", "proj4": PROJ4}),
        },
        coords={
            "time": ("time", [valid], {"long_name": "end of accumulation period"}),
            "y": ("y", y, {"units": "m", "axis": "Y"}),
            "x": ("x", x, {"units": "m", "axis": "X"}),
            "latitude": (("y", "x"), lat, {"units": "degrees_north"}),
            "longitude": (("y", "x"), lon, {"units": "degrees_east"}),
        },
    )
    ds.attrs.update(
        title=f"NCEP Stage IV {acc_hours}-hour precipitation, CONUS",
        source="NCEP/EMC Stage IV multi-sensor precipitation analysis (st4_conus GRIB2)",
        source_url=SOURCE_URL,
        license=LICENSE,
        attribution=ATTRIBUTION,
    )
    return ds


class Stage4Provider(BaseProvider):
    """Stage IV CONUS precipitation, one store per accumulation length.

    Args:
        acc_hours: 1, 6 or 24.
    """

    append_dim = "time"
    alignment_coords = ("x", "y")
    coord_atol = 1.0
    guard_memory = False

    def __init__(self, acc_hours: int = 1, config=None):
        """Build the provider for one accumulation length."""
        if acc_hours not in ACCUMULATIONS:
            raise ValueError(f"acc_hours must be one of {sorted(ACCUMULATIONS)}")
        super().__init__(config)
        self.acc_hours = acc_hours
        self.name = f"stage4_conus_{ACCUMULATIONS[acc_hours]}"
        self.store_prefix = f"bkr/precipradar/{self.name}.icechunk"

    def valid_times(self, start: pd.Timestamp, end: pd.Timestamp) -> pd.DatetimeIndex:
        """Valid times issued between ``start`` and ``end`` inclusive."""
        days = pd.date_range(
            pd.Timestamp(start).normalize(), pd.Timestamp(end).normalize(), freq="D"
        )
        times = [d + pd.Timedelta(h, "h") for d in days for h in VALID_HOURS[self.acc_hours]]
        return pd.DatetimeIndex([t for t in times if start <= t <= end])

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the file for valid time ``it``; [] when NOMADS no longer (or not yet) has it."""
        it = pd.Timestamp(it)
        if it.hour not in VALID_HOURS[self.acc_hours] or it.minute:
            return []
        dest = pathlib.Path(temp_dir) / f"{self.name}_{it:%Y%m%d%H}.grb2"
        got = download_one(
            stage4_url(it, self.acc_hours),
            dest,
            storage_options={"headers": {"User-Agent": USER_AGENT}},
        )
        if got is None:
            logger.info(f"{self.name}: {it} not available upstream")
            return []
        return [str(got)]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        """One time step as a dataset."""
        return read_grib(input_files[0], self.acc_hours)


class Stage4HourlyProvider(Stage4Provider):
    """Stage IV 1 h accumulations, ``bkr/precipradar/stage4_conus_1h.icechunk``."""

    def __init__(self, config=None):
        """Build the provider."""
        super().__init__(1, config)


class Stage4SixHourlyProvider(Stage4Provider):
    """Stage IV 6 h accumulations, ``bkr/precipradar/stage4_conus_6h.icechunk``."""

    def __init__(self, config=None):
        """Build the provider."""
        super().__init__(6, config)


class Stage4DailyProvider(Stage4Provider):
    """Stage IV 24 h accumulations (ending 12 UTC), ``bkr/precipradar/stage4_conus_24h.icechunk``."""

    def __init__(self, config=None):
        """Build the provider."""
        super().__init__(24, config)
