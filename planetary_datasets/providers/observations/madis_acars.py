"""MADIS public ACARS archive: aircraft eddy dissipation rate (EDR) reports.

``bkr/obs/madis_acars_edr.icechunk`` (:class:`MadisAcarsEdrProvider`) holds the ACARS/AMDAR
reports of the NOAA MADIS public archive that carry an in-situ EDR (``medEDR`` or
``maxEDR``, m^(2/3) s^-1), with the position, pressure altitude, temperature, wind, humidity
and QC flags of the same report, one row per report along a ragged ``time`` dimension.
Hourly netCDF files (``madisPublic1/data/archive/YYYY/MM/DD/point/acars/netcdf/
YYYYMMDD_HH00.gz``) exist from July 2001; one partition is one UTC day (24 files).

Aircraft identity
    The files carry an FSL-encrypted tail number (``en_tailNumber``), and ``flight`` and
    ``tailNumber`` as dummies. None is stored: the tail number is replaced by a salted
    one-way hash (:mod:`planetary_datasets.common.aircraft_ids`, ``PIREP_ID_SALT``) in
    ``tail_hash``, so one aircraft's reports can be linked without naming it.

Rows with no EDR are not stored: they are the bulk of the archive and carry only
temperature and wind, which other stores hold. Absolute values of 9e4 and above are fill
and become NaN.

Licence: the MADIS restrictions page (https://madis.ncep.noaa.gov/madis_restrictions.shtml)
says aircraft data "is proprietary to the airlines providing the data" and that
redistribution of real-time data is prohibited, but "Archived data is available without
restriction." This store holds the archive only.
"""

from __future__ import annotations

import gzip
import pathlib
from concurrent.futures import ThreadPoolExecutor
from typing import List

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.common.aircraft_ids import hash_aircraft_ids, pirep_id_salt
from planetary_datasets.common.download import download_one, url_status
from planetary_datasets.common.row_dim import ROW_DIM
from planetary_datasets.providers.observations._points import (
    PointObservationProvider,
    clip_to_window,
)

BASE_URL = "https://madis-data.ncep.noaa.gov/madisPublic1/data/archive"
LICENSE_URL = "https://madis.ncep.noaa.gov/madis_restrictions.shtml"
USER_AGENT = "planetary-datasets (madis acars)"
#: First day the archive holds ACARS files for.
MADIS_ACARS_START = pd.Timestamp("2001-07-01")
#: Parallel hourly downloads per day.
DOWNLOAD_WORKERS = 6
#: Absolute values at or above this are fill (the archive uses 99999).
FILL_LIMIT = 9.0e4

#: Source variable -> (store name, units), numeric, float32.
NUMERIC = {
    "latitude": ("latitude", "degrees_north"),
    "longitude": ("longitude", "degrees_east"),
    "altitude": ("altitude", "m"),
    "GPSaltitude": ("gps_altitude", "m"),
    "baroAltitude": ("baro_altitude", "m"),
    "temperature": ("temperature", "K"),
    "dewpoint": ("dewpoint", "K"),
    "windDir": ("wind_direction", "degree"),
    "windSpeed": ("wind_speed", "m s-1"),
    "heading": ("heading", "degree"),
    "mach": ("mach", "1"),
    "trueAirSpeed": ("true_air_speed", "m s-1"),
    "waterVaporMR": ("water_vapor_mixing_ratio", "kg kg-1"),
    "downlinkedRH": ("relative_humidity", "1"),
    "medEDR": ("med_edr", "m2/3 s-1"),
    "maxEDR": ("max_edr", "m2/3 s-1"),
    "medTurbulence": ("med_turbulence", "m2/3 s-1"),
    "maxTurbulence": ("max_turbulence", "m2/3 s-1"),
    "turbIndex": ("turbulence_index", "1"),
    "vertAccel": ("vertical_acceleration", "m s-2"),
    "vertGust": ("vertical_gust", "m s-1"),
    "icingCondition": ("icing_condition", "1"),
}
#: Source QC summary (``DD``) characters and QC result words kept.
QC_FLAGS = {
    "medEDRDD": "med_edr_qc",
    "maxEDRDD": "max_edr_qc",
    "temperatureDD": "temperature_qc",
    "windSpeedDD": "wind_speed_qc",
    "altitudeDD": "altitude_qc",
}
QC_WORDS = {"medEDRQCR": "med_edr_qc_results", "maxEDRQCR": "max_edr_qc_results"}
#: Source text variable -> store name.
TEXT = {
    "origAirport": "origin_airport",
    "destAirport": "destination_airport",
    "tamdarCarrier": "carrier",
}
#: Source variables read; the rest of a file (QC departures, inventories) is skipped.
NEEDED = [
    "timeObs",
    "en_tailNumber",
    "tailNumber",
    *NUMERIC,
    *QC_FLAGS,
    *QC_WORDS,
    *TEXT,
]
ATTRS = {
    "source": "NOAA MADIS public archive, ACARS/AMDAR aircraft reports (madisPublic1)",
    "source_url": "https://madis-data.ncep.noaa.gov/madisPublic1/data/archive/",
    "license": "Archived data is available without restriction. "
    "(NOAA MADIS, aircraft data is proprietary to the airlines providing the data)",
    "license_url": LICENSE_URL,
    "attribution": "NOAA/NWS/NCEP MADIS; aircraft data provided by the participating airlines "
    "and their data providers",
    "identifiers": "tail numbers are salted one-way hashes (tail_hash); flight ids and raw "
    "tail numbers are not stored",
    "rows": "ACARS reports carrying an EDR (med_edr or max_edr)",
}


def _text(values: np.ndarray) -> np.ndarray:
    """Byte strings as stripped text, NUL and blanks removed, missing as ``""``."""
    out = []
    for v in values:
        if isinstance(v, bytes):
            v = v.decode("ascii", errors="ignore")
        out.append(str(v).replace("\x00", "").strip())
    return np.array(out, dtype=object)


def acars_to_dataset(raw: xr.Dataset, salt: bytes) -> xr.Dataset:
    """Shape one MADIS ACARS netCDF into EDR rows with hashed tail numbers."""
    n = raw.sizes.get("recNum", 0)
    if n == 0:
        return xr.Dataset(coords={"time": ("time", np.array([], "datetime64[ns]"))})

    def column(name: str) -> np.ndarray:
        if name in raw.variables:
            values = np.asarray(raw[name].values, dtype="float64").ravel()
        else:
            values = np.full(n, np.nan)
        values = np.where(np.isfinite(values) & (np.abs(values) < FILL_LIMIT), values, np.nan)
        return values

    seconds = np.asarray(raw["timeObs"].values, dtype="float64")
    has_edr = np.isfinite(column("medEDR")) | np.isfinite(column("maxEDR"))
    keep = has_edr & np.isfinite(seconds) & (seconds > 0)
    idx = np.flatnonzero(keep)
    times = (seconds[idx] * 1e9).astype("int64").astype("datetime64[ns]")
    order = np.argsort(times, kind="stable")
    raw, times = raw.isel(recNum=idx[order]), times[order]
    n = idx.size
    idx = np.arange(n)

    data = {}
    units = {}
    for source, (name, unit) in NUMERIC.items():
        data[name] = ("time", column(source)[idx].astype("float32"))
        units[name] = unit
    for source, name in {**QC_FLAGS}.items():
        if source in raw.variables:
            data[name] = ("time", _text(raw[source].values)[idx].astype("<U1"))
        else:
            data[name] = ("time", np.full(idx.size, "", dtype="<U1"))
    for source, name in QC_WORDS.items():
        values = (
            np.asarray(raw[source].values, dtype="int64")
            if source in raw.variables
            else np.zeros(n)
        )
        data[name] = ("time", values[idx].astype("int32"))
    for source, name in TEXT.items():
        values = _text(raw[source].values) if source in raw.variables else np.full(n, "", object)
        data[name] = ("time", values[idx])
    tail = "en_tailNumber" if "en_tailNumber" in raw.variables else "tailNumber"
    ids = _text(raw[tail].values)[idx] if tail in raw.variables else np.full(idx.size, "", object)
    data["tail_hash"] = ("time", hash_aircraft_ids(ids, salt))
    ds = xr.Dataset(data, coords={"time": ("time", times)}, attrs=dict(ATTRS))
    for name, unit in units.items():
        ds[name].attrs["units"] = unit
    return ds


class MadisAcarsEdrProvider(PointObservationProvider):
    """Daily ACARS EDR reports from the MADIS public archive (24 hourly files a day)."""

    name = "madis_acars_edr"
    append_dim = "time"
    #: New stores put rows on an unindexed ``observation`` dimension (``common.row_dim``).
    row_dim = ROW_DIM
    store_prefix = "bkr/obs/madis_acars_edr.icechunk"
    partition_freq = "D"
    #: A day is not a whole number of stored chunks (79,251 rows in the live store), so an
    #: append starts part-way through one. Without realigning, a day over the 200,000-row
    #: dask chunk failed with "would overlap multiple Dask chunks" (62 days by 2026-12-29).
    align_chunks = True

    @staticmethod
    def url(hour: pd.Timestamp) -> str:
        """The URL of the hourly file starting at ``hour``."""
        return f"{BASE_URL}/{hour:%Y/%m/%d}/point/acars/netcdf/{hour:%Y%m%d_%H}00.gz"

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the day's hourly files; ``[]`` when the archive holds none."""
        start, end = self.partition_bounds(it)
        if start < MADIS_ACARS_START:
            return []
        dest_dir = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("madis")
        dest_dir.mkdir(parents=True, exist_ok=True)
        hours = list(pd.date_range(start, end, freq="h", inclusive="left"))

        def get(hour: pd.Timestamp) -> str | None:
            url = self.url(hour)
            got = download_one(
                url,
                dest_dir / f"{hour:%Y%m%d_%H}00.gz",
                retries=4,
                backoff=3.0,
                timeout=300,
                storage_options={"headers": {"User-Agent": USER_AGENT}},
            )
            if got is None and url_status(url) not in (404, 410):
                raise RuntimeError(f"could not download {url}")
            return str(got) if got is not None else None

        with ThreadPoolExecutor(max_workers=DOWNLOAD_WORKERS) as pool:
            paths = [p for p in pool.map(get, hours) if p is not None]
        if not paths:
            logger.info(f"MADIS holds no ACARS files for {start:%Y-%m-%d}")
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Read the hourly files, keep EDR rows, hash tail numbers, clip to the day."""
        salt = pirep_id_salt(self.config)
        frames = []
        scratch = pathlib.Path(temp_dir) if temp_dir is not None else self.local_dir("madis")
        for path in input_files:
            unzipped = scratch / (pathlib.Path(path).stem + ".nc")
            with gzip.open(path, "rb") as src, open(unzipped, "wb") as dst:
                dst.write(src.read())
            try:
                with xr.open_dataset(unzipped, decode_times=False, decode_cf=False) as raw:
                    wanted = [name for name in NEEDED if name in raw.variables]
                    part = acars_to_dataset(raw[wanted].load(), salt)
            finally:
                unzipped.unlink(missing_ok=True)
            if part.sizes["time"]:
                frames.append(part)
        start, end = self.partition_bounds(it)
        if not frames:
            raise ValueError(f"no ACARS EDR reports in {start:%Y-%m-%d}")
        ds = clip_to_window(xr.concat(frames, dim="time"), start, end)
        order = np.argsort(ds["time"].values, kind="stable")
        ds = ds.isel(time=order)
        ds.attrs.update(ATTRS)
        if ds.sizes["time"] == 0:
            raise ValueError(f"no ACARS EDR reports in {start:%Y-%m-%d}")
        return ds.chunk({"time": min(200_000, ds.sizes["time"])})


__all__ = ["MadisAcarsEdrProvider", "acars_to_dataset"]
