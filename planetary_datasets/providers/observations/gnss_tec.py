"""Gridded GNSS total electron content (TEC) maps: NOAA SWPC GloTEC and IGS combined GIMs.

* :class:`GloTECProvider` -- NOAA SWPC GloTEC assimilative global TEC (10-minute, 2.5 x 5 degree)
  from the daily NetCDF files at ``services.swpc.noaa.gov``. Only the last ~590 days stay
  online, so the daily asset must keep running. Licence: NWS/NOAA public domain
  (https://www.weather.gov/disclaimer).
* :class:`IGSGimProvider` -- IGS combined final global ionosphere maps (IONEX, 1998 on;
  2-hourly; final where published, else rapid) from the anonymous ESA GSSC FTP.
  Licence: IGS Data and Product Disclaimer and Terms of Use ("openly available for use
  without restriction", attribution required).

One partition is one UTC day for both.
"""

from __future__ import annotations

import gzip
import pathlib
import re
import subprocess
from typing import List

import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.download import download_one
from planetary_datasets.common.store import existing_times

GLOTEC_ROOT = "https://services.swpc.noaa.gov/products/glotec/netcdf_2d_urt"
GSSC_ROOT = "ftp://gssc.esa.int/gnss/products/ionex"
USER_AGENT = {"User-Agent": "planetary-datasets (gnss-tec)"}

GLOTEC_ATTRS = {
    "title": "NOAA SWPC GloTEC global total electron content",
    "source": "NOAA Space Weather Prediction Center GloTEC",
    "source_url": "https://services.swpc.noaa.gov/products/glotec/",
    "license": "Public domain (NOAA/NWS); https://www.weather.gov/disclaimer",
    "attribution": "NOAA/NWS Space Weather Prediction Center, GloTEC",
}
IGS_ATTRS = {
    "title": "IGS combined final global ionosphere maps (vertical TEC)",
    "source": "International GNSS Service ionosphere working group, combined final GIM",
    "source_url": "https://igs.org/products/#ionosphere",
    "license": (
        "IGS Data and Product Disclaimer and Terms of Use: openly available for use without "
        "restriction, free of cost; cite and attribute IGS and its contributing "
        "organizations (https://www.igs.org/wp-content/uploads/2020/09/"
        "IGS-Data-and-Product-Disclaimer-and-Terms-of-Use-200805.pdf)"
    ),
    "attribution": "International GNSS Service (IGS) and the contributing Ionosphere Associate "
    "Analysis Centers (CODE, ESA, JPL, UPC, and others)",
    "units_note": "TEC in TECU (1e16 el/m2); height of the thin shell 450 km",
}


def naive_day(it) -> pd.Timestamp:
    """``it`` as a timezone-naive UTC midnight."""
    ts = pd.Timestamp(it)
    if ts.tzinfo is not None:
        ts = ts.tz_convert("UTC").tz_localize(None)
    return ts.normalize()


class _DayProvider(BaseProvider):
    """Daily partitions whose first epoch need not be midnight."""

    append_dim = "time"
    attrs: dict = {}

    def missing_timesteps(self, desired: pd.DatetimeIndex) -> List[pd.Timestamp]:
        """The days in ``desired`` with no stored epoch inside them."""
        times = existing_times(self.get_icechunk_repo(), append_dim=self.append_dim)
        if not times.size:
            return [naive_day(d) for d in desired]
        out = []
        for day in desired:
            day = naive_day(day)
            if not (
                (times >= np.datetime64(day)) & (times < np.datetime64(day + pd.Timedelta("1D")))
            ).any():
                out.append(day)
        return out


class GloTECProvider(_DayProvider):
    """NOAA SWPC GloTEC, one UTC day of 10-minute global maps per partition."""

    name = "swpc-glotec"
    store_prefix = "bkr/obs/swpc_glotec.icechunk"
    keepbits = 12
    keepbits_exact = ("quality",)
    attrs = GLOTEC_ATTRS

    def fetch(self, it, temp_dir=None, **kwargs) -> List[str]:
        day = naive_day(it)
        if day >= pd.Timestamp.utcnow().tz_localize(None).normalize():
            return []  # the current day's file is still being filled
        url = f"{GLOTEC_ROOT}/GloTEC_TEC_{day:%Y_%m_%d}.nc"
        path = download_one(
            url,
            pathlib.Path(temp_dir) / pathlib.Path(url).name,
            storage_options={"headers": USER_AGENT},
        )
        if path is None:
            logger.info(f"{self.name}: no file for {day:%Y-%m-%d}")
            return []
        return [str(path)]

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        ds = xr.open_dataset(input_files[0]).load()
        ds = ds.rename(latitude="lat", longitude="lon").sortby(["time", "lat", "lon"])
        day = naive_day(it)
        ds = ds.sel(time=slice(day, day + pd.Timedelta("1D") - pd.Timedelta("1s")))
        ds["quality_flag"] = ds["quality_flag"].astype("int16")
        units = {"TEC": "TECU", "NmF2": "m-3", "hmF2": "km", "anomaly": "TECU"}
        for var, unit in units.items():
            ds[var].attrs["units"] = unit
        ds.attrs = dict(self.attrs)
        return ds


def read_ionex_maps(
    text: str,
) -> tuple[pd.DatetimeIndex, np.ndarray, np.ndarray, dict[str, np.ndarray]]:
    """Parse the TEC and RMS maps of an IONEX file.

    Returns ``(epochs, lat, lon, {"tec": ..., "tec_rms": ...})`` with maps in TECU shaped
    ``(time, lat, lon)``, latitude ascending and NaN where the file has 9999. The RMS entry
    is absent when the file carries none.
    """
    lines = text.splitlines()
    exponent, lat_axis, lon_axis = -1, None, None
    start = 0
    for i, line in enumerate(lines):
        label = line[60:].strip()
        if label == "EXPONENT":
            exponent = int(line[:60])
        elif label == "LAT1 / LAT2 / DLAT":
            lat_axis = [float(x) for x in line[:60].split()]
        elif label == "LON1 / LON2 / DLON":
            lon_axis = [float(x) for x in line[:60].split()]
        elif label == "END OF HEADER":
            start = i + 1
            break
    if lat_axis is None or lon_axis is None:
        raise ValueError("IONEX header lacks LAT1/LON1 axes")
    lat = np.round(np.arange(lat_axis[0], lat_axis[1] + lat_axis[2] / 2, lat_axis[2]), 4)
    lon = np.round(np.arange(lon_axis[0], lon_axis[1] + lon_axis[2] / 2, lon_axis[2]), 4)
    scale = 10.0**exponent

    maps: dict[str, dict[pd.Timestamp, np.ndarray]] = {"TEC": {}, "RMS": {}}
    kind = epoch = grid = None
    row = -1
    buf: list[float] = []

    def flush():
        if grid is not None and buf:
            grid[row] = np.array(buf[: lon.size], dtype="float64")

    for line in lines[start:]:
        label = line[60:].strip()
        if label in ("START OF TEC MAP", "START OF RMS MAP"):
            kind = label.split()[2]
            grid = np.full((lat.size, lon.size), 9999.0)
            row, buf = -1, []
        elif label == "EPOCH OF CURRENT MAP" and grid is not None:
            y, mo, d, h, mi, s = (int(float(x)) for x in line[:60].split()[:6])
            epoch = pd.Timestamp(year=y, month=mo, day=d, hour=h, minute=mi, second=s)
        elif label == "LAT/LON1/LON2/DLON/H" and grid is not None:
            flush()
            row += 1
            buf = []
        elif label in ("END OF TEC MAP", "END OF RMS MAP") and grid is not None:
            flush()
            maps[kind][epoch] = grid
            grid = None
        elif label.startswith("START OF") or label.startswith("END OF"):
            grid = None  # height maps and aux blocks are not kept
        elif grid is not None and row >= 0:
            buf.extend(float(line[j : j + 5]) for j in range(0, len(line.rstrip()), 5))

    epochs = pd.DatetimeIndex(sorted(maps["TEC"]))
    if not len(epochs):
        raise ValueError("IONEX file holds no TEC maps")
    out = {}
    for key, name in (("TEC", "tec"), ("RMS", "tec_rms")):
        if not maps[key]:
            continue
        stack = np.stack([maps[key].get(e, np.full((lat.size, lon.size), 9999.0)) for e in epochs])
        stack = np.where(stack == 9999.0, np.nan, stack * scale).astype("float32")
        out[name] = stack
    order = np.argsort(lat)
    return (
        epochs,
        lat[order].astype("float32"),
        lon.astype("float32"),
        {k: v[:, order] for k, v in out.items()},
    )


def ionex_to_dataset(text: str, day: pd.Timestamp) -> xr.Dataset:
    """The maps of one IONEX file that fall on UTC ``day`` (the closing midnight is dropped)."""
    epochs, lat, lon, maps = read_ionex_maps(text)
    keep = (epochs >= day) & (epochs < day + pd.Timedelta("1D"))
    ds = xr.Dataset(
        {k: (("time", "lat", "lon"), v[keep]) for k, v in maps.items()},
        coords={"time": epochs[keep].values.astype("datetime64[ns]"), "lat": lat, "lon": lon},
    )
    ds["tec"].attrs["units"] = "TECU"
    if "tec_rms" in ds:
        ds["tec_rms"].attrs["units"] = "TECU"
    return ds


def gunzip_text(path: str | pathlib.Path) -> str:
    """Contents of a ``.gz`` or legacy ``.Z`` (compress) file as text."""
    path = str(path)
    if path.endswith(".gz"):
        with gzip.open(path, "rt", errors="replace") as f:
            return f.read()
    # gzip -dc reads LZW ``.Z`` as well.
    return subprocess.run(["gzip", "-dc", path], check=True, capture_output=True).stdout.decode(
        errors="replace"
    )


class IGSGimProvider(_DayProvider):
    """IGS combined global ionosphere maps, one UTC day per partition.

    Files are tried final first: ``IGS0OPSFIN`` (2-hourly), the legacy ``igsgDDD0.YYi.Z``
    (the final product before ~2023), then, for days older than :attr:`rapid_after_days`,
    the rapid ``IGS0OPSRAP`` combination, because the final one has long gaps (for example
    most of 2024-10 to 2025-06 and 2026-06 on). ``final`` is 1 for a final map, 0 for rapid.
    """

    name = "igs-gim-tec"
    store_prefix = "bkr/obs/igs_gim_tec.icechunk"
    keepbits = None
    attrs = IGS_ATTRS
    rapid_after_days = 20

    @staticmethod
    def candidates(day: pd.Timestamp) -> List[str]:
        """URLs to try for ``day``, final products first and the rapid one last."""
        doy = f"{day:%j}"
        base = f"{GSSC_ROOT}/{day:%Y}/{doy}"
        stem = f"{base}/IGS0OPS%s_{day:%Y}{doy}0000_01D_02H_GIM.INX.gz"
        return [stem % "FIN", f"{base}/igsg{doy}0.{day:%y}i.Z", stem % "RAP"]

    def fetch(self, it, temp_dir=None, **kwargs) -> List[str]:
        day = naive_day(it)
        age = pd.Timestamp.utcnow().tz_localize(None).normalize() - day
        for url in self.candidates(day):
            if "OPSRAP" in url and age < pd.Timedelta(days=self.rapid_after_days):
                continue
            path = download_one(
                url, pathlib.Path(temp_dir) / pathlib.Path(url).name, retries=2, backoff=0.5
            )
            if path is not None:
                return [str(path)]
        logger.info(f"{self.name}: no IGS GIM yet for {day:%Y-%m-%d}")
        return []

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        ds = ionex_to_dataset(gunzip_text(input_files[0]), naive_day(it))
        if not ds.sizes["time"]:
            raise ValueError(f"{input_files[0]} holds no map inside {naive_day(it):%Y-%m-%d}")
        final = 0 if "OPSRAP" in str(input_files[0]) else 1
        ds["final"] = ("time", np.full(ds.sizes["time"], final, dtype="int8"))
        ds["final"].attrs["description"] = "1 = IGS final combination, 0 = IGS rapid combination"
        ds.attrs = dict(self.attrs)
        return ds
