"""Nadir altimeter along-track sea level anomaly, NASA-SSH reference missions (PO.DAAC).

``bkr/obs/altimetry_sla.icechunk`` holds the daily along-track files of
``NASA_SSH_REF_ALONGTRACK_V11`` (TOPEX/Poseidon, Jason-1/2/3 and Sentinel-6 MF, one
standardised series, from 1992-10): every observation on one ``time`` axis in time order,
with the file's own variables and no correction applied or removed at ingest, so that the
reader chooses::

    ssha, ssha_smoothed   anomaly against the DTU21 mean sea surface (m)
    dac, inv_bar_cor      dynamic atmosphere and inverse barometer corrections (m)
    oer                   orbit error reduction (m)
    latitude, longitude   (longitude 0..360 as published)
    cycle, pass           satellite cycle and pass numbers
    nasa_flag, median_filter_flag, basin_flag, source_flag (15 source-mission flags)

The granules are small (about 2.5 MB a day) and a variable-length series, so they are
copied, not referenced; a reader needs no Earthdata login.

Not covered: the Sentinel-6 MF NRT along-track product
(``JASON_CS_S6A_L2_ALT_LR_STD_OST_NRT_F``), one file per pass, is a separate store.

Source: https://podaac.jpl.nasa.gov/dataset/NASA_SSH_REF_ALONGTRACK_V11
"""

from __future__ import annotations

import pathlib
from typing import List

import h5py
import numpy as np
import pandas as pd
import xarray as xr
import zarr

from planetary_datasets.base import BaseProvider
from planetary_datasets.common.earthdata import EarthdataHttpStore, granules
from planetary_datasets.providers.virtualized.earthdata_virtual import data_link, https_to_s3
from planetary_datasets.providers.virtualized.virtual_repo import committed_times

SHORT_NAME = "NASA_SSH_REF_ALONGTRACK_V11"
VERSION = "1.1"
FLOAT_VARS = ("ssha", "ssha_smoothed", "dac", "inv_bar_cor", "oer")
INT_VARS = ("cycle", "pass", "basin_flag", "nasa_flag", "median_filter_flag")
ATTRS = {
    "title": "NASA-SSH along-track sea surface height anomaly, reference missions v1.1",
    "source": "PO.DAAC NASA_SSH_REF_ALONGTRACK_V11, copied; no correction applied or removed",
    "mean_sea_surface": "DTU21",
    "source_url": "https://podaac.jpl.nasa.gov/dataset/NASA_SSH_REF_ALONGTRACK_V11",
    "license": "NASA Earth Science data, open and free of restrictions (NASA Earth Science "
    "Data and Information Policy); acknowledge the data provider",
    "attribution": "NASA Sea Level Change Team / NASA JPL PO.DAAC, dataset "
    "NASA_SSH_REF_ALONGTRACK_V11 (NASA-SSH along-track reference missions, version 1.1)",
}


def read_day(path: pathlib.Path) -> xr.Dataset:
    """A daily file as one ``time`` axis in time order; fills become NaN, nothing else changes."""
    with h5py.File(path, "r") as f:
        epoch = f["time"].attrs.get("units", b"")
        epoch = epoch.decode() if isinstance(epoch, bytes) else str(epoch)
        seconds = f["time"][...]
        cols: dict[str, tuple] = {}
        for name in FLOAT_VARS:
            values = f[name][...].astype("float64")
            fill = f[name].attrs.get("_FillValue")
            if fill is not None:
                values[values == np.asarray(fill).item()] = np.nan
            cols[name] = (("time",), values)
        for name in ("latitude", "longitude"):
            cols[name] = (("time",), f[name][...])
        for name in INT_VARS:
            cols[name] = (("time",), f[name][...])
        cols["source_flag"] = (("time", "source"), f["source_flag"][...])
    if not epoch.startswith("seconds since"):
        raise ValueError(f"{path.name}: unexpected time units {epoch!r}")
    times = pd.Timestamp(epoch.removeprefix("seconds since ").strip()) + pd.to_timedelta(
        seconds, unit="s"
    )
    ds = xr.Dataset(cols, coords={"time": times.values.astype("datetime64[ns]")})
    return ds.isel(time=np.argsort(ds["time"].values, kind="stable"))


class AltimetrySlaProvider(BaseProvider):
    """One UTC day of NASA-SSH along-track observations per partition."""

    name = "altimetry_sla"
    append_dim = "time"
    store_prefix = "bkr/obs/altimetry_sla.icechunk"
    start = "1992-10-25"
    guard_memory = False
    alignment_coords = ()
    encoding_overrides = {
        v: {"compressors": zarr.codecs.BloscCodec(cname="zstd", clevel=3, shuffle="shuffle")}
        for v in (*FLOAT_VARS, "latitude", "longitude", *INT_VARS, "source_flag")
    }

    def missing_timesteps(self, desired: pd.DatetimeIndex) -> List[pd.Timestamp]:
        """Days in ``desired`` with no observation stored."""
        have = committed_times(self.get_icechunk_repo(), dim="time")
        days = set(pd.DatetimeIndex(have).normalize()) if len(have) else set()
        return [d for d in desired if pd.Timestamp(d).normalize() not in days]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download the day's file over HTTPS; ``[]`` when PO.DAAC lists none."""
        day = pd.Timestamp(it).normalize()
        entries = list(granules(SHORT_NAME, VERSION, day, day + pd.Timedelta(1, "D")))
        paths = []
        for entry in entries:
            bucket, key, _ = https_to_s3(data_link(entry))
            store = EarthdataHttpStore(
                f"https://archive.podaac.earthdata.nasa.gov/{bucket}", self.config
            )
            dest = pathlib.Path(temp_dir) / key.rsplit("/", 1)[1]
            size = store.head(key)["size"]
            dest.write_bytes(store.get_range(key, start=0, end=size))
            paths.append(str(dest))
        return paths

    def process(self, input_files: List[str], it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The day's observations; observations outside the UTC day are dropped."""
        parts = [read_day(pathlib.Path(p)) for p in input_files]
        ds = xr.concat(parts, dim="time") if len(parts) > 1 else parts[0]
        day = pd.Timestamp(it).normalize()
        t = ds["time"].values
        ds = ds.isel(
            time=(t >= day.to_datetime64()) & (t < (day + pd.Timedelta(1, "D")).to_datetime64())
        )
        return ds.chunk({"time": 65536}).assign_attrs(ATTRS)
