"""ALAMO air-launched profiling floats, NCEI accession 0210577 (2014-07-15 to 2018-11-11).

The Air-Launched Autonomous Micro Observer (ALAMO) is a small profiling float dropped
from aircraft, here into tropical cyclones and other hard-to-reach ocean. NCEI archives
the Woods Hole Oceanographic Institution set as accession 0210577 (v1.1): one Argo-style
multi-cycle NetCDF file per float (62 floats, ~24,500 profiles, 219 MB) of RBR or SeaBird
CTD temperature and salinity against pressure, with the Argo QC flags.
https://www.ncei.noaa.gov/archive/accession/0210577

The archive is closed, so the whole set is one partition, ledger key :data:`PARTITION`.

Layout. A flat ragged store, ``bkr/obs/alamo_ncei_0210577.icechunk``, with the same three
dimensions as the GTSPP store (:func:`~planetary_datasets.providers.observations.gtspp.open_gtspp`
style, :func:`open_alamo` reads it):

* ``profile``: one row per profile, ordered by time: ``time`` (UTC, ``juld`` rounded to
  the second), ``juld`` (days since 1950 as published), ``latitude``, ``longitude``,
  ``juld_qc``, ``position_qc``, ``platform_number`` (the float serial number),
  ``cycle_number``, ``direction``, ``data_mode``, ``vertical_sampling_scheme``,
  ``source_file``, and ``profile_level_start`` / ``profile_level_count``.
* ``level``: ``pres``, ``temp``, ``psal`` with ``_qc`` flags, the profiles end to end.
  Levels where all three are fill are dropped. Values are float32 as published.
* ``day``: ``day_date``, ``day_start``, ``day_count``, as in the GTSPP store.

QC flags are Argo reference table 2 digits (int8, -1 where the file has no flag). Profiles
without a time (69) are kept after the others, outside the ``day`` index, so
:func:`open_alamo` does not return them; 274 have no position (NaN). Data
modes are mostly real-time (``R``). Floats cycle quickly in storms, so a float can have
several profiles a day.

Licence: NCEI states no use restriction beyond a no-warranty liability notice; the data
are a NOAA archive and free to download. Cite: Jayne, S., Sanabia, E., Wood, K., Ekholm,
A., Robbins, P., Densmore, C., Owens, B. (2020). ALAMO profiling float data from
2014-07-15 to 2018-11-11 (NCEI Accession 0210577). NOAA NCEI.
https://www.ncei.noaa.gov/archive/accession/0210577 ; see also Jayne and Bogue (2017),
https://doi.org/10.5670/oceanog.2017.214.
"""

from __future__ import annotations

import pathlib
import re
from typing import Dict, List

import icechunk
import netCDF4
import numpy as np
import pandas as pd
import xarray as xr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one, read_bytes
from planetary_datasets.providers.observations._points import naive_utc
from planetary_datasets.providers.observations.gtspp import (
    _stored,
    day_rows,
    select_profiles,
)

BASE_URL = "https://www.ncei.noaa.gov/data/oceans/archive/arc0165/0210577/1.1/data/0-data/"
STORE_PREFIX = "bkr/obs/alamo_ncei_0210577.icechunk"
PARTITION = "2014-07-15"
FILE_RE = re.compile(r'href="(\d+\.nc)"')
JULD_EPOCH = pd.Timestamp("1950-01-01")
QC_FILL = -1
LEVEL_VARS = ("PRES", "TEMP", "PSAL")

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "profile time (juld) rounded to the second, UTC"},
    "juld": {"long_name": "Julian day (UTC) of the profile", "units": "days since 1950-01-01"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "juld_qc": {"long_name": "Argo quality flag on time"},
    "position_qc": {"long_name": "Argo quality flag on position"},
    "platform_number": {"long_name": "float serial number"},
    "cycle_number": {"long_name": "float cycle number"},
    "direction": {"long_name": "A ascending, D descending"},
    "data_mode": {"long_name": "R real time, D delayed mode, A real time with adjustment"},
    "vertical_sampling_scheme": {"long_name": "vertical sampling scheme of the float"},
    "source_file": {"long_name": "NetCDF file of the float on the NCEI archive"},
    "profile_level_start": {"long_name": "first row of this profile on the level dimension"},
    "profile_level_count": {"long_name": "rows of this profile on the level dimension"},
    "pres": {"standard_name": "sea_water_pressure", "units": "decibar"},
    "temp": {"standard_name": "sea_water_temperature", "units": "degree_Celsius"},
    "psal": {"standard_name": "sea_water_salinity", "units": "psu"},
    "pres_qc": {"long_name": "Argo quality flag on pressure"},
    "temp_qc": {"long_name": "Argo quality flag on temperature"},
    "psal_qc": {"long_name": "Argo quality flag on salinity"},
    "day_date": {"long_name": "UTC day of this day's profiles"},
    "day_start": {"long_name": "first row of this day on the profile dimension"},
    "day_count": {"long_name": "rows of this day on the profile dimension"},
}

STORE_ATTRS = {
    "title": "ALAMO air-launched profiling float data, 2014-07-15 to 2018-11-11",
    "institution": "Woods Hole Oceanographic Institution; archived at NOAA NCEI",
    "source": "NOAA NCEI accession 0210577 v1.1",
    "source_url": "https://www.ncei.noaa.gov/archive/accession/0210577",
    "license": (
        "No use restriction stated by NCEI (NOAA archive, free download; liability notice only: "
        "no warranty of accuracy). Attribute the source."
    ),
    "attribution": (
        "Jayne, Steven; Sanabia, Elizabeth; Wood, Kevin; Ekholm, Alex; Robbins, Pelle; "
        "Densmore, Casey; Owens, Breck (2020). Air-Launched Autonomous Micro Observer (ALAMO) "
        "profiling float data from 2014-07-15 to 2018-11-11 (NCEI Accession 0210577). "
        "NOAA National Centers for Environmental Information. Dataset."
    ),
    "references": "https://doi.org/10.5670/oceanog.2017.214",
    "doi": "no dataset DOI; related article 10.5670/oceanog.2017.214",
}


def parse_listing(html: str) -> List[str]:
    """Float file names (``<serial>.nc``) in the archive directory listing."""
    return sorted(set(FILE_RE.findall(html)), key=lambda n: int(n.split(".")[0]))


def _filled(var, dtype) -> np.ndarray:
    data = np.ma.asarray(var[:])
    fill = np.nan if np.dtype(dtype).kind == "f" else QC_FILL
    return np.ma.filled(data.astype(dtype), fill)


def _text(var) -> np.ndarray:
    return np.array(
        [
            (b.decode() if isinstance(b, bytes) else str(b)).strip()
            for b in np.ma.filled(var[:], b" ")
        ]
    )


def read_float(path: str | pathlib.Path) -> tuple[pd.DataFrame, List[Dict[str, np.ndarray]]]:
    """One float file as a profile table and each profile's level columns.

    Returns:
        ``(profiles, levels)``; ``levels[i]`` holds ``pres``, ``temp``, ``psal`` and their
        ``_qc`` for profile ``i``, with levels where all three values are fill dropped.
    """
    path = pathlib.Path(path)
    with netCDF4.Dataset(path) as nc:
        n = nc.dimensions["N_PROF"].size
        juld = np.ma.filled(np.ma.asarray(nc["JULD"][:]).astype("float64"), np.nan)
        juld[juld > 90000] = np.nan
        time = JULD_EPOCH + pd.to_timedelta(juld, unit="D", errors="coerce")
        serial = str(nc["FLOAT_SERIAL_NO"][...]) if "FLOAT_SERIAL_NO" in nc.variables else path.stem
        scheme = getattr(nc, "vertical_sampling_scheme", "")
        lat = np.ma.filled(np.ma.asarray(nc["LATITUDE"][:]).astype("float32"), np.nan)
        lon = np.ma.filled(np.ma.asarray(nc["LONGITUDE"][:]).astype("float32"), np.nan)
        lat[np.abs(lat) > 90] = np.nan
        lon[np.abs(lon) > 360] = np.nan
        profiles = pd.DataFrame(
            {
                "time": pd.DatetimeIndex(time).round("s"),
                "juld": juld,
                "latitude": lat,
                "longitude": lon,
                "juld_qc": _filled(nc["JULD_QC"], "int8"),
                "position_qc": _filled(nc["POSITION_QC"], "int8"),
                "platform_number": serial,
                "cycle_number": np.ma.filled(
                    np.ma.asarray(nc["CYCLE_NUMBER"][:]).astype("float64"), -1
                ).astype("int32"),
                "direction": _text(nc["DIRECTION"]),
                "data_mode": _text(nc["DATA_MODE"]),
                "vertical_sampling_scheme": scheme,
                "source_file": path.name,
            }
        )
        cols = {}
        for var in LEVEL_VARS:
            cols[var.lower()] = _filled(nc[var], "float32")
            cols[var.lower() + "_qc"] = _filled(nc[var + "_QC"], "int8")
        for name in cols:  # Argo fill is 99999 where the file has no mask
            if cols[name].dtype.kind == "f":
                cols[name][cols[name] > 90000] = np.nan
    levels = []
    for i in range(n):
        keep = np.zeros(cols["pres"].shape[1], bool)
        for var in LEVEL_VARS:
            keep |= np.isfinite(cols[var.lower()][i])
        levels.append({name: arr[i][keep] for name, arr in cols.items()})
    return profiles, levels


def to_dataset(
    profiles: pd.DataFrame,
    levels: List[Dict[str, np.ndarray]],
    profile_start: int = 0,
    level_start: int = 0,
) -> xr.Dataset:
    """Profiles (ordered by time) and their levels in the store's layout."""
    counts = np.array([c["pres"].size for c in levels], dtype="int64")
    starts = level_start + np.concatenate([[0], np.cumsum(counts)[:-1]]).astype("int64")
    data: dict = {}
    for name in profiles.columns:
        col = profiles[name]
        if name == "time":
            data[name] = ("profile", col.to_numpy("datetime64[ns]"))
        elif col.dtype == object:
            data[name] = ("profile", col.astype(str).to_numpy(dtype=object))
        else:
            data[name] = ("profile", col.to_numpy())
    data["profile_level_start"] = ("profile", starts)
    data["profile_level_count"] = ("profile", counts)
    for name in levels[0] if levels else ():
        values = np.concatenate([c[name] for c in levels])
        data[name] = ("level", values)
    times = data["time"][1]
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    known = ~np.isnat(days)
    day_dates, first, day_counts = np.unique(days[known], return_index=True, return_counts=True)
    first = np.flatnonzero(known)[first] if known.any() else first
    data["day_date"] = ("day", day_dates)
    data["day_start"] = ("day", (profile_start + first).astype("int64"))
    data["day_count"] = ("day", day_counts.astype("int64"))
    ds = xr.Dataset(data)
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    for name in ds.variables:
        if str(name).endswith("_qc"):
            ds[name].attrs["_FillValue"] = QC_FILL
    ds.attrs.update(STORE_ATTRS)
    return ds


class AlamoNceiProvider(BaseProvider):
    """The whole ALAMO accession, written once into ``bkr/obs/alamo_ncei_0210577.icechunk``."""

    name = "alamo_ncei_0210577"
    append_dim = "profile"
    store_prefix = STORE_PREFIX
    names_in_writer = True

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """The partition, unless the ledger lists it."""
        if PARTITION in multidim.ledger(self.get_icechunk_repo()):
            return []
        return list(desired)

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """Download every float file; empty for any timestamp but the partition's."""
        if f"{naive_utc(it):%Y-%m-%d}" != PARTITION:
            return []
        raw = read_bytes(BASE_URL, retries=5, backoff=5.0)
        if raw is None:
            raise FileNotFoundError(f"{self.name}: could not list {BASE_URL}")
        names = parse_listing(raw.decode("utf-8", "replace"))
        if not names:
            raise FileNotFoundError(f"{self.name}: no float files listed at {BASE_URL}")
        root = pathlib.Path(temp_dir or self.config.data_dir / "alamo_ncei")
        paths = []
        for name in names:
            path = download_one(BASE_URL + name, root / name, retries=5, backoff=5.0)
            if path is None:
                raise OSError(f"{self.name}: could not download {BASE_URL + name}")
            paths.append(str(path))
        return paths

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """All floats' profiles, ordered by time."""
        frames, levels = [], []
        for path in input_files:
            prof, lev = read_float(path)
            frames.append(prof)
            levels.extend(lev)
        profiles = pd.concat(frames, ignore_index=True)
        order = np.argsort(profiles["time"].to_numpy("datetime64[ns]"), kind="stable")
        profiles = profiles.iloc[order].reset_index(drop=True)
        levels = [levels[i] for i in order]
        logger.info(
            f"{self.name}: {len(profiles)} profile(s), "
            f"{sum(c['pres'].size for c in levels)} level(s) from {len(input_files)} file(s)"
        )
        return to_dataset(profiles, levels)

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the set and record it in the ledger; offsets move past stored rows."""
        profiles, levels = _stored(repo)
        ds = processed.copy()
        ds["profile_level_start"] = ds["profile_level_start"] + levels
        ds["day_start"] = ds["day_start"] + profiles
        for name in ("profile_level_start", "day_start"):
            ds[name].attrs.update(DESCRIPTIONS[name])
        return multidim.append_partition(repo, ds, PARTITION, label=self.name)


def open_alamo(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Profiles in ``[start, end)``, optionally inside ``(west, south, east, north)``.

    Returns:
        ``profile`` and ``level`` variables, ``profile_level_start`` pointing into ``level``.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    rows = day_rows(store, start, end)
    times = store["time"].isel(profile=rows).values
    keep = (times >= np.datetime64(naive_utc(pd.Timestamp(start)), "ns")) & (
        times < np.datetime64(naive_utc(pd.Timestamp(end)), "ns")
    )
    if bbox is not None and rows.size:
        west, south, east, north = bbox
        lat = store["latitude"].isel(profile=rows).values
        lon = store["longitude"].isel(profile=rows).values
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    rows = rows[keep]
    if rows.size == 0:
        return store.isel(profile=slice(0, 0), level=slice(0, 0), day=slice(0, 0)).load()
    return select_profiles(store, rows)


__all__ = [
    "AlamoNceiProvider",
    "PARTITION",
    "STORE_PREFIX",
    "open_alamo",
    "read_float",
    "to_dataset",
]
