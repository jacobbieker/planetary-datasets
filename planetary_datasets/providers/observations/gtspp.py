"""GTSPP real-time temperature and salinity profiles, one week per partition.

The Global Temperature and Salinity Profile Programme (GTSPP) gathers the ocean profiles
sent over the GTS (Argo floats, XBTs, CTDs, gliders, TESAC and BUFR reports) and
quality-controls them at NCEI. NCEI publishes two streams at
https://www.ncei.noaa.gov/data/oceans/gtspp/:

* **real-time**: ``realtime/netcdf/gtspp4_rt_nc_<sun>-<sat>.tgz``, one tarball per week
  (Sunday to Saturday, by observation date) of one NetCDF file per profile, published
  the following Wednesday. Only the last ~26 weeks are kept;
* **best copy**: the delayed-mode version, monthly per basin.

Only the real-time stream is ingested here. The best copy is GTSPP's delayed-mode
product, and the World Ocean Database (``bkr/obs/wod.icechunk``) already takes in the
GTSPP best copy, along with Argo, XBT and CTD data from their own delayed-mode sources.
The real-time stream is what WOD's last annual update (2024) does not cover.

Layout. A flat ragged store, ``bkr/obs/gtspp.icechunk``, with three growing dimensions,
written in one commit per week:

* ``profile``: one row per profile (one GTSPP station file): ``time`` (UTC),
  ``latitude``, ``longitude``, ``gtspp_station_id``, the station's quality flags and
  identifiers, the units of its ``z`` axis (``z_units``: decibars for most, metres for
  some XBTs), its surface codes and processing history as text, and
  ``profile_level_start`` / ``profile_level_count``, its rows on ``level``. Within a
  week the profiles are ordered by time.
* ``level``: one row per depth or pressure of a profile: ``z`` and every measured
  variable (``temperature``, ``salinity``) with its quality flag. A profile without a
  variable holds NaN for it, and -1 for its flag.
* ``day``: one row per day with profiles: ``day_date``, ``day_start`` (its first row on
  ``profile``) and ``day_count``. :func:`open_gtspp` reads only the days asked for.

Quality flags are GTSPP's (0 no QC, 1 good, 2 probably good, 3 probably bad, 4 bad,
5 modified, 9 missing). Values are kept as published (float32), and no profile is
dropped. Times are float days in the source; they are rounded to the nearest second,
which removes float noise (``00:35:59.967``) well below their minute precision. A
profile that GTSPP updates in a later week appears again under the same
``gtspp_station_id``. GTSPP data are public domain (U.S. Government work).
"""

from __future__ import annotations

import pathlib
import re
import tarfile
import time
from typing import Dict, Iterable, List

import icechunk
import netCDF4
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one, read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

BASE_URL = "https://www.ncei.noaa.gov/data/oceans/gtspp/realtime/netcdf/"
STORE_PREFIX = "bkr/obs/gtspp.icechunk"
#: The oldest weekly tarball listed on 2026-12-04. Older weeks have aged out of the
#: real-time directory.
FIRST_WEEK = "2026-05-10"
#: Days after a week ends before its tarball is expected. It is published the Wednesday
#: after (3 days); two more leave room for a late upload.
SETTLE_DAYS = 5
#: Seconds a listing of :data:`BASE_URL` is reused for.
LISTING_TTL = 3600
TARBALL_RE = re.compile(r"gtspp4_rt_nc_(\d{8})-(\d{8})\.tgz")
MEMBER_RE = re.compile(r"(atlantic|indian|pacific)/\d{4}/\d{2}/gtspp_\d+_\w+\.nc$")
FLAG_FILL = -1

#: Scalar station variables kept on ``profile``, by the name stored.
NUMERIC_FIELDS = {
    "gtspp_station_id": "int64",
    "time_quality_flag": "int8",
    "position_quality_flag": "int8",
    "best_quality_flag": "int8",
    "one_deg_sq": "int32",
    "no_prof": "int16",
}
STRING_FIELDS = (
    "data_type",
    "gtspp_platform_code",
    "cruise_id",
    "source_id",
    "stream_ident",
    "uflag",
    "qc_version",
    "peq",
    "crc",
    "format_version",
)
PROFILE_COLUMNS = (
    "time",
    "latitude",
    "longitude",
    *NUMERIC_FIELDS,
    *STRING_FIELDS,
    "basin",
    "prof_type",
    "z_units",
    "z_standard_name",
    "surface_codes",
    "history",
    "source_file",
)

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "profile time, UTC"},
    "latitude": {"units": "degrees_north"},
    "longitude": {"units": "degrees_east"},
    "gtspp_station_id": {
        "long_name": "GTSPP station id in the Continuously Managed Database; repeats when a "
        "profile is updated"
    },
    "time_quality_flag": {"long_name": "GTSPP date-time quality flag"},
    "position_quality_flag": {"long_name": "GTSPP position quality flag"},
    "best_quality_flag": {"long_name": "GTSPP best (worst-of-profile) quality flag"},
    "one_deg_sq": {"long_name": "GTSPP geographic one degree square"},
    "no_prof": {"long_name": "number of parameter profiles in the station"},
    "data_type": {"long_name": "GTSPP data type code (e.g. BA, TE, B3)"},
    "gtspp_platform_code": {"long_name": "GTSPP platform code"},
    "cruise_id": {"long_name": "cruise id: radio call sign + year for real-time data"},
    "source_id": {"long_name": "GTS node that placed the message on the GTS"},
    "stream_ident": {"long_name": "source centre (bytes 1-2) and data type (bytes 3-4)"},
    "uflag": {"long_name": "GTSPP update flag"},
    "qc_version": {"long_name": "GTSPP QC program version"},
    "peq": {"long_name": "XBT probe type and fall rate equation (WMO table 1770)"},
    "crc": {"long_name": "GTSPP cyclic redundancy check of the record"},
    "format_version": {"long_name": "GTSPP NetCDF format version"},
    "basin": {"long_name": "GTSPP basin directory: atlantic, indian or pacific"},
    "prof_type": {"long_name": "parameter profiles in the station, comma-separated"},
    "z_units": {"long_name": "units of z for this profile (decibars or meters)"},
    "z_standard_name": {"long_name": "CF standard name of z for this profile"},
    "surface_codes": {
        "long_name": "surface code groups as PCODE=VALUE, semicolon-separated (GTSPP tables)"
    },
    "history": {
        "long_name": "history groups as ident|prccode|version|prcdate|actcode|actparm|auxid|"
        "ovalue, semicolon-separated"
    },
    "source_file": {"long_name": "file name of the profile in the weekly tarball"},
    "profile_level_start": {"long_name": "first row of this profile on the level dimension"},
    "profile_level_count": {"long_name": "rows of this profile on the level dimension"},
    "z": {"long_name": "depth or pressure of the level, in the profile's z_units"},
    "z_variable_quality_flag": {"long_name": "GTSPP depth/pressure quality flag"},
    "temperature": {"standard_name": "sea_water_temperature", "units": "degree_C"},
    "temperature_quality_flag": {"long_name": "GTSPP sea water temperature quality flag"},
    "salinity": {"standard_name": "sea_water_salinity", "units": "psu"},
    "salinity_quality_flag": {"long_name": "GTSPP sea water salinity quality flag"},
    "day_date": {"long_name": "UTC day of this day's profiles"},
    "day_start": {"long_name": "first row of this day on the profile dimension"},
    "day_count": {"long_name": "rows of this day on the profile dimension"},
}

STORE_ATTRS = {
    "title": "GTSPP real-time temperature and salinity profiles",
    "source": BASE_URL,
    "references": (
        "https://www.ncei.noaa.gov/products/global-temperature-and-salinity-profile-programme"
    ),
    "license": "Public domain (U.S. Government work); cite GTSPP / NOAA NCEI.",
}

FLAG_ATTRS = {
    "flag_values": "0 1 2 3 4 5 9",
    "flag_meanings": (
        "no_quality_control_performed good_value probably_good probably_bad bad_value "
        "modified_value missing_value"
    ),
}


def week_start(it: pd.Timestamp) -> pd.Timestamp:
    """The Sunday starting the week that holds ``it``."""
    day = naive_utc(pd.Timestamp(it)).normalize()
    return day - pd.Timedelta((day.dayofweek + 1) % 7, "D")


def tarball_name(start: pd.Timestamp) -> str:
    """The real-time tarball of the week starting on Sunday ``start``."""
    end = start + pd.Timedelta(6, "D")
    return f"gtspp4_rt_nc_{start:%Y%m%d}-{end:%Y%m%d}.tgz"


def settled(start: pd.Timestamp, now: pd.Timestamp | None = None) -> bool:
    """Whether the week starting ``start`` should have been published by ``now``."""
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    return now >= start + pd.Timedelta(7 + SETTLE_DAYS, "D")


def parse_listing(html: str) -> List[str]:
    """Tarball names in a directory listing, sorted."""
    return sorted(set(m.group(0) for m in TARBALL_RE.finditer(html)))


def _text(var) -> str:
    """A NetCDF char variable (or row of one) as a stripped string."""
    values = np.ma.filled(np.asarray(var[:] if hasattr(var, "dimensions") else var), b"")
    raw = values.tobytes() if values.dtype.kind == "S" else bytes(values)
    return raw.decode("latin-1").replace("\x00", "").strip()


def _rows(var) -> List[str]:
    """A 2-D NetCDF char variable as one string per row."""
    values = np.ma.filled(var[:], b"")
    return [r.tobytes().decode("latin-1").replace("\x00", "").strip() for r in values]


def _scalar(var, dtype: str):
    value = np.ma.filled(np.ma.asarray(var[:]).ravel()[:1], -1)
    return np.asarray(value, dtype=dtype)[0] if value.size else np.asarray(-1, dtype=dtype)


def read_profile(path: str | pathlib.Path, member: str = "") -> tuple[dict, Dict[str, np.ndarray]]:
    """One GTSPP station file as its profile fields and its level columns.

    Args:
        path: The NetCDF file.
        member: Its path in the tarball, for ``basin`` and ``source_file``.

    Returns:
        The profile's fields (:data:`PROFILE_COLUMNS`, without the level start and count)
        and its level columns: ``z``, its flag, and each measured variable with its flag.
    """
    with netCDF4.Dataset(path) as nc:
        nc.set_auto_scale(True)
        days = float(np.ma.filled(nc["time"][:], np.nan).ravel()[0])
        units = nc["time"].getncattr("units")
        epoch = naive_utc(pd.Timestamp(units.partition(" since ")[2]))
        stamp = (
            np.datetime64(epoch, "ns") + np.timedelta64(int(round(days * 86400)), "s")
            if np.isfinite(days)
            else np.datetime64("NaT", "ns")
        )
        fields: dict = {
            "time": stamp,
            "latitude": float(np.ma.filled(nc["latitude"][:], np.nan).ravel()[0]),
            "longitude": float(np.ma.filled(nc["longitude"][:], np.nan).ravel()[0]),
        }
        for name, dtype in NUMERIC_FIELDS.items():
            fields[name] = _scalar(nc[name], dtype) if name in nc.variables else -1
        for name in STRING_FIELDS:
            fields[name] = _text(nc[name]) if name in nc.variables else ""
        parts = member.split("/")
        fields["basin"] = parts[0] if len(parts) > 1 else ""
        fields["source_file"] = parts[-1] if member else pathlib.Path(path).name
        fields["prof_type"] = (
            ",".join(_rows(nc["prof_type"])) if "prof_type" in nc.variables else ""
        )
        z = nc["z"]
        fields["z_units"] = z.getncattr("units") if "units" in z.ncattrs() else ""
        fields["z_standard_name"] = (
            z.getncattr("standard_name") if "standard_name" in z.ncattrs() else ""
        )
        if "surfacecodes_pcode" in nc.variables and len(nc.dimensions.get("num_surf", [])):
            codes = zip(_rows(nc["surfacecodes_pcode"]), _rows(nc["surfacecodes_cparm"]))
            fields["surface_codes"] = ";".join(f"{c}={v}" for c, v in codes)
        else:
            fields["surface_codes"] = ""
        hist = [
            n
            for n in (
                "hist_identcode",
                "hist_prccode",
                "hist_version",
                "hist_prcdate",
                "hist_actcode",
                "hist_actparm",
                "hist_auxid",
                "hist_ovalue",
            )
            if n in nc.variables
        ]
        if hist and len(nc.dimensions.get("num_hist", [])):
            columns = [_rows(nc[n]) for n in hist]
            fields["history"] = ";".join("|".join(row) for row in zip(*columns))
        else:
            fields["history"] = ""

        levels: Dict[str, np.ndarray] = {
            "z": np.ma.filled(z[:].astype("float32"), np.nan),
        }
        n = levels["z"].size
        if "z_variable_quality_flag" in nc.variables:
            levels["z_variable_quality_flag"] = np.ma.filled(
                nc["z_variable_quality_flag"][:], FLAG_FILL
            ).astype("int8")
        for name, var in nc.variables.items():
            if var.ndim == 4 and "z" in var.dimensions:
                levels[name] = np.ma.filled(var[:].astype("float32"), np.nan).reshape(-1)[:n]
                flag = f"{name}_quality_flag"
                if flag in nc.variables:
                    levels[flag] = np.ma.filled(nc[flag][:], FLAG_FILL).astype("int8")
    return fields, levels


def _safe_members(archive: tarfile.TarFile) -> List[tarfile.TarInfo]:
    """The profile files of a tarball: regular files under ``<basin>/YYYY/MM/``."""
    return [
        m
        for m in archive.getmembers()
        if m.isfile() and MEMBER_RE.search(m.name) and ".." not in m.name.split("/")
    ]


def read_tarball(path: str | pathlib.Path, scratch: pathlib.Path) -> tuple[pd.DataFrame, list]:
    """Every profile of a weekly tarball, ordered by time.

    Args:
        path: The ``.tgz``.
        scratch: An empty directory to unpack into.

    Returns:
        A frame of profile fields and, in the same order, each profile's level columns.
    """
    scratch.mkdir(parents=True, exist_ok=True)
    profiles, levels = [], []
    with tarfile.open(path, "r:gz") as archive:
        members = _safe_members(archive)
        archive.extractall(scratch, members=members, filter="data")
    for member in members:
        try:
            fields, columns = read_profile(scratch / member.name, member.name)
        except (OSError, KeyError, IndexError, ValueError) as exc:
            logger.warning(f"gtspp: skipped unreadable {member.name}: {exc}")
            continue
        profiles.append(fields)
        levels.append(columns)
    frame = pd.DataFrame(profiles, columns=list(PROFILE_COLUMNS))
    order = np.argsort(frame["time"].to_numpy("datetime64[ns]"), kind="stable")
    return frame.iloc[order].reset_index(drop=True), [levels[i] for i in order]


def to_dataset(
    profiles: pd.DataFrame,
    levels: List[Dict[str, np.ndarray]],
    profile_start: int,
    level_start: int,
) -> xr.Dataset:
    """A week's profiles in the store's layout.

    Args:
        profiles: From :func:`read_tarball`, ordered by time.
        levels: Each profile's level columns, in the same order.
        profile_start: The store's length on ``profile``.
        level_start: The store's length on ``level``.

    Returns:
        Variables on ``profile``, ``level`` and ``day``.
    """
    counts = np.array([c["z"].size for c in levels], dtype="int64")
    starts = level_start + np.concatenate([[0], np.cumsum(counts)[:-1]]).astype("int64")
    names = list(dict.fromkeys(k for c in levels for k in c))
    level_vars = {}
    for name in names:
        flag = name == "z_variable_quality_flag" or name.endswith("_quality_flag")
        parts = [c.get(name, np.full(c["z"].size, FLAG_FILL if flag else np.nan)) for c in levels]
        values = np.concatenate(parts) if parts else np.array([])
        level_vars[name] = ("level", values.astype("int8" if flag else "float32"))
    times = profiles["time"].to_numpy("datetime64[ns]")
    days = times.astype("datetime64[D]").astype("datetime64[ns]")
    known = ~np.isnat(days)
    day_dates, first, day_counts = np.unique(days[known], return_index=True, return_counts=True)
    first = np.flatnonzero(known)[first] if known.any() else first
    data = {
        "time": ("profile", times),
        "latitude": ("profile", profiles["latitude"].to_numpy("float32")),
        "longitude": ("profile", profiles["longitude"].to_numpy("float32")),
        **{n: ("profile", profiles[n].to_numpy(d)) for n, d in NUMERIC_FIELDS.items()},
        **{
            n: ("profile", profiles[n].fillna("").astype(str).to_numpy(dtype=object))
            for n in PROFILE_COLUMNS
            if n not in ("time", "latitude", "longitude", *NUMERIC_FIELDS)
        },
        "profile_level_start": ("profile", starts),
        "profile_level_count": ("profile", counts),
        **level_vars,
        "day_date": ("day", day_dates),
        "day_start": ("day", (profile_start + first).astype("int64")),
        "day_count": ("day", day_counts.astype("int64")),
    }
    ds = xr.Dataset(data)
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    for name in ds.variables:
        if str(name).endswith("quality_flag") and ds[name].dims == ("level",):
            ds[name].attrs.update(FLAG_ATTRS)
            ds[name].attrs["_FillValue"] = FLAG_FILL
    ds.attrs.update(STORE_ATTRS)
    return ds


def _stored(repo: icechunk.Repository) -> tuple[int, int]:
    """The store's lengths on ``profile`` and ``level``; zeros if not created."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return 0, 0
    if "time" not in group or "z" not in group:
        return 0, 0
    return int(group["time"].shape[0]), int(group["z"].shape[0])


class GTSPPRealtimeProvider(BaseProvider):
    """One week of GTSPP real-time profiles into ``bkr/obs/gtspp.icechunk``.

    A partition is the week (Sunday to Saturday) starting at the partition timestamp,
    or holding it.
    """

    name = "gtspp_realtime"
    append_dim = "profile"
    store_prefix = STORE_PREFIX
    names_in_writer = True

    def __init__(self, config=None):
        """A provider listing :data:`BASE_URL` at most once per :data:`LISTING_TTL`."""
        super().__init__(config=config)
        self._listing: tuple[float, List[str]] | None = None

    def listing(self) -> List[str]:
        """Tarball names in the real-time directory."""
        if self._listing is None or time.monotonic() - self._listing[0] > LISTING_TTL:
            raw = read_bytes(BASE_URL, retries=5, backoff=5.0)
            if raw is None:
                raise FileNotFoundError(f"gtspp: could not list {BASE_URL}")
            self._listing = (time.monotonic(), parse_listing(raw.decode("utf-8", "replace")))
        return self._listing[1]

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Weeks not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{week_start(it):%Y-%m-%d}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The week's tarball, downloaded; empty if the week is not due or has aged out.

        Raises:
            FileNotFoundError: The week is due but its tarball is not published.
        """
        start = week_start(it)
        if not settled(start):
            logger.debug(f"{self.name}: week of {start:%Y-%m-%d} is not due yet")
            return []
        name = tarball_name(start)
        names = self.listing()
        if name not in names:
            oldest = min((TARBALL_RE.match(n).group(1) for n in names), default=None)
            if oldest is not None and f"{start:%Y%m%d}" < oldest:
                logger.warning(
                    f"{self.name}: {name} has aged out of the real-time directory "
                    f"(oldest is {oldest}); nothing to ingest"
                )
                return []
            raise FileNotFoundError(f"{self.name}: {name} is not published yet at {BASE_URL}")
        dest = pathlib.Path(temp_dir or self.config.data_dir / "gtspp") / name
        path = download_one(BASE_URL + name, dest, retries=5, backoff=10.0)
        if path is None:
            raise OSError(f"{self.name}: could not download {BASE_URL + name}")
        return [str(path)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The week's profiles, ordered by time; the store offsets are set when written."""
        start = week_start(it)
        scratch = pathlib.Path(temp_dir or self.config.data_dir / "gtspp") / "unpacked"
        profiles, levels = read_tarball(input_files[0], scratch)
        logger.info(
            f"{self.name}: {len(profiles)} profile(s), "
            f"{sum(c['z'].size for c in levels)} level(s) in the week of {start:%Y-%m-%d}"
        )
        ds = to_dataset(profiles, levels, 0, 0)
        ds.attrs["gtspp_week"] = f"{start:%Y-%m-%d}"
        return ds

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the week, its levels and day index, and record it in the ledger.

        The ``profile_level_start`` and ``day_start`` of :meth:`process` count from zero
        and are moved past the rows already stored here. One writer at a time: the
        Dagster asset holds the ``gtspp`` concurrency key.
        """
        week = processed.attrs.pop("gtspp_week")
        if processed.sizes.get("profile", 0) == 0:
            if multidim.ledger(repo):
                multidim.mark_written(repo, week, label=self.name)
            return False
        profiles, levels = _stored(repo)
        ds = processed.copy()
        ds["profile_level_start"] = ds["profile_level_start"] + levels
        ds["day_start"] = ds["day_start"] + profiles
        for name in ("profile_level_start", "day_start"):
            ds[name].attrs.update(DESCRIPTIONS[name])
        return multidim.append_partition(repo, ds, week, label=self.name)


def select_profiles(
    store: xr.Dataset, rows: np.ndarray, level_vars: Iterable[str] | None = None
) -> xr.Dataset:
    """Profiles ``rows`` of a ragged store with their levels, renumbered.

    Args:
        store: The store, opened lazily.
        rows: Rows on ``profile``.
        level_vars: Variables on ``level`` to return; defaults to all.

    Returns:
        The profiles on ``profile`` and their levels on ``level``, with
        ``profile_level_start`` pointing into the returned ``level``.
    """
    profile_vars = [n for n in store.variables if store[n].dims == ("profile",)]
    prof = store[profile_vars].isel(profile=rows).load()
    starts = prof["profile_level_start"].values.astype("int64")
    counts = prof["profile_level_count"].values.astype("int64")
    level_rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(starts, counts)]
        or [np.array([], "int64")]
    )
    names = [n for n in store.variables if store[n].dims == ("level",)]
    if level_vars is not None:
        names = [n for n in names if n in set(level_vars) | {"z"}]
    lev = store[names].isel(level=level_rows).load()
    prof["profile_level_start"] = (
        "profile",
        np.concatenate([[0], np.cumsum(counts)[:-1]]).astype("int64"),
        prof["profile_level_start"].attrs,
    )
    return xr.merge([prof, lev], combine_attrs="override")


def day_rows(store: xr.Dataset, start, end, slack: pd.Timedelta = pd.Timedelta(0)) -> np.ndarray:
    """Rows on ``profile`` of the days that can hold times in ``[start, end)``."""
    days = store["day_date"].values
    lo = np.datetime64((naive_utc(pd.Timestamp(start)) - slack).floor("D"), "ns")
    hi = np.datetime64(naive_utc(pd.Timestamp(end)) + slack, "ns")
    wanted = (days >= lo) & (days < hi)
    first = store["day_start"].values[wanted].astype("int64")
    count = store["day_count"].values[wanted].astype("int64")
    return np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )


def open_gtspp(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Profiles between two times, optionally inside a box, with their levels.

    Args:
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only profiles inside ``(west, south, east, north)``, degrees.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``profile`` (ordered by time within each week) and ``level``, with
        ``profile_level_start`` / ``profile_level_count`` pointing into ``level``.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    rows = day_rows(store, start, end)
    times = store["time"].isel(profile=rows).values
    t0 = np.datetime64(naive_utc(pd.Timestamp(start)), "ns")
    t1 = np.datetime64(naive_utc(pd.Timestamp(end)), "ns")
    keep = (times >= t0) & (times < t1)
    if bbox is not None and rows.size:
        west, south, east, north = bbox
        lat = store["latitude"].isel(profile=rows).values
        lon = store["longitude"].isel(profile=rows).values
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    return select_profiles(store, rows[keep])


__all__ = [
    "FIRST_WEEK",
    "GTSPPRealtimeProvider",
    "SETTLE_DAYS",
    "STORE_PREFIX",
    "open_gtspp",
    "parse_listing",
    "read_profile",
    "read_tarball",
    "select_profiles",
    "settled",
    "tarball_name",
    "to_dataset",
    "week_start",
]
