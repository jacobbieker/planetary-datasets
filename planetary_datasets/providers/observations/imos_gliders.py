"""IMOS ocean glider deployments (ANFOG), split into profiles in one ragged store.

The Australian National Facility for Ocean Gliders (ANFOG, part of IMOS) publishes each
delayed-mode glider deployment as one IMOS-convention NetCDF file (``cdm_data_type =
Trajectory``) in the public AODN bucket ``s3://imos-data`` (region ap-southeast-2,
anonymous), under ``IMOS/ANFOG/{slocum_glider,seaglider}/<deployment>/``. A file is the
glider's whole record on one ``TIME`` axis: position, pressure, depth, temperature,
conductivity, salinity, oxygen, chlorophyll, CDOM, backscatter, irradiance, ... each with an
IMOS ``_quality_control`` flag (0-9, 99 fill), plus ``PROFILE`` (the dive profile number)
and ``PHASE`` (EGO trajectory phase: 1 descending, 4 ascending, 3 inflexion, 0 surface).

Only the quality-controlled (``FV01``) deployment files are copied; the real-time FV00
files under ``IMOS/ANFOG/REALTIME`` are replaced by them once a mission is processed.

Layout. A profile store in the way of :mod:`~planetary_datasets.providers.observations.argo`,
as CF contiguous ragged arrays, with three growing dimensions:

* ``profile``: one row per dive profile (every sample of one positive ``PROFILE``
  number), and one per unbroken run of samples numbered 0 or -1 (inflexions and
  unassigned samples between dives, kept so that no sample is lost), in time order:
  ``time`` (the profile's first sample), ``time_end``, ``latitude``/``longitude`` (the
  mean of its samples), ``profile_number`` (``PROFILE``), ``direction`` (``A``scending,
  ``D``escending, or blank, from its samples' ``PHASE``), ``deployment_index`` (row on
  ``deployment``), ``profile_level_start`` (first row on ``level``) and
  ``profile_level_count`` (CF ``sample_dimension``).
* ``level``: one row per sample, the profiles end to end: ``level_time``,
  ``level_latitude``, ``level_longitude`` and the file's other variables on ``TIME``,
  lower-cased (``pres``, ``depth``, ``temp``, ``psal``, ``dox2``, ``cphl``, ``phase``,
  ...), float32 with NaN for fill (positions float64), and their QC flags as int8 with 99
  for "no flag". The files hold float64, but float32's ~7 significant digits (6e-5 dbar
  at 1000 dbar) are finer than any of the sensors resolve.
* ``deployment``: one row per file: name, S3 key and its last-modified time, deployment
  and platform codes, glider type, the ``PLATFORM``/``DEPLOYMENT``/``SENSOR*`` attributes
  as text, coverage times, ``date_created``, the file's ``license``, ``acknowledgement``
  and ``citation``.
* ``day``: one row per UTC day of profile times in a commit: ``day_date``,
  ``day_profile_start`` and ``day_profile_count``. :func:`open_imos_gliders` reads only
  the days asked for.

Partitions. A month of deployment starts, from the file name's start stamp; all of a
deployment's profiles go in with it. Files are appended in batches of about
:data:`BATCH_LEVELS` samples, one commit each, and a file already in the store (same name
and last-modified time) is never read again. A month enters the ledger once
:data:`SETTLE_MONTHS` have passed; before that, running it again adds the deployments
published since. A file AODN replaces is appended again; :func:`open_imos_gliders` keeps
the latest copy of each file by default.

Licence: CC BY 4.0 (each file's ``license``); users must acknowledge IMOS in the form of
the file's ``acknowledgement`` text, kept per deployment.
"""

from __future__ import annotations

import pathlib
import re
from typing import Dict, Iterable, List, Tuple

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_many
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

BUCKET_ROOT = "s3://imos-data"
STORE_PREFIX = "bkr/obs/imos_gliders.icechunk"
#: Prefixes listed for glider files, relative to the bucket root.
LIST_PREFIXES = ("IMOS/ANFOG/slocum_glider/", "IMOS/ANFOG/seaglider/")
#: First month with a delayed-mode deployment.
FIRST_MONTH = "2008-06"
#: Months after a month of deployment starts before it enters the ledger.
SETTLE_MONTHS = 12
#: Samples per commit, roughly: files are added to a batch until it reaches this many.
BATCH_LEVELS = 3_000_000
#: Concurrent downloads from the bucket.
WORKERS = 4
#: Seconds a bucket listing is reused before the bucket is listed again.
LISTING_TTL = 24 * 3600
#: IMOS QC fill: no flag.
QC_FILL = 99
NS = "datetime64[ns]"
EARLIEST = "1950-01-01"
LATEST = "2100-01-01"
#: ``PHASE`` codes of a descending and an ascending dive.
DESCENDING, ASCENDING = 1, 4

#: ``IMOS_ANFOG_<codes>_<start>_<platform>_FV01_timeseries_END-<end>.nc``
FILE_RE = re.compile(
    r"^IMOS_ANFOG_(?P<codes>[A-Z]+)_(?P<start>\d{8})T\d{6}Z_(?P<platform>[^_]+)_FV01_"
    r"timeseries_END-(?P<end>\d{8})T\d{6}Z\.nc$"
)
#: Global attributes kept on ``deployment`` as text.
TEXT_ATTRS = (
    "deployment_code",
    "platform_code",
    "title",
    "institution",
    "principal_investigator",
    "data_mode",
    "license",
    "acknowledgement",
    "citation",
)
#: Global attributes kept on ``deployment`` as times.
TIME_ATTRS = ("time_coverage_start", "time_coverage_end", "date_created")
#: Variables whose attributes describe the platform, kept on ``deployment`` as text.
INFO_VARIABLES = ("PLATFORM", "DEPLOYMENT")
#: Per-sample variables stored as float64: positions.
FLOAT64 = {"latitude", "longitude"}
#: Variables not copied to ``level`` (``PROFILE`` becomes ``profile_number``).
NOT_COPIED = {"TIME", "PROFILE", "PROFILE_quality_control"}
KEPT_ATTRS = ("units", "long_name", "standard_name", "flag_values", "flag_meanings", "comment")

DEPLOYMENT_TEXT = (
    "file",
    "s3_key",
    "glider_type",
    *TEXT_ATTRS,
    "platform_info",
    "deployment_info",
    "sensors",
    "variables",
)
DEPLOYMENT_TIMES = (*TIME_ATTRS, "s3_last_modified")

#: Per-sample time and position, stored under these names on ``level``.
LEVEL_NAMES = {"time": "level_time", "latitude": "level_latitude", "longitude": "level_longitude"}

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "time of the profile's first sample, UTC"},
    "time_end": {"long_name": "time of the profile's last sample, UTC"},
    "latitude": {"units": "degrees_north", "long_name": "mean latitude of the profile"},
    "longitude": {"units": "degrees_east", "long_name": "mean longitude of the profile"},
    "level_time": {"long_name": "sample time, UTC"},
    "level_latitude": {"units": "degrees_north", "long_name": "sample latitude"},
    "level_longitude": {"units": "degrees_east", "long_name": "sample longitude"},
    "profile_number": {
        "long_name": "PROFILE number in the file; 0 or -1 for samples between dives"
    },
    "direction": {"long_name": "A ascending, D descending, blank otherwise (from PHASE)"},
    "deployment_index": {"long_name": "row of this profile's file on the deployment dimension"},
    "profile_level_start": {"long_name": "first row of this profile on the level dimension"},
    "profile_level_count": {
        "long_name": "number of rows of this profile on the level dimension",
        "sample_dimension": "level",
    },
    "file": {"long_name": "file name on the AODN bucket"},
    "s3_key": {"long_name": "object key in s3://imos-data"},
    "s3_last_modified": {"long_name": "last-modified time of the object when copied, UTC"},
    "glider_type": {"long_name": "slocum_glider or seaglider, from the bucket folder"},
    "platform_info": {"long_name": "attributes of the file's PLATFORM variable"},
    "deployment_info": {"long_name": "attributes of the file's DEPLOYMENT variable"},
    "sensors": {"long_name": "attributes of the file's SENSOR variables, one per line"},
    "variables": {"long_name": "variables of this file copied to level"},
    "acknowledgement": {"long_name": "acknowledgement users of this file must give"},
    "day_date": {"long_name": "UTC day of these profiles' times"},
    "day_profile_start": {"long_name": "first row of this day on the profile dimension"},
    "day_profile_count": {"long_name": "rows of this day on the profile dimension"},
}

LICENCE = (
    "CC BY 4.0 (http://creativecommons.org/licenses/by/4.0/). Acknowledge IMOS as each "
    "file's acknowledgement text (deployment variable acknowledgement) asks."
)
STORE_ATTRS = {
    "title": "IMOS ANFOG ocean glider profiles (delayed mode, FV01)",
    "source": f"{BUCKET_ROOT}/IMOS/ANFOG (AODN)",
    "institution": "Australian National Facility for Ocean Gliders (ANFOG), IMOS, via AODN",
    "license": LICENCE,
    "acknowledgement": (
        "Data was sourced from Australia's Integrated Marine Observing System (IMOS) - "
        "IMOS is enabled by the National Collaborative Research Infrastructure Strategy "
        "(NCRIS)."
    ),
    "featureType": "profile",
    "Conventions": "CF-1.10",
}


# ---------------------------------------------------------------------------------------
# Listing.


def glider_files(objects: pd.DataFrame) -> pd.DataFrame:
    """The delayed-mode glider files among a bucket listing.

    Args:
        objects: ``key`` (relative to the bucket root), ``size`` and ``last_modified``.

    Returns:
        ``key``, ``size``, ``last_modified``, ``file``, ``glider_type``, ``start``,
        ``end`` and ``month`` (``YYYY-MM`` of ``start``), sorted by start and name.
    """
    rows = []
    for key, size, modified in zip(objects["key"], objects["size"], objects["last_modified"]):
        parts = key.split("/")
        if len(parts) != 5 or parts[:2] != ["IMOS", "ANFOG"]:
            continue
        if parts[2] not in ("slocum_glider", "seaglider"):
            continue
        match = FILE_RE.match(parts[-1])
        if not match:
            continue
        start = pd.to_datetime(match["start"], format="%Y%m%d", errors="coerce")
        if pd.isna(start):
            logger.debug(f"imos_gliders: {key} has no readable start stamp; skipped")
            continue
        rows.append(
            {
                "key": key,
                "size": int(size),
                # S3 keeps whole seconds; a local copy's finer mtime would not round-trip.
                "last_modified": _naive(modified).floor("s"),
                "file": parts[-1],
                "glider_type": parts[2],
                "start": start,
                "end": pd.to_datetime(match["end"], format="%Y%m%d", errors="coerce"),
            }
        )
    columns = ["key", "size", "last_modified", "file", "glider_type", "start", "end"]
    out = pd.DataFrame(rows, columns=columns)
    out["month"] = pd.to_datetime(out["start"]).dt.strftime("%Y-%m")
    return out.sort_values(["start", "file"], kind="stable").reset_index(drop=True)


def _naive(value) -> pd.Timestamp:
    stamp = pd.Timestamp(value)
    return stamp.tz_convert("UTC").tz_localize(None) if stamp.tzinfo else stamp


def list_objects(root: str, prefixes: Iterable[str] = LIST_PREFIXES) -> pd.DataFrame:
    """Every object under ``prefixes`` of ``root`` (the bucket, or a local copy of it).

    Returns:
        ``key`` (relative to ``root``), ``size`` and ``last_modified`` (naive UTC).
    """
    import fsspec

    if root.startswith("s3://"):
        fs = fsspec.filesystem("s3", anon=True)
        base = root[len("s3://") :].rstrip("/")
    else:
        fs = fsspec.filesystem("file")
        base = str(pathlib.Path(root).resolve())
    rows = []
    for prefix in prefixes:
        path = f"{base}/{prefix}".rstrip("/")
        if not fs.exists(path):
            continue
        for full, info in fs.find(path, detail=True).items():
            modified = info.get("LastModified") or info.get("mtime")
            if isinstance(modified, (int, float)):
                modified = pd.Timestamp(modified, unit="s")
            rows.append(
                (full[len(base) + 1 :].lstrip("/"), int(info.get("size") or 0), _naive(modified))
            )
    return pd.DataFrame(rows, columns=["key", "size", "last_modified"])


# ---------------------------------------------------------------------------------------
# Reading one file.

_UNIT_SECONDS = {"day": 86400.0, "hour": 3600.0, "minute": 60.0, "second": 1.0}


def decode_time(values: np.ndarray, units: str) -> np.ndarray:
    """CF ``<unit>s since <epoch>`` times as datetime64[ns], rounded to the millisecond.

    Values outside :data:`EARLIEST`..:data:`LATEST` (fill) are NaT.

    Raises:
        ValueError: For units this cannot read.
    """
    match = re.match(r"^\s*(day|hour|minute|second)s?\s+since\s+(.+?)\s*(?:UTC|Z)?\s*$", units)
    if not match:
        raise ValueError(f"time units {units!r} not understood")
    epoch = np.datetime64(_naive(match.group(2)), "ns")
    millis = np.round(np.asarray(values, dtype="float64") * _UNIT_SECONDS[match.group(1)] * 1e3)
    epoch_ms = epoch.astype("datetime64[ms]").astype("int64")
    lo = np.datetime64(EARLIEST, "ms").astype("int64") - epoch_ms
    hi = np.datetime64(LATEST, "ms").astype("int64") - epoch_ms
    ok = np.isfinite(millis) & (millis >= lo) & (millis < hi)
    out = np.full(millis.shape, np.datetime64("NaT", "ns"), dtype=NS)
    out[ok] = epoch + millis[ok].astype("int64").astype("timedelta64[ms]")
    return out


def _text(value) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace").strip()
    if isinstance(value, np.ndarray):
        return " ".join(str(v) for v in value.ravel())
    return str(value).strip()


def _time_attr(value) -> np.datetime64:
    stamp = pd.to_datetime(_text(value), errors="coerce", utc=True)
    return np.datetime64("NaT", "ns") if pd.isna(stamp) else np.datetime64(_naive(stamp), "ns")


def _info(variable) -> str:
    """A variable's attributes as ``name: value`` lines (``long_name`` left out)."""
    return "\n".join(
        f"{k}: {_text(variable.getncattr(k))}" for k in variable.ncattrs() if k != "long_name"
    )


def _kept_attrs(variable) -> dict:
    out = {}
    for name in KEPT_ATTRS:
        if name in variable.ncattrs():
            value = variable.getncattr(name)
            if isinstance(value, np.ndarray):
                value = value.tolist()
            elif isinstance(value, np.generic):
                value = value.item()
            out[name] = value
    return out


def read_glider_file(path: str | pathlib.Path) -> Tuple[dict, Dict[str, tuple], np.ndarray]:
    """One ANFOG FV01 deployment file as its metadata, its samples and their profile numbers.

    Args:
        path: The NetCDF file.

    Returns:
        ``(deployment, levels, profile)``: the deployment row (the file's attributes),
        ``{name: (values, attrs)}`` per sample (``time`` and every variable on ``TIME``,
        lower-cased; floats float32 with NaN for fill, positions float64, flags int8 with
        :data:`QC_FILL` for fill), and each sample's ``PROFILE`` number (-1 where unset).
        Samples without a valid time are dropped.

    Raises:
        ValueError: The file has no ``TIME`` axis or its units cannot be read.
    """
    import netCDF4

    with netCDF4.Dataset(str(path)) as nc:
        if "TIME" not in nc.variables or "TIME" not in nc.dimensions:
            raise ValueError("no TIME axis")
        attrs = {k: nc.getncattr(k) for k in nc.ncattrs()}
        time_var = nc.variables["TIME"]
        raw = np.ma.filled(np.ma.asarray(time_var[:], dtype="float64"), np.nan).reshape(-1)
        times = decode_time(raw, time_var.getncattr("units"))
        keep = ~np.isnat(times)
        levels: Dict[str, tuple] = {"time": (times[keep], {})}
        if "PROFILE" in nc.variables:
            profile = np.ma.filled(np.ma.asarray(nc["PROFILE"][:], dtype="int64"), -1)
        else:
            profile = np.full(times.size, -1, dtype="int64")
        deployment: dict = {name: "" for name in DEPLOYMENT_TEXT}
        for name in INFO_VARIABLES:
            if name in nc.variables:
                deployment[f"{name.lower()}_info"] = _info(nc[name])
        deployment["sensors"] = "\n\n".join(
            _info(nc[n]) for n in sorted(nc.variables) if re.fullmatch(r"SENSOR\d+", n)
        )
        for name, variable in nc.variables.items():
            if name in NOT_COPIED or variable.dimensions != ("TIME",):
                continue
            if variable.dtype.kind not in "iuf":
                continue
            key = name.lower()
            kept = _kept_attrs(variable)
            if "_quality_control" in name and variable.dtype.kind in "iu":
                variable.set_auto_mask(False)
                fill = (
                    variable.getncattr("_FillValue")
                    if "_FillValue" in variable.ncattrs()
                    else QC_FILL
                )
                values = np.asarray(variable[:]).reshape(-1).astype("int64")
                values[(values == fill) | (values < -128) | (values > 127)] = QC_FILL
                values = values.astype("int8")
                kept["_FillValue"] = QC_FILL
            else:
                variable.set_auto_mask(True)
                data = np.ma.asarray(variable[:]).reshape(-1).astype("float64")
                values = np.ma.filled(data, np.nan)
                if key not in FLOAT64:
                    values = values.astype("float32")
            levels[key] = (values[keep], kept)
    for key in TEXT_ATTRS:
        if key in attrs:
            deployment[key] = _text(attrs[key])
    for key in TIME_ATTRS:
        deployment[key] = _time_attr(attrs[key]) if key in attrs else np.datetime64("NaT", "ns")
    deployment["variables"] = " ".join(n for n in levels if n != "time")
    return deployment, levels, profile.reshape(-1)[keep]


# ---------------------------------------------------------------------------------------
# Assembling a batch.


def split_profiles(profile: np.ndarray) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    """A time-ordered file's samples grouped into profiles.

    Every sample of a positive ``PROFILE`` number is one profile, even where inflexion
    samples (``PROFILE`` 0) interrupt it; each unbroken run of samples numbered 0 or -1
    (between dives) is a profile of its own.

    Returns:
        ``(order, starts, counts)``: the samples' indices grouped by profile (time order
        within a profile, profiles by their first sample), and each profile's first
        position in ``order`` and its length.
    """
    if not profile.size:
        empty = np.array([], "int64")
        return empty, empty, empty
    profile = np.asarray(profile, dtype="int64")
    run = np.concatenate([[0], np.cumsum(np.diff(profile) != 0)])
    # One label per group: the dive number, or a distinct negative label per run between.
    label = np.where(profile > 0, profile, -(run + 1))
    _, first, inverse = np.unique(label, return_index=True, return_inverse=True)
    # Groups ordered by their first sample, samples by time within a group.
    rank = np.argsort(np.argsort(first, kind="stable"), kind="stable")
    order = np.lexsort((np.arange(profile.size), rank[inverse])).astype("int64")
    counts = np.bincount(rank[inverse], minlength=first.size).astype("int64")
    starts = np.concatenate([[0], np.cumsum(counts)[:-1]]).astype("int64")
    return order, starts, counts


def _direction(phase: np.ndarray | None) -> str:
    if phase is None:
        return ""
    values = phase[np.isfinite(phase)]
    descending = int((values == DESCENDING).sum())
    ascending = int((values == ASCENDING).sum())
    if descending == ascending:
        return ""
    return "D" if descending > ascending else "A"


def _fill_for(values: np.ndarray):
    return QC_FILL if values.dtype.kind in "iu" else np.nan


def batch_dataset(
    files: List[Tuple[dict, Dict[str, tuple], np.ndarray]],
    deployment_offset: int,
    profile_offset: int,
    level_offset: int,
) -> xr.Dataset:
    """Several read files as one commit's ``profile``, ``level``, ``deployment`` and ``day``.

    Args:
        files: :func:`read_glider_file` results, with the deployment rows completed.
        deployment_offset: The store's length on ``deployment``.
        profile_offset: The store's length on ``profile``.
        level_offset: The store's length on ``level``.

    Returns:
        Profiles in time order (then by deployment), their levels end to end in that order.
    """
    sizes = [len(levels["time"][0]) for _, levels, _ in files]
    names = list(dict.fromkeys(n for _, levels, _ in files for n in levels))
    level_values: Dict[str, Tuple[np.ndarray, dict]] = {}
    for name in names:
        like, attrs = next(levels[name] for _, levels, _ in files if name in levels)
        dtype = np.result_type(*[lv[name][0].dtype for _, lv, _ in files if name in lv])
        pieces = [
            lv[name][0].astype(dtype, copy=False)
            if name in lv
            else np.full(size, _fill_for(like), dtype=dtype)
            for (_, lv, _), size in zip(files, sizes)
        ]
        level_values[name] = (np.concatenate(pieces), attrs)
    # Profiles of every file, with their sample ranges in the concatenated levels.
    # ``grouped`` lists every sample of the batch, profile by profile; ``start`` and
    # ``count`` locate each profile in it.
    file_start = np.concatenate([[0], np.cumsum(sizes)[:-1]]).astype("int64")
    grouped, starts, counts, numbers, owners = [], [], [], [], []
    for i, ((_, _, profile), first) in enumerate(zip(files, file_start)):
        order, s, c = split_profiles(profile)
        starts.append(s + sum(len(g) for g in grouped))
        grouped.append(order + first)
        counts.append(c)
        numbers.append(profile[order[s]] if s.size else np.array([], "int64"))
        owners.append(np.full(s.size, i, dtype="int32"))
    empty = np.array([], "int64")
    grouped_rows = np.concatenate(grouped) if grouped else empty
    start = np.concatenate(starts) if starts else empty
    count = np.concatenate(counts) if counts else empty
    number = np.concatenate(numbers) if numbers else empty
    owner = np.concatenate(owners) if owners else np.array([], "int32")
    times = level_values["time"][0]
    order = np.lexsort((owner, times[grouped_rows[start]] if start.size else empty))
    start, count, number, owner = start[order], count[order], number[order], owner[order]
    rows = (
        np.concatenate([grouped_rows[a : a + n] for a, n in zip(start, count)])
        if start.size
        else empty
    )
    # The profile's own time and position take the plain names.
    data: Dict[str, xr.Variable] = {
        LEVEL_NAMES.get(name, name): xr.Variable("level", values[rows], attrs)
        for name, (values, attrs) in level_values.items()
    }
    level_time = times[rows]
    new_start = np.concatenate([[0], np.cumsum(count)[:-1]]).astype("int64")
    lat = level_values.get("latitude", (np.full(times.size, np.nan), {}))[0][rows]
    lon = level_values.get("longitude", (np.full(times.size, np.nan), {}))[0][rows]
    phase = level_values.get("phase", (None, {}))[0]
    phase = phase[rows].astype("float64") if phase is not None else None
    with np.errstate(invalid="ignore"):
        mean_lat = np.array(
            [np.nanmean(lat[a : a + n]) if np.isfinite(lat[a : a + n]).any() else np.nan
             for a, n in zip(new_start, count)]
        )  # fmt: skip
        mean_lon = np.array(
            [np.nanmean(lon[a : a + n]) if np.isfinite(lon[a : a + n]).any() else np.nan
             for a, n in zip(new_start, count)]
        )  # fmt: skip
    directions = [
        _direction(phase[a : a + n] if phase is not None else None)
        for a, n in zip(new_start, count)
    ]
    profile_time = level_time[new_start] if count.size else level_time[:0]
    data.update(
        {
            "time": xr.Variable("profile", profile_time),
            "time_end": xr.Variable("profile", level_time[new_start + count - 1] if count.size
                                    else level_time[:0]),
            "latitude": xr.Variable("profile", mean_lat.astype("float64")),
            "longitude": xr.Variable("profile", mean_lon.astype("float64")),
            "profile_number": xr.Variable("profile", number.astype("int32")),
            "direction": xr.Variable("profile", np.array(directions, dtype=object)),
            "deployment_index": xr.Variable("profile", owner + deployment_offset),
            "profile_level_start": xr.Variable("profile", new_start + level_offset),
            "profile_level_count": xr.Variable("profile", count.astype("int64")),
        }
    )  # fmt: skip
    days = profile_time.astype("datetime64[D]").astype(NS)
    day_dates, day_first, day_counts = np.unique(days, return_index=True, return_counts=True)
    data["day_date"] = xr.Variable("day", day_dates)
    data["day_profile_start"] = xr.Variable("day", (profile_offset + day_first).astype("int64"))
    data["day_profile_count"] = xr.Variable("day", day_counts.astype("int64"))
    table = [d for d, _, _ in files]
    for name in DEPLOYMENT_TEXT:
        data[name] = xr.Variable(
            "deployment", np.array([str(d.get(name, "")) for d in table], dtype=object)
        )
    for name in DEPLOYMENT_TIMES:
        data[name] = xr.Variable("deployment", np.array([d.get(name) for d in table], dtype=NS))
    ds = xr.Dataset(data)
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    return ds


def _stored(repo: icechunk.Repository) -> Tuple[set, int, int, int]:
    """``(file, last-modified)`` pairs stored, and the lengths of deployment/profile/level."""
    try:
        group = zarr.open_group(repo.readonly_session("main").store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return set(), 0, 0, 0
    if "file" not in group or "profile_level_count" not in group:
        return set(), 0, 0, 0
    store = xr.open_zarr(repo.readonly_session("main").store, consolidated=False)
    names = [str(n) for n in store["file"].values.tolist()]
    modified = store["s3_last_modified"].values.astype(NS).astype("int64").tolist()
    return (
        set(zip(names, modified)),
        int(group["file"].shape[0]),
        int(group["profile_level_count"].shape[0]),
        int(group["level_time"].shape[0]),
    )


def month_settled(month: str, now: pd.Timestamp | None = None) -> bool:
    """Whether :data:`SETTLE_MONTHS` have passed since the start of ``month``."""
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    return pd.Timestamp(f"{month}-01") + pd.DateOffset(months=SETTLE_MONTHS) <= now


class ImosGlidersProvider(BaseProvider):
    """One month of ANFOG glider deployments into ``bkr/obs/imos_gliders.icechunk``.

    :meth:`fetch` downloads the month's files not yet in the store; :meth:`process` lists
    them; :meth:`write_to_icechunk` reads them in batches of about :data:`BATCH_LEVELS`
    samples and commits each.

    Args:
        config: The configuration; defaults to the process-wide one.
        root: The bucket (:data:`BUCKET_ROOT`) or a local directory laid out like it.
        refresh: Run months already in the ledger again, adding files published since.
        listing: A bucket listing (``key``, ``size``, ``last_modified``) to use instead of
            listing ``root``.
    """

    name = "imos_gliders"
    append_dim = "profile"
    store_prefix = STORE_PREFIX
    names_in_writer = True
    #: Reading is done by write_to_icechunk, a batch at a time.
    guard_memory = False

    def __init__(
        self,
        config=None,
        root: str = BUCKET_ROOT,
        refresh: bool = False,
        listing: pd.DataFrame | None = None,
    ):
        """A provider reading ``root``."""
        super().__init__(config=config)
        self.root = root.rstrip("/")
        self.refresh = refresh
        self._listing = listing
        self._files: pd.DataFrame | None = None
        self._month_files = pd.DataFrame()

    def files(self) -> pd.DataFrame:
        """The glider files of the bucket (:func:`glider_files`), listed once a day."""
        if self._files is not None:
            return self._files
        if self._listing is not None:
            self._files = glider_files(self._listing)
            return self._files
        cache = self.config.data_dir / "imos" / "gliders_listing.parquet"
        fresh = cache.is_file() and (
            pd.Timestamp.now().timestamp() - cache.stat().st_mtime < LISTING_TTL
        )
        if fresh and self.root == BUCKET_ROOT:
            objects = pd.read_parquet(cache)
        else:
            objects = list_objects(self.root)
            logger.info(f"{self.name}: listed {len(objects)} object(s) under {self.root}")
            if self.root == BUCKET_ROOT:
                cache.parent.mkdir(parents=True, exist_ok=True)
                objects.to_parquet(cache.with_suffix(".tmp"), index=False)
                cache.with_suffix(".tmp").replace(cache)
        self._files = glider_files(objects)
        return self._files

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Months not in the ledger (every month with ``refresh``)."""
        if self.refresh:
            return list(desired)
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if f"{naive_utc(it):%Y-%m}" not in done]

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The month's files not yet in the store, downloaded into ``temp_dir``.

        A settled month with nothing left to add is recorded in the ledger here.
        """
        month = f"{naive_utc(it):%Y-%m}"
        files = self.files()
        files = files[files["month"] == month]
        stored = _stored(self.get_icechunk_repo())[0]
        modified = files["last_modified"].astype(NS).astype("int64")
        new = files[[(f, m) not in stored for f, m in zip(files["file"], modified)]]
        new = new.drop_duplicates("file")
        self._month_files = new.set_index("file")
        if new.empty:
            if month_settled(month):
                self._close(month)
            logger.info(f"{self.name}: {month}: {len(files)} file(s), none new")
            return []
        logger.info(f"{self.name}: {month}: {len(new)} new file(s) of {len(files)}")
        uris = [f"{self.root}/{key}" for key in new["key"]]
        if not self.root.startswith("s3://"):
            return uris
        if temp_dir is None:
            raise ValueError("fetch needs a temp_dir to download into")
        paths = download_many(
            uris,
            pathlib.Path(temp_dir) / "imos",
            workers=WORKERS,
            retries=5,
            backoff=5.0,
            storage_options={"anon": True},
        )
        if len(paths) != len(uris):
            raise RuntimeError(f"{self.name}: {month}: {len(uris) - len(paths)} download(s) failed")
        return [str(p) for p in paths]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The month's local files, on ``file``: read by :meth:`write_to_icechunk`."""
        ds = xr.Dataset({"path": ("file", np.array(input_files, dtype=object))})
        ds.attrs["imos_month"] = f"{naive_utc(it):%Y-%m}"
        return ds

    def _batches(self, paths: List[str]) -> Iterable[list]:
        batch, rows = [], 0
        for path in paths:
            name = pathlib.Path(path).name
            try:
                deployment, levels, profile = read_glider_file(path)
            except (OSError, ValueError, KeyError, IndexError) as exc:
                logger.warning(f"{self.name}: skipped unreadable {name}: {exc}")
                continue
            row = self._month_files.loc[name]
            deployment.update(
                file=name,
                s3_key=row["key"],
                glider_type=row["glider_type"],
                s3_last_modified=np.datetime64(pd.Timestamp(row["last_modified"]), "ns"),
            )
            batch.append((deployment, levels, profile))
            rows += len(profile)
            if rows >= BATCH_LEVELS:
                yield batch
                batch, rows = [], 0
        if batch:
            yield batch

    def _close(self, month: str) -> None:
        repo = self.get_icechunk_repo()
        if multidim.ledger(repo) or _stored(repo)[1]:
            multidim.mark_written(repo, month, label=self.name)
            logger.info(f"{self.name}: {month} settled; recorded in the ledger")

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Read the month's files a batch at a time and append each batch in one commit.

        Returns:
            True if rows were written.
        """
        month = processed.attrs["imos_month"]
        wrote = False
        for batch in self._batches([str(p) for p in processed["path"].values]):
            _, n_dep, n_prof, n_level = _stored(repo)
            ds = batch_dataset(batch, n_dep, n_prof, n_level)
            if n_dep == 0:
                ds.attrs.update(STORE_ATTRS)
            keep = [n for n in ds.data_vars if ds[n].dtype.kind in "iuf"]
            multidim.append_partition(repo, ds, None, label=f"{self.name} {month}",
                                      keep_dtypes=keep)  # fmt: skip
            wrote = True
            logger.info(
                f"{self.name}: {month}: wrote {len(batch)} file(s), {ds.sizes['profile']} "
                f"profile(s), {ds.sizes['level']} sample(s)"
            )
        if month_settled(month):
            self._close(month)
        return wrote


def open_imos_gliders(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    latest_only: bool = True,
    dives_only: bool = False,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Profiles starting between two times, with their samples, as a ragged dataset.

    Args:
        start: First profile time, UTC, inclusive.
        end: Last profile time, UTC, exclusive.
        bbox: Keep only profiles whose mean position is in ``(west, south, east, north)``.
        latest_only: Keep only the latest stored copy of each file.
        dives_only: Drop the runs between dives (``profile_number`` 0 or -1).
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``profile`` (sorted by time) and ``level``, with the deployment's
        ``file``, ``deployment_code`` and ``platform_code`` on ``profile``, and
        ``profile_level_start``/``profile_level_count`` giving each profile's samples.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    group = zarr.open_group(session.store, mode="r")
    # Flags keep their int8 99 fill rather than becoming float NaN.
    store = xr.open_zarr(session.store, consolidated=False, mask_and_scale=False)
    days = store["day_date"].values
    wanted = (days >= np.datetime64(start.floor("D"), "ns")) & (days < np.datetime64(end, "ns"))
    first = np.asarray(group["day_profile_start"][:])[wanted]
    count = np.asarray(group["day_profile_count"][:])[wanted]
    rows = np.concatenate(
        [np.arange(a, a + n, dtype="int64") for a, n in zip(first, count)]
        or [np.array([], "int64")]
    )
    profile_vars = [n for n in store.data_vars if store[n].dims == ("profile",)]
    profiles = store[profile_vars].isel(profile=rows).load()
    times = profiles["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    deployments = store[["file", "deployment_code", "platform_code"]].load()
    owner = profiles["deployment_index"].values.astype("int64")
    if latest_only and owner.size:
        names = [str(n) for n in deployments["file"].values.tolist()]
        latest = pd.Series(np.arange(len(names))).groupby(names).transform("max").to_numpy()
        keep &= latest[owner] == owner
    if dives_only:
        keep &= profiles["profile_number"].values > 0
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = profiles["latitude"].values, profiles["longitude"].values
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    order = np.flatnonzero(keep)
    order = order[np.argsort(times[order], kind="stable")]
    profiles = profiles.isel(profile=order)
    starts = profiles["profile_level_start"].values.astype("int64")
    counts = profiles["profile_level_count"].values.astype("int64")
    level_rows = (
        np.concatenate([np.arange(a, a + n, dtype="int64") for a, n in zip(starts, counts)])
        if starts.size
        else np.array([], "int64")
    )
    level_vars = [n for n in store.data_vars if store[n].dims == ("level",)]
    levels = store[level_vars].isel(level=level_rows).load()
    meta = deployments.isel(deployment=profiles["deployment_index"].values.astype("int64"))
    out = xr.merge(
        [profiles.drop_vars("profile_level_start"), levels, meta.rename(deployment="profile")],
        combine_attrs="override",
    )
    out["profile_level_start"] = (
        "profile",
        np.concatenate([[0], np.cumsum(counts)[:-1]]).astype("int64") if counts.size else counts,
    )
    return out


__all__ = [
    "BUCKET_ROOT",
    "FIRST_MONTH",
    "ImosGlidersProvider",
    "SETTLE_MONTHS",
    "STORE_PREFIX",
    "batch_dataset",
    "decode_time",
    "glider_files",
    "list_objects",
    "open_imos_gliders",
    "read_glider_file",
    "split_profiles",
]
