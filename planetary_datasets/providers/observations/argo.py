"""Argo float profiles from the Argo Global Data Assembly Centre (GDAC).

Argo floats drift at depth and profile the upper 2000 m every ~10 days; the GDAC
(``https://data-argo.ifremer.fr``, mirrored at ``s3://argo-gdac-sandbox/pub`` and NCEI)
holds one NetCDF file per float cycle under ``dac/<dac>/<wmo>/profiles/``. Two routes are
copied, each into its own store, because they are different file sets with different
indexes and variables:

* **core** (``bkr/obs/argo.icechunk``): the ``R``/``D`` core profile files listed in
  ``ar_index_global_prof.txt.gz`` (~3.4 million files since 1997). Pressure, temperature,
  salinity (and conductivity where a float sent it), raw and adjusted, with their QC
  flags and adjusted errors. A file can hold several profiles (a primary profile and a
  near-surface or bio sampling scheme); every one is kept.
* **bgc** (``bkr/obs/argo_bgc.icechunk``): the ``SR``/``SD`` synthetic profile files
  listed in ``argo_synthetic-profile_index.txt.gz`` (~0.4 million files since 2002).
  These merge the core and the B (biogeochemical) file of a cycle onto one pressure axis:
  oxygen, nitrate, pH, chlorophyll, backscatter, CDOM, irradiance, ... each raw and
  adjusted with QC, adjusted error, ``<param>_dpres`` (the distance to the level the
  value was measured at) and a per-parameter data mode. Synthetic files are the route
  the Argo BGC community recommends for using BGC data; the B files are not copied.

Argo-on-GTS real-time profiles are already in the OSMC store; these stores add the
delayed-mode (``D``) quality control and the BGC variables.

Layout. Each store is flat, with three growing dimensions written in one commit per
partition, as CF contiguous ragged arrays:

* ``profile`` -- one row per profile: the file's per-profile variables, lower-cased
  (``platform_number``, ``cycle_number``, ``direction``, ``data_mode``, ``juld`` (days
  since 1950 as published), ``latitude``, ``longitude``, ``position_qc``,
  ``profile_<param>_qc``, ``vertical_sampling_scheme``, ...), plus ``time`` (``juld``
  rounded to the second, its stated resolution), ``file`` (path under ``dac/``),
  ``prof_index`` (position in the file), ``file_date_update`` (the file's own
  ``DATE_UPDATE``), ``index_date_update`` and ``ocean`` (from the GDAC index),
  ``station_parameters`` and, for synthetic files, ``<param>_data_mode``. Then
  ``profile_level_count``: the profile's rows on ``level`` (CF ``sample_dimension``).
* ``level`` -- one row per profile level, the profiles end to end: ``pres``, ``temp``,
  ``psal``, ``doxy``, ... with ``_qc``, ``_adjusted``, ``_adjusted_qc``,
  ``_adjusted_error`` (and ``_dpres`` for synthetic files). Values are float32 as
  published, NaN where the file has its fill value; trailing all-fill levels are dropped.
  QC flags are int8: the digit, -1 where the file left it blank (declared fill).
* ``day`` -- one row per partition (and per profile day an update partition touched):
  ``day_date`` (the profile day), ``day_profile_count``, ``day_level_count`` and
  ``day_index_time`` (the GDAC index snapshot the rows came from).

Only counts are stored, never absolute row numbers, so a commit's rows are valid wherever
it lands; :func:`open_argo` takes cumulative sums to find a day's profiles and levels.
Variables a later file introduces (a new BGC sensor) are added to the store with fill
in the earlier rows. Calibration (``SCIENTIFIC_CALIB_*``) and history arrays are not
copied.

Partitions. A **daily** partition is the profiles whose GDAC index ``date`` falls on that
UTC day; it is written once :data:`SETTLE_DAYS` have passed (real-time files reach the
GDAC within a day). The ledger key is ``YYYY-MM-DD``. Index rows without a date (~19,000
core files, mostly profiles whose time could not be determined) cannot be placed and are
skipped.

Revisions. A profile is revised in place on the GDAC: real-time ``R`` files become
delayed-mode ``D`` files months to years later, with a new ``date_update`` in the index.
A daily partition is never rewritten. Instead an **update** partition (ledger key
``updates/YYYY-MM-DD``, run by :class:`ArgoCoreUpdatesProvider` /
:class:`ArgoBGCUpdatesProvider`) takes every index row whose ``date_update`` falls on that
day, keeps those whose profile day is already written but whose ``(file, date_update)``
is not stored, and appends them as new rows under their profile day. Late real-time files
(floats surfacing after months under ice) arrive the same way. The store is therefore
append-only and can hold several versions of a profile; ``file_key`` (the file path with
its ``R``/``D`` prefix removed) and ``index_date_update`` identify them, and
:func:`open_argo` keeps only the latest by default. A profile deleted from the GDAC stays
in the store.

Licence: CC-BY 4.0; cite Argo (2000), Argo float data and metadata from Global Data
Assembly Centre (Argo GDAC), SEANOE, https://doi.org/10.17882/42182.
"""

from __future__ import annotations

import gzip
import io
import pathlib
import re
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Iterable, List

import icechunk
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

#: Authoritative GDAC root (Ifremer, Coriolis). Index and files are refreshed hourly.
HTTPS_ROOT = "https://data-argo.ifremer.fr"
#: Public S3 copy (eu-west-3), synced once a day; indexes are under ``idx/`` there.
S3_ROOT = "s3://argo-gdac-sandbox/pub"
CORE_INDEX = "ar_index_global_prof.txt.gz"
SYNTHETIC_INDEX = "argo_synthetic-profile_index.txt.gz"
CORE_STORE = "bkr/obs/argo.icechunk"
BGC_STORE = "bkr/obs/argo_bgc.icechunk"
#: First profile day of each index.
CORE_FIRST_DAY = "1997-07-28"
BGC_FIRST_DAY = "2002-09-08"
#: Days after a profile day before it is written; real-time files arrive within a day.
SETTLE_DAYS = 3
#: Days after an update day before its update partition runs.
UPDATE_SETTLE_DAYS = 2
#: Seconds a downloaded index is reused before it is fetched again.
INDEX_TTL = 6 * 3600
#: Concurrent file downloads. The files are 20-300 kB each.
WORKERS = 8
#: :meth:`ArgoProvider.fetch`'s input for a settled day with no files.
EMPTY_SOURCE = "empty:"
#: Ledger prefix of update partitions.
UPDATES = "updates/"
#: Seconds in a day, for ``juld``.
DAY_SECONDS = 86400
JULD_EPOCH = np.datetime64("1950-01-01T00:00:00", "ns")
LICENCE = (
    "CC-BY 4.0. Argo (2000). Argo float data and metadata from Global Data Assembly Centre "
    "(Argo GDAC). SEANOE. https://doi.org/10.17882/42182"
)
#: Attributes copied from the source variables.
KEPT_ATTRS = ("long_name", "standard_name", "units", "conventions", "resolution", "comment")
#: Scalar (per-file) variables kept on every profile of the file, as ``file_<name>``.
FILE_VARIABLES = ("DATE_UPDATE", "DATE_CREATION", "FORMAT_VERSION")
#: Per-profile variables that are times in days since 1950, kept as published floats.
JULD_VARIABLES = ("JULD", "JULD_LOCATION")
#: The QC fill: a blank flag.
QC_FILL = -1
FILE_KEY_RE = re.compile(r"^(.*/)S?[RD]([^/]+)$")
DATE_RE = re.compile(rb"^#\s*Date of update\s*:\s*(\d{14})", re.MULTILINE)

DESCRIPTIONS: Dict[str, Dict[str, str]] = {
    "time": {"long_name": "profile time (juld) rounded to the second, UTC"},
    "file": {"long_name": "profile file, relative to the GDAC dac/ directory"},
    "file_key": {"long_name": "file with its R/D data-mode prefix removed: one per cycle"},
    "prof_index": {"long_name": "position of the profile in its file (N_PROF)"},
    "index_date_update": {"long_name": "date_update of the file in the GDAC index, UTC"},
    "ocean": {"long_name": "ocean code from the GDAC index (A, I, P)"},
    "station_parameters": {"long_name": "parameters measured on this profile, space separated"},
    "file_date_update": {"long_name": "DATE_UPDATE of the file, UTC"},
    "file_date_creation": {"long_name": "DATE_CREATION of the file, UTC"},
    "profile_level_count": {
        "long_name": "number of rows of this profile on the level dimension",
        "sample_dimension": "level",
    },
    "day_date": {"long_name": "profile day (GDAC index date) of these rows"},
    "day_profile_count": {"long_name": "rows of this partition on the profile dimension"},
    "day_level_count": {"long_name": "rows of this partition on the level dimension"},
    "day_index_time": {"long_name": "Date of update of the GDAC index the rows came from"},
}


def settled(day: pd.Timestamp, days: int = SETTLE_DAYS, now: pd.Timestamp | None = None) -> bool:
    """Whether ``days`` have passed since ``day``.

    Args:
        day: The profile (or update) day.
        days: Days to wait after it.
        now: The current time; defaults to now.

    Returns:
        True once the day is final enough to write.
    """
    now = naive_utc(pd.Timestamp.now(tz="UTC") if now is None else now)
    return now - naive_utc(day).normalize() >= pd.Timedelta(days, "D")


def index_uri(root: str, name: str) -> str:
    """The GDAC index ``name`` under ``root``: S3 keeps indexes under ``idx/``."""
    return f"{root}/idx/{name}" if root.startswith("s3://") else f"{root}/{name}"


def file_uri(root: str, path: str) -> str:
    """A profile file, given its path relative to ``dac/``."""
    return f"{root}/dac/{path}"


def file_key(path: str) -> str:
    """``path`` with the data-mode prefix of its name removed (``R``, ``D``, ``SR``, ``SD``).

    A real-time file and the delayed-mode file that replaces it share a key.
    """
    match = FILE_KEY_RE.match(path)
    return f"{match.group(1)}{match.group(2)}" if match else path


def _storage_options(uri: str) -> dict | None:
    return {"anon": True} if uri.startswith("s3://") else None


def _stamps(texts: pd.Series) -> pd.Series:
    return pd.to_datetime(texts, format="%Y%m%d%H%M%S", errors="coerce")


def parse_index(raw: bytes) -> tuple[pd.Timestamp | None, pd.DataFrame]:
    """A GDAC profile index (gzipped or not) as its snapshot time and its rows.

    Returns:
        ``(Date of update, frame)``; the frame has ``file``, ``date`` (NaT where the
        index has none), ``ocean`` and ``date_update``, one row per file.
    """
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.csv as pacsv

    data = gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw
    match = DATE_RE.search(data[:4096])
    snapshot = pd.Timestamp(_stamps(pd.Series([match.group(1).decode()]))[0]) if match else None
    skip = 0
    for line in data[:4096].splitlines():
        if not line.startswith(b"#"):
            break
        skip += 1
    columns = ["file", "date", "ocean", "date_update"]
    # Read through Arrow: 3.4 million paths as Python strings took ~1.9 GB at peak.
    table = pacsv.read_csv(
        io.BytesIO(data),
        read_options=pacsv.ReadOptions(skip_rows=skip),
        convert_options=pacsv.ConvertOptions(
            include_columns=columns,
            column_types={c: pa.string() for c in columns},
            strings_can_be_null=False,
        ),
    )
    del data

    def stamps(name: str) -> pd.Series:
        parsed = pc.strptime(
            pc.utf8_trim_whitespace(table[name]), format="%Y%m%d%H%M%S", unit="s",
            error_is_null=True,
        )  # fmt: skip
        return pd.Series(parsed.to_numpy(zero_copy_only=False)).astype("datetime64[ns]")

    out = pd.DataFrame(
        {
            "file": pd.Series(
                pc.utf8_trim_whitespace(table["file"]), dtype=pd.StringDtype("pyarrow")
            ),
            "date": stamps("date"),
            "ocean": table["ocean"].dictionary_encode().to_pandas(),
            "date_update": stamps("date_update"),
        }
    )
    return (None if snapshot is None or pd.isna(snapshot) else snapshot), out


class ArgoIndex:
    """A GDAC profile index, read once per :data:`INDEX_TTL` and kept in memory.

    The compressed index is also kept on disk under ``cache_dir``, so short-lived
    processes (one Dagster run per partition) do not each download it.
    """

    def __init__(self, uri: str, cache_dir: pathlib.Path | None = None, ttl: float = INDEX_TTL):
        """An index read from ``uri``, cached in ``cache_dir`` if given."""
        self.uri = uri
        self.cache_dir = cache_dir
        self.ttl = ttl
        self._loaded: tuple[float, pd.Timestamp | None, pd.DataFrame] | None = None

    def _raw(self) -> bytes:
        cached = None if self.cache_dir is None else self.cache_dir / self.uri.rsplit("/", 1)[-1]
        if cached is not None and cached.is_file():
            if time.time() - cached.stat().st_mtime < self.ttl:
                return cached.read_bytes()
        raw = read_bytes(
            self.uri,
            retries=5,
            backoff=2.0,
            timeout=600,
            storage_options=_storage_options(self.uri),
        )
        if raw is None:
            raise FileNotFoundError(f"argo: index {self.uri} is not available")
        if cached is not None:
            cached.parent.mkdir(parents=True, exist_ok=True)
            part = cached.with_name(cached.name + ".part")
            part.write_bytes(raw)
            part.replace(cached)
        return raw

    def load(self) -> tuple[pd.Timestamp | None, pd.DataFrame]:
        """The index's snapshot time and rows, read again once :attr:`ttl` has passed."""
        if self._loaded is None or time.monotonic() - self._loaded[0] >= self.ttl:
            started = time.monotonic()
            snapshot, frame = parse_index(self._raw())
            undated = int(frame["date"].isna().sum())
            frame = frame.assign(
                day=frame["date"].dt.normalize(), update_day=frame["date_update"].dt.normalize()
            )
            logger.info(
                f"argo: read {len(frame)} index row(s) from {self.uri} (snapshot {snapshot}, "
                f"{undated} without a date) in {time.monotonic() - started:.0f} s"
            )
            self._loaded = (time.monotonic(), snapshot, frame)
        return self._loaded[1], self._loaded[2]

    def files_for_day(self, day: pd.Timestamp) -> tuple[pd.Timestamp | None, pd.DataFrame]:
        """Index rows whose profile ``date`` is on ``day``."""
        snapshot, frame = self.load()
        return snapshot, frame[frame["day"] == naive_utc(day).normalize()]

    def files_updated_on(self, day: pd.Timestamp) -> tuple[pd.Timestamp | None, pd.DataFrame]:
        """Index rows with a profile date whose ``date_update`` is on ``day``."""
        snapshot, frame = self.load()
        rows = frame[(frame["update_day"] == naive_utc(day).normalize()) & frame["day"].notna()]
        return snapshot, rows


# ---------------------------------------------------------------------------------------
# Reading one file.


def _chars(values: np.ndarray) -> np.ndarray:
    """A char array (last axis the characters) as stripped strings."""
    values = np.asarray(values)
    if values.dtype.kind == "S" and values.dtype.itemsize == 1 and values.ndim:
        joined = values.view(f"S{values.shape[-1]}").reshape(values.shape[:-1])
    else:
        joined = values
    return np.array(
        [v.decode("latin-1").strip() if isinstance(v, bytes) else str(v).strip() for v in
         joined.ravel()],
        dtype=object,
    ).reshape(joined.shape)  # fmt: skip


def _single_chars(values: np.ndarray) -> np.ndarray:
    """One character per element (no string axis) as stripped strings."""
    return np.array(
        [v.decode("latin-1").strip() for v in np.asarray(values, dtype="S1").ravel()],
        dtype=object,
    ).reshape(np.shape(values))


def qc_codes(values: np.ndarray) -> np.ndarray:
    """QC characters as int8: the digit, :data:`QC_FILL` for blank, else the char code."""
    flat = np.asarray(values, dtype="S1").ravel()
    codes = flat.view("uint8").astype("int16")
    out = np.where((codes >= 48) & (codes <= 57), codes - 48, codes)
    out = np.where((codes == 32) | (codes == 0), QC_FILL, out)
    return out.astype("int8").reshape(np.shape(values))


def _attrs(variable) -> dict:
    out = {}
    for name in KEPT_ATTRS:
        if name in variable.ncattrs():
            value = variable.getncattr(name)
            out[name] = value.item() if isinstance(value, np.generic) else value
    return out


def _fill(variable):
    return variable.getncattr("_FillValue") if "_FillValue" in variable.ncattrs() else None


def _numeric(variable, values: np.ndarray) -> tuple[np.ndarray, dict]:
    """Floats with fill as NaN; integers as they are with their fill declared."""
    fill = _fill(variable)
    attrs = _attrs(variable)
    values = np.asarray(values)
    if values.dtype.kind == "f":
        values = values.copy()
        if fill is not None:
            values[values == np.asarray(fill, dtype=values.dtype)] = np.nan
        values[np.abs(values) >= 9.9e36] = np.nan  # NetCDF default fill
    elif fill is not None:
        attrs["_FillValue"] = np.asarray(fill).astype(values.dtype).item()
    return values, attrs


def juld_to_time(juld: np.ndarray) -> np.ndarray:
    """Days since 1950-01-01 as datetime64[ns], rounded to the second; NaT for NaN."""
    seconds = np.round(np.asarray(juld, dtype="float64") * DAY_SECONDS)
    out = np.full(seconds.shape, np.datetime64("NaT", "ns"), dtype="datetime64[ns]")
    ok = np.isfinite(seconds)
    out[ok] = JULD_EPOCH + seconds[ok].astype("int64").astype("timedelta64[s]")
    return out


def read_profile_file(raw: bytes, synthetic: bool = False) -> tuple[dict, dict, np.ndarray]:
    """One Argo profile file's per-profile and per-level variables.

    Args:
        raw: The NetCDF file's bytes (NetCDF-3 or NetCDF-4).
        synthetic: Whether it is a synthetic (``S``) file, whose ``PARAMETER_DATA_MODE``
            becomes ``<param>_data_mode``.

    Returns:
        ``(profiles, levels, counts)``: ``{name: (values, attrs)}`` with one value per
        profile; the same with each profile's levels end to end; and each profile's
        number of levels.
    """
    import netCDF4

    with netCDF4.Dataset("argo.nc", memory=raw) as nc:
        nc.set_auto_maskandscale(False)
        nc.set_auto_chartostring(False)
        n_prof = len(nc.dimensions["N_PROF"]) if "N_PROF" in nc.dimensions else 0
        n_levels = len(nc.dimensions["N_LEVELS"]) if "N_LEVELS" in nc.dimensions else 0
        profiles: dict = {}
        per_level: dict = {}
        for name, variable in nc.variables.items():
            dims = variable.dimensions
            key = name.lower()
            if name in FILE_VARIABLES and dims[:1] != ("N_PROF",):
                text = _chars(variable[:])
                value = str(text.item()) if text.size == 1 else ""
                if name.startswith("DATE_"):
                    stamp = _stamps(pd.Series([value]))[0]
                    profiles[f"file_{key}"] = (
                        np.full(n_prof, np.datetime64(stamp, "ns") if pd.notna(stamp) else
                                np.datetime64("NaT", "ns"), dtype="datetime64[ns]"),
                        {},
                    )  # fmt: skip
                else:
                    profiles[f"file_{key}"] = (np.full(n_prof, value, dtype=object), {})
                continue
            if not dims or dims[0] != "N_PROF":
                continue
            values = variable[:]
            if dims == ("N_PROF",):
                if variable.dtype.kind == "S":
                    profiles[key] = (_single_chars(values), _attrs(variable))
                else:
                    profiles[key] = _numeric(variable, values)
            elif len(dims) == 2 and dims[1].startswith("STRING"):
                profiles[key] = (_chars(values), _attrs(variable))
            elif dims == ("N_PROF", "N_LEVELS"):
                if variable.dtype.kind == "S":
                    attrs = _attrs(variable)
                    attrs.update(
                        _FillValue=QC_FILL,
                        flag_meaning="Argo QC flag digit; -1 where blank in the file",
                    )
                    per_level[key] = (qc_codes(values), attrs)
                else:
                    per_level[key] = _numeric(variable, values)
            elif name == "STATION_PARAMETERS":
                params = _chars(values)
                profiles["station_parameters"] = (
                    np.array([" ".join(p for p in row if p) for row in params], dtype=object),
                    {},
                )
                if synthetic and "PARAMETER_DATA_MODE" in nc.variables:
                    modes = _single_chars(nc.variables["PARAMETER_DATA_MODE"][:])
                    for i, row in enumerate(params):
                        for j, param in enumerate(row):
                            if not param:
                                continue
                            column = f"{param.lower()}_data_mode"
                            if column not in profiles:
                                profiles[column] = (np.full(n_prof, "", dtype=object), {})
                            profiles[column][0][i] = modes[i, j]
        # Trailing levels where every value is fill carry nothing.
        valid = np.zeros((n_prof, n_levels), dtype=bool)
        for key, (values, attrs) in per_level.items():
            if key.endswith("_qc"):
                continue
            if values.dtype.kind == "f":
                valid |= ~np.isnan(values)
            elif "_FillValue" in attrs:
                valid |= values != attrs["_FillValue"]
        counts = np.array(
            [int(np.flatnonzero(row)[-1]) + 1 if row.any() else 0 for row in valid], dtype="int32"
        )
        levels = {
            key: (np.concatenate([values[i, : counts[i]] for i in range(n_prof)]) if n_prof else
                  values.reshape(-1)[:0], attrs)
            for key, (values, attrs) in per_level.items()
        }  # fmt: skip
    for key in JULD_VARIABLES:
        if key.lower() in profiles:
            values, attrs = profiles[key.lower()]
            values = values.astype("float64")
            values[values >= 999999.0] = np.nan
            profiles[key.lower()] = (values, attrs)
    if "juld" in profiles:
        profiles["time"] = (juld_to_time(profiles["juld"][0]), {})
    for key in ("latitude", "longitude"):
        if key in profiles:
            values, attrs = profiles[key]
            values = values.astype("float64")
            values[np.abs(values) >= 99999.0] = np.nan
            profiles[key] = (values, attrs)
    return profiles, levels, counts


# ---------------------------------------------------------------------------------------
# Assembling a partition.


def _fill_for(values: np.ndarray, attrs: dict):
    if values.dtype.kind == "f":
        return np.nan
    if values.dtype.kind == "M":
        return np.datetime64("NaT", "ns")
    if values.dtype.kind == "O":
        return ""
    return attrs.get("_FillValue", 0)


def _concat(parts: List[dict], sizes: List[int]) -> dict:
    """Per-file ``{name: (values, attrs)}`` end to end, fill where a file lacks a name."""
    names = list(dict.fromkeys(name for part in parts for name in part))
    out = {}
    for name in names:
        like_values, like_attrs = next(part[name] for part in parts if name in part)
        dtype = np.result_type(*[part[name][0].dtype for part in parts if name in part])
        pieces = []
        for part, size in zip(parts, sizes):
            if name in part:
                pieces.append(part[name][0].astype(dtype, copy=False))
            else:
                pieces.append(np.full(size, _fill_for(like_values, like_attrs), dtype=dtype))
        out[name] = (np.concatenate(pieces) if pieces else like_values[:0], like_attrs)
    return out


#: Variables written in every partition, even when every value is fill.
ALWAYS_WRITTEN = frozenset(
    {"file", "file_key", "prof_index", "index_date_update", "ocean", "profile_level_count",
     "juld", "time", "latitude", "longitude", "data_mode", "pres", "pres_qc"}
)  # fmt: skip


def _drop_all_fill(columns: dict) -> dict:
    """``columns`` without those that are fill throughout (except :data:`ALWAYS_WRITTEN`).

    A float column of nothing but NaN would be created in the store as float16 (the
    narrowest dtype that holds it exactly) and rewritten wider as soon as a real value
    came; left out, it reads as fill in these rows anyway.
    """
    out = {}
    for name, (values, attrs) in columns.items():
        fill = _fill_for(values, attrs)
        if values.dtype.kind == "f":
            empty = bool(np.isnan(values).all())
        elif values.dtype.kind == "M":
            empty = bool(np.isnat(values).all())
        else:
            empty = bool((values == fill).all())
        if name in ALWAYS_WRITTEN or not empty:
            out[name] = (values, attrs)
    return out


def partition_dataset(
    files: List[tuple[pd.Series, tuple[dict, dict, np.ndarray]]],
    day: pd.Timestamp,
    snapshot: pd.Timestamp | None,
) -> xr.Dataset:
    """One profile day's files as ``profile``, ``level`` and ``day`` rows.

    Args:
        files: ``(index row, read_profile_file result)`` per file, in the order to store.
        day: The profile day.
        snapshot: The index's ``Date of update``.
    """
    profile_parts, level_parts, prof_sizes, level_sizes = [], [], [], []
    for row, (profiles, levels, counts) in files:
        n = len(counts)
        extra = {
            "file": (np.full(n, row["file"], dtype=object), {}),
            "file_key": (np.full(n, file_key(row["file"]), dtype=object), {}),
            "prof_index": (np.arange(n, dtype="int16"), {}),
            "index_date_update": (np.full(n, row["date_update"], dtype="datetime64[ns]"), {}),
            "ocean": (np.full(n, row["ocean"], dtype=object), {}),
            "profile_level_count": (counts.astype("int32"), {}),
        }
        profile_parts.append({**extra, **profiles})
        level_parts.append(levels)
        prof_sizes.append(n)
        level_sizes.append(int(counts.sum()))
    profiles = _drop_all_fill(_concat(profile_parts, prof_sizes))
    levels = _drop_all_fill(_concat(level_parts, level_sizes))
    variables = {name: ("profile", values, attrs) for name, (values, attrs) in profiles.items()}
    variables.update({name: ("level", values, attrs) for name, (values, attrs) in levels.items()})
    stamp = np.datetime64("NaT", "ns") if snapshot is None else np.datetime64(snapshot, "ns")
    variables.update(
        {
            "day_date": ("day", np.array([np.datetime64(naive_utc(day).normalize(), "ns")]), {}),
            "day_profile_count": ("day", np.array([sum(prof_sizes)], dtype="int64"), {}),
            "day_level_count": ("day", np.array([sum(level_sizes)], dtype="int64"), {}),
            "day_index_time": ("day", np.array([stamp], dtype="datetime64[ns]"), {}),
        }
    )
    ds = xr.Dataset({name: xr.Variable(dim, values, attrs) for name, (dim, values, attrs) in
                     variables.items()})  # fmt: skip
    for name, attrs in DESCRIPTIONS.items():
        if name in ds:
            ds[name].attrs.update(attrs)
    return ds


def _days_dataset(parts: List[xr.Dataset]) -> xr.Dataset:
    """Several days' :func:`partition_dataset` results as one commit's rows."""
    names = {dim: list(dict.fromkeys(n for p in parts for n in p.variables if p[n].dims == (dim,)))
             for dim in ("profile", "level", "day")}  # fmt: skip
    out = {}
    for dim, keys in names.items():
        dicts = [{n: (p[n].values, dict(p[n].attrs)) for n in keys if n in p} for p in parts]
        sizes = [p.sizes.get(dim, 0) for p in parts]
        for name, (values, attrs) in _concat(dicts, sizes).items():
            out[name] = xr.Variable(dim, values, attrs)
    return xr.Dataset(out)


# ---------------------------------------------------------------------------------------
# Providers.


class ArgoProvider(BaseProvider):
    """One profile day of Argo files into a ragged store (see the module docstring).

    Subclasses pick the route: :class:`ArgoCoreProvider` or :class:`ArgoBGCProvider`.

    Attributes:
        root: GDAC root the index and files are read from (:data:`HTTPS_ROOT` or
            :data:`S3_ROOT`).
        workers: Concurrent file downloads.
    """

    append_dim = "profile"
    #: Written by :func:`multidim.append_partition`, with source names lower-cased.
    names_in_writer = True
    index_name: str
    synthetic: bool = False
    workers = WORKERS
    settle_days = SETTLE_DAYS

    def __init__(self, config=None, root: str = HTTPS_ROOT, index: ArgoIndex | None = None):
        """A provider reading ``root``, through ``index`` or a fresh :class:`ArgoIndex`."""
        super().__init__(config=config)
        self.root = root.rstrip("/")
        self._index = index
        self._rows: Dict[str, pd.Series] = {}
        self._snapshot: pd.Timestamp | None = None

    @property
    def index(self) -> ArgoIndex:
        """The GDAC index this provider partitions by, cached under the data directory."""
        if self._index is None:
            self._index = ArgoIndex(
                index_uri(self.root, self.index_name), cache_dir=self.config.data_dir / "argo"
            )
        return self._index

    def partition_key(self, it: pd.Timestamp) -> str:
        """The ledger entry of the partition at ``it``."""
        return f"{naive_utc(it):%Y-%m-%d}"

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Partitions not in the store's ledger."""
        done = multidim.ledger(self.get_icechunk_repo())
        return [it for it in desired if self.partition_key(it) not in done]

    def _select(self, day: pd.Timestamp) -> pd.DataFrame:
        snapshot, rows = self.index.files_for_day(day)
        self._snapshot = snapshot
        return rows

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The partition's file URIs once it has settled; :data:`EMPTY_SOURCE` if none."""
        day = naive_utc(it).normalize()
        if not settled(day, self.settle_days):
            logger.debug(f"{self.name}: {day:%Y-%m-%d} has not settled yet")
            return []
        rows = self._select(day).sort_values("file", kind="stable")
        self._rows = {file_uri(self.root, row["file"]): row for _, row in rows.iterrows()}
        return list(self._rows) or [EMPTY_SOURCE]

    def _download(self, uri: str) -> bytes | None:
        raw = read_bytes(
            uri, retries=5, backoff=2.0, timeout=120, storage_options=_storage_options(uri)
        )
        if raw is None:
            logger.warning(f"{self.name}: {uri} is listed in the index but not served; skipped")
        return raw

    def _read(self, uris: List[str]) -> List[tuple[pd.Series, tuple]]:
        """Download and read files; a file that cannot be parsed is skipped with a warning.

        A transient download failure raises, so the partition is tried again later.
        """
        with ThreadPoolExecutor(self.workers) as pool:
            raws = list(pool.map(self._download, uris))
        files = []
        # netCDF4/HDF5 is not thread-safe, so files are parsed one at a time.
        for uri, raw in zip(uris, raws):
            if raw is None:
                continue
            try:
                files.append((self._rows[uri], read_profile_file(raw, self.synthetic)))
            except (OSError, ValueError, KeyError, IndexError) as exc:
                logger.warning(f"{self.name}: skipped unreadable {uri}: {exc}")
        if uris and not files:
            raise RuntimeError(f"{self.name}: none of the {len(uris)} file(s) could be read")
        return files

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """Read the day's files into ``profile``, ``level`` and ``day`` rows."""
        day = naive_utc(it).normalize()
        uris = [u for u in input_files if u != EMPTY_SOURCE]
        started = time.monotonic()
        ds = partition_dataset(self._read(uris), day, self._snapshot) if uris else xr.Dataset()
        ds.attrs["argo_partition"] = self.partition_key(it)
        logger.info(
            f"{self.name}: {ds.sizes.get('profile', 0)} profile(s), {ds.sizes.get('level', 0)} "
            f"level(s) from {len(uris)} file(s) for {day:%Y-%m-%d} in "
            f"{time.monotonic() - started:.0f} s"
        )
        return ds

    def store_attrs(self) -> dict:
        """Attributes the store is created with."""
        return {
            "title": f"Argo GDAC {'synthetic (BGC)' if self.synthetic else 'core'} profiles",
            "source": f"{self.root}/dac ({self.index_name})",
            "license": LICENCE,
            "featureType": "profile",
        }

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the partition's rows with its ledger entry.

        Returns:
            True if rows were written; False for an empty partition, recorded or not.
        """
        key = processed.attrs["argo_partition"]
        if processed.sizes.get("profile", 0) == 0:
            # A ledger on an empty group would be replaced by the first append, so an
            # empty partition is recorded only once the store exists.
            if multidim.ledger(repo):
                multidim.mark_written(repo, key, label=self.name)
                logger.info(f"{self.name}: {key} has no profiles; recorded as empty")
            return False
        processed = processed.copy()
        processed.attrs = {**self.store_attrs(), "Conventions": "CF-1.10"}
        return multidim.append_partition(repo, processed, key, label=self.name)


class _UpdatesMixin:
    """Partitions of revised files, by the day of their index ``date_update``."""

    settle_days = UPDATE_SETTLE_DAYS

    def partition_key(self, it: pd.Timestamp) -> str:
        """``updates/YYYY-MM-DD``."""
        return f"{UPDATES}{naive_utc(it):%Y-%m-%d}"

    def _select(self, day: pd.Timestamp) -> pd.DataFrame:
        snapshot, rows = self.index.files_updated_on(day)
        self._snapshot = snapshot
        if rows.empty:
            return rows
        repo = self.get_icechunk_repo()
        done = multidim.ledger(repo)
        rows = rows[[f"{d:%Y-%m-%d}" in done for d in rows["day"]]]
        if rows.empty:
            return rows
        stored = stored_versions(repo, rows["day"].unique())
        new = [
            (file_key(f), int(np.datetime64(u, "ns").view("int64"))) not in stored
            for f, u in zip(rows["file"], rows["date_update"])
        ]
        rows = rows[new]
        logger.info(f"{self.name}: {len(rows)} revised or late file(s) updated on {day:%Y-%m-%d}")
        return rows

    def process(self, input_files, it, temp_dir=None, **kwargs) -> xr.Dataset:
        """The revised files, grouped into one block of rows per profile day."""
        uris = [u for u in input_files if u != EMPTY_SOURCE]
        files = self._read(uris) if uris else []
        by_day: Dict[pd.Timestamp, list] = {}
        for row, parsed in files:
            by_day.setdefault(row["day"], []).append((row, parsed))
        parts = [partition_dataset(by_day[d], d, self._snapshot) for d in sorted(by_day)]
        ds = _days_dataset(parts) if parts else xr.Dataset()
        for name, attrs in DESCRIPTIONS.items():
            if name in ds:
                ds[name].attrs.update(attrs)
        ds.attrs["argo_partition"] = self.partition_key(it)
        logger.info(
            f"{self.name}: {ds.sizes.get('profile', 0)} revised profile(s) over {len(parts)} "
            f"day(s) for {self.partition_key(it)}"
        )
        return ds


def _day_offsets(group: zarr.Group) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """``day_date`` and each day row's first profile row, profile count and first level row."""
    dates = xr.open_zarr(group.store, consolidated=False)["day_date"].values
    prof = np.asarray(group["day_profile_count"][:], dtype="int64")
    lev = np.asarray(group["day_level_count"][:], dtype="int64")
    prof_start = np.concatenate([[0], np.cumsum(prof)[:-1]]) if prof.size else prof
    lev_start = np.concatenate([[0], np.cumsum(lev)[:-1]]) if lev.size else lev
    return dates, prof_start, prof, lev_start


def _ranges(starts: Iterable[int], counts: Iterable[int]) -> np.ndarray:
    pieces = [np.arange(a, a + n, dtype="int64") for a, n in zip(starts, counts)]
    return np.concatenate(pieces) if pieces else np.array([], dtype="int64")


def stored_versions(repo: icechunk.Repository, days: Iterable) -> set:
    """``(file_key, index_date_update)`` of every profile stored under ``days``."""
    try:
        session = repo.readonly_session("main")
        group = zarr.open_group(session.store, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return set()
    if "day_date" not in group:
        return set()
    dates, prof_start, prof_count, _ = _day_offsets(group)
    wanted = np.isin(dates, np.array(list(days), dtype="datetime64[ns]"))
    rows = _ranges(prof_start[wanted], prof_count[wanted])
    if not rows.size:
        return set()
    store = xr.open_zarr(session.store, consolidated=False)
    picked = store[["file_key", "index_date_update"]].isel(profile=rows).load()
    updates = picked["index_date_update"].values.astype("datetime64[ns]").view("int64")
    return set(zip(picked["file_key"].values.tolist(), updates.tolist()))


class ArgoCoreProvider(ArgoProvider):
    """Core ``R``/``D`` profile files, one profile day per partition."""

    name = "argo"
    store_prefix = CORE_STORE
    index_name = CORE_INDEX


class ArgoBGCProvider(ArgoProvider):
    """Synthetic ``SR``/``SD`` (BGC) profile files, one profile day per partition."""

    name = "argo_bgc"
    store_prefix = BGC_STORE
    index_name = SYNTHETIC_INDEX
    synthetic = True


class ArgoCoreUpdatesProvider(_UpdatesMixin, ArgoCoreProvider):
    """Core files revised (or arriving late) on one day, appended to the core store."""

    name = "argo_updates"


class ArgoBGCUpdatesProvider(_UpdatesMixin, ArgoBGCProvider):
    """Synthetic files revised (or arriving late) on one day, appended to the BGC store."""

    name = "argo_bgc_updates"


# ---------------------------------------------------------------------------------------
# Reading the store.


def open_argo(
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    bgc: bool = False,
    latest_only: bool = True,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Profiles between two times, with their levels, as a ragged dataset.

    Only the day rows that can hold such profiles are read.

    Args:
        start: First profile time, UTC, inclusive.
        end: Last profile time, UTC, exclusive.
        bbox: Keep only profiles inside ``(west, south, east, north)``, degrees.
        bgc: Read the synthetic (BGC) store instead of the core one.
        latest_only: Keep only the latest stored version of each file (by
            ``index_date_update``), dropping real-time rows a delayed-mode revision
            replaced.
        repo: The store; defaults to the configured core or BGC store.

    Returns:
        A dataset on ``profile`` and ``level``, sorted by time, with
        ``profile_level_count`` giving each profile's run of levels and
        ``profile_level_start`` its first row on ``level``.
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(BGC_STORE if bgc else CORE_STORE)
    start, end = naive_utc(pd.Timestamp(start)), naive_utc(pd.Timestamp(end))
    session = repo.readonly_session("main")
    group = zarr.open_group(session.store, mode="r")
    store = xr.open_zarr(session.store, consolidated=False)
    dates, prof_start, prof_count, lev_start = _day_offsets(group)
    # A file is filed under its index date; its other profiles can be a little either side.
    wanted = (dates >= np.datetime64(start.floor("D") - pd.Timedelta(1, "D"), "ns")) & (
        dates < np.datetime64(end + pd.Timedelta(1, "D"), "ns")
    )
    rows = _ranges(prof_start[wanted], prof_count[wanted])
    profile_vars = [n for n in store.data_vars if store[n].dims == ("profile",)]
    level_vars = [n for n in store.data_vars if store[n].dims == ("level",)]
    profiles = store[profile_vars].isel(profile=rows).load()
    # Each selected profile's first level row: its day's first level plus the counts of the
    # day's earlier profiles.
    counts_all = profiles["profile_level_count"].values.astype("int64")
    day_of_row = np.repeat(np.arange(int(wanted.sum())), prof_count[wanted])
    before = np.cumsum(counts_all) - counts_all
    day_first = np.concatenate([[0], np.cumsum(prof_count[wanted])[:-1]]).astype("int64")
    first = (
        lev_start[wanted][day_of_row] + before - before[day_first][day_of_row]
        if rows.size
        else rows
    )
    times = profiles["time"].values
    keep = (times >= np.datetime64(start, "ns")) & (times < np.datetime64(end, "ns"))
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = profiles["latitude"].values, profiles["longitude"].values
        keep &= (lat >= south) & (lat <= north) & (lon >= west) & (lon <= east)
    if latest_only and rows.size:
        frame = pd.DataFrame(
            {"key": profiles["file_key"].values, "update": profiles["index_date_update"].values}
        )
        latest = frame.groupby("key")["update"].transform("max")
        keep &= (frame["update"] == latest).to_numpy()
    order = np.flatnonzero(keep)
    order = order[np.argsort(times[order], kind="stable")]
    profiles = profiles.isel(profile=order)
    counts = profiles["profile_level_count"].values.astype("int64")
    level_rows = _ranges(first[order], counts)
    levels = store[level_vars].isel(level=level_rows).load()
    out = xr.merge([profiles, levels], combine_attrs="override")
    out["profile_level_start"] = (
        "profile",
        np.concatenate([[0], np.cumsum(counts)[:-1]]).astype("int64") if counts.size else counts,
    )
    return out


__all__ = [
    "ArgoBGCProvider",
    "ArgoBGCUpdatesProvider",
    "ArgoCoreProvider",
    "ArgoCoreUpdatesProvider",
    "ArgoIndex",
    "BGC_FIRST_DAY",
    "BGC_STORE",
    "CORE_FIRST_DAY",
    "CORE_STORE",
    "SETTLE_DAYS",
    "UPDATE_SETTLE_DAYS",
    "file_key",
    "open_argo",
    "parse_index",
    "read_profile_file",
]
