"""World Ocean Database (WOD) profiles from the NOAA Open Data bucket, one year per partition.

The World Ocean Database is NCEI's archive of quality-controlled ocean profiles, from
1772 to the present, in ``s3://noaa-wod-pds/<year>/wod_<type>_<year>.nc``: one CF ragged
NetCDF per instrument type and year. The types are ``osd`` (bottle, low-resolution CTD
and plankton), ``ctd``, ``xbt``, ``mbt``, ``pfl`` (Argo and other profiling floats),
``gld`` (gliders), ``apb`` (animal-borne), ``mrb`` (moored buoys), ``drb`` (drifting
buoys) and ``uor`` (undulating recorders). ``1800/wod_osd_1800.nc`` holds every bottle
cast before 1900. The surface-only ``wod_surf_all.nc`` is not ingested.

Layout. ``bkr/obs/wod.icechunk``, one group per instrument type (``osd``, ``ctd``, ...),
each with the same layout:

* ``profile``: one row per cast, ordered by time within a year. ``time`` is built from
  ``date`` and ``GMT_time``; ``time_quality`` says how much of it was reported (0 date
  and hour, 1 date only, 2 day or month unknown, set to the 1st). All of WOD's cast
  metadata is kept under its own name (``wod_unique_cast``, ``lat``, ``lon``,
  ``country``, ``Platform``, ``dataset``, ``Bottom_Depth``, the ``<var>_WODprofileflag``
  and ``<var>_Instrument`` fields, ...); ``Primary_Investigator`` joins the cast's
  investigators as ``"name (variable); ..."``. ``profile_level_start`` and
  ``profile_level_count`` point at the cast's rows on ``level``; ``profile_edition`` at
  its row on ``edition``.
* ``level``: one row per depth of each cast: ``z`` with ``z_WODflag``, ``z_origflag``
  and ``z_sigfigs``, and every measured variable (``Temperature``, ``Salinity``,
  ``Oxygen``, ``Pressure``, ``Chlorophyll``, ...) with its ``_sigfigs``, ``_WODflag``
  and ``_origflag``, aligned on ``z``. WOD stores a variable for a cast at every depth
  or not at all, so the alignment is exact; a variable a cast lacks is NaN (flags -1).
* ``day``: ``day_date``, ``day_start``, ``day_count`` (rows on ``profile``) and
  ``day_edition``.
* ``edition``: one row per source file written: ``edition_year``, ``edition_file``,
  ``edition_md5`` and where its rows start on ``profile`` and ``level``.

Plankton (the compound ``plankton`` variable on ``biosets``) is not ingested;
``plankton_row_size`` says how many plankton records a cast has upstream.

Updates. NCEI revises WOD quarterly, rewriting whole year files. The bucket's
``MD5SUMS`` lists every file with its checksum, and the ledger records
``"<year>:<md5>"``, so a rewritten year reads as missing again and is appended as a new
``edition``. :func:`open_wod` reads only the newest edition of each year. Checking for
updates costs one small GET; the Dagster ``wod_updates`` asset does it monthly.

WOD is a US Government work, distributed by NOAA NCEI without restriction. Cite Boyer et
al. (2018), World Ocean Database 2018, NOAA Atlas NESDIS 87.
"""

from __future__ import annotations

import hashlib
import pathlib
import time
from typing import Dict, Iterable, List

import icechunk
import netCDF4
import numpy as np
import pandas as pd
import xarray as xr
import zarr
from loguru import logger
from xarray.backends.zarr import FillValueCoder

from planetary_datasets.base import BaseProvider
from planetary_datasets.common import multidim
from planetary_datasets.common.download import download_one, read_bytes
from planetary_datasets.common.store import STORE_READ_ERRORS
from planetary_datasets.providers.observations._points import naive_utc

BUCKET = "noaa-wod-pds"
BASE_URI = f"s3://{BUCKET}/"
STORAGE_OPTIONS = {"anon": True}
STORE_PREFIX = "bkr/obs/wod.icechunk"
#: Instrument types, each a group of the store.
INSTRUMENTS = ("osd", "ctd", "xbt", "mbt", "pfl", "gld", "apb", "mrb", "drb", "uor")
#: The first year with a file: ``1800`` holds every bottle cast before 1900.
FIRST_YEAR = "1800-01-01"
MD5_TTL = 3600
#: Fill of integer level fields (flags, significant figures) where a cast lacks the variable.
INT_FILL = -1
DIMS = ("profile", "level", "day", "edition")

DERIVED = {
    "time": {
        "long_name": "cast time, UTC, from date and GMT_time",
        "comment": "see time_quality",
    },
    "time_quality": {
        "long_name": "how much of time was reported",
        "flag_values": [0, 1, 2],
        "flag_meanings": "date_and_hour date_only day_or_month_unknown_set_to_1st",
    },
    "Primary_Investigator": {"long_name": "primary investigators as 'name (variable); ...'"},
    "profile_level_start": {"long_name": "first row of this cast on the level dimension"},
    "profile_level_count": {"long_name": "rows of this cast on the level dimension"},
    "profile_edition": {"long_name": "row on the edition dimension of this cast's file"},
    "day_date": {"long_name": "UTC day of this day's casts"},
    "day_start": {"long_name": "first row of this day on the profile dimension"},
    "day_count": {"long_name": "rows of this day on the profile dimension"},
    "day_edition": {"long_name": "row on the edition dimension of these casts' file"},
    "edition_year": {"long_name": "year of the source file (1800 holds all before 1900)"},
    "edition_file": {"long_name": "source file; a newer edition of a year supersedes"},
    "edition_md5": {"long_name": "MD5 of the source file, from the bucket's MD5SUMS"},
    "edition_profile_start": {"long_name": "first row of this file on profile"},
    "edition_profile_count": {"long_name": "rows of this file on profile"},
    "edition_level_start": {"long_name": "first row of this file on level"},
    "edition_level_count": {"long_name": "rows of this file on level"},
}

STORE_ATTRS = {
    "title": "World Ocean Database profiles",
    "source": "https://registry.opendata.aws/noaa-wod/",
    "references": "Boyer et al. (2018), World Ocean Database 2018, NOAA Atlas NESDIS 87",
    "license": "US Government work; NOAA NCEI distributes WOD without restriction.",
}


def parse_md5sums(text: str) -> Dict[str, str]:
    """``{"<year>/wod_<type>_<year>.nc": md5}`` from the bucket's ``MD5SUMS``."""
    out = {}
    for line in text.splitlines():
        parts = line.split()
        if len(parts) == 2:
            out[parts[1].lstrip("*")] = parts[0]
    return out


def file_key(instrument: str, year: int) -> str:
    """The bucket key of one instrument type's file for ``year``."""
    return f"{year}/wod_{instrument}_{year}.nc"


def _strings(values: np.ndarray) -> np.ndarray:
    """A NetCDF char array ``(n, len)`` as ``n`` stripped strings."""
    width = values.shape[1]
    joined = np.ascontiguousarray(values).view(f"S{width}").ravel()
    return np.char.strip(np.char.decode(joined, "latin-1")).astype(object)


def _attrs(var) -> dict:
    out = {}
    for name in var.ncattrs():
        value = var.getncattr(name)
        if isinstance(value, np.ndarray):
            value = value.tolist()
        elif isinstance(value, np.generic):
            value = value.item()
        out[name] = value
    return out


def _numeric(values: np.ndarray, attrs: dict) -> tuple[np.ndarray, dict]:
    """Floats with their fill as NaN; integers with a declared fill (-1 if none)."""
    attrs = dict(attrs)
    fill = attrs.pop("_FillValue", None)
    if values.dtype.kind == "f":
        values = values.astype(values.dtype, copy=True)
        if fill is not None:
            values[values == fill] = np.nan
        return values, attrs
    attrs["_FillValue"] = INT_FILL if fill is None else fill
    return values, attrs


def cast_times(date: np.ndarray, hours: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Cast times from WOD's ``date`` (YYYYMMDD) and ``GMT_time`` (hours), and their quality.

    WOD's own ``time`` is not used: it is garbage for some old casts. A month or day of 0
    is set to the 1st (quality 2); an hour outside 0-24 is left out (quality 1).
    """
    date = np.asarray(date, "int64")
    year, month, day = date // 10000, (date // 100) % 100, date % 100
    quality = np.where((month < 1) | (day < 1), 2, 0)
    month, day = np.clip(month, 1, 12), np.maximum(day, 1)
    frame = pd.DataFrame({"year": year, "month": month, "day": day})
    days = pd.to_datetime(frame, errors="coerce").to_numpy("datetime64[ns]")
    hours = np.asarray(hours, "float64")
    good = np.isfinite(hours) & (hours >= 0) & (hours < 24)
    quality = np.where((quality == 0) & ~good, 1, quality)
    offset = np.where(good, np.round(np.where(good, hours, 0) * 3600.0), 0).astype("int64")
    return days + offset.astype("timedelta64[s]"), quality.astype("int8")


def _block_index(starts: np.ndarray, counts: np.ndarray) -> np.ndarray:
    """Rows ``starts[i] .. starts[i] + counts[i]`` for every ``i``, concatenated."""
    total = int(counts.sum())
    if not total:
        return np.zeros(0, "int64")
    ends = np.cumsum(counts)
    return np.repeat(starts - (ends - counts), counts) + np.arange(total)


def read_wod(path: str | pathlib.Path) -> xr.Dataset:
    """One WOD ragged file as variables on ``profile`` and ``level``, casts ordered by time.

    ``profile_level_start`` counts from the first level of this file.

    Raises:
        ValueError: A variable's rows do not line up with the casts' depths.
    """
    data: dict = {}
    with netCDF4.Dataset(path) as nc:
        nc.set_auto_maskandscale(False)
        variables = nc.variables
        z_rows = variables["z_row_size"][:].astype("int64")
        n_levels = int(z_rows.sum())
        if n_levels != len(nc.dimensions["z_obs"]):
            raise ValueError(f"{path}: z_row_size sums to {n_levels}, not z_obs")
        has_levels = {}
        for name, var in variables.items():
            if name.endswith("_row_size") and name not in ("z_row_size", "plankton_row_size"):
                rows = var[:].astype("int64")
                base = name[: -len("_row_size")]
                if base == "Primary_Investigator":
                    continue
                if np.any((rows != 0) & (rows != z_rows)):
                    raise ValueError(f"{path}: {base} is not aligned on z")
                has_levels[f"{base}_obs"] = np.repeat(rows > 0, z_rows)
        for name, var in variables.items():
            dims = var.dimensions
            if not dims or name in ("time", "z_row_size") or name.startswith("Primary_"):
                continue
            if name.endswith("_row_size") and name != "plankton_row_size":
                continue
            attrs = _attrs(var)
            if dims[0] == "casts":
                if var.dtype == "S1" and len(dims) == 2:
                    data[name] = ("profile", _strings(var[:]), attrs)
                elif len(dims) == 1:
                    values, attrs = _numeric(np.asarray(var[:]), attrs)
                    data[name] = ("profile", values, attrs)
            elif dims == ("z_obs",):
                values, attrs = _numeric(np.asarray(var[:]), attrs)
                data[name] = ("level", values, attrs)
            elif len(dims) == 1 and dims[0] in has_levels:
                values, attrs = _numeric(np.asarray(var[:]), attrs)
                fill = np.nan if values.dtype.kind == "f" else attrs["_FillValue"]
                aligned = np.full(n_levels, fill, dtype=values.dtype)
                aligned[has_levels[dims[0]]] = values
                data[name] = ("level", aligned, attrs)
            elif name != "plankton":
                logger.warning(f"{path}: skipping {name} on {dims}")
        n_casts = z_rows.size
        pis = np.full(n_casts, "", dtype=object)
        if "Primary_Investigator" in variables:
            names = _strings(variables["Primary_Investigator"][:])
            what = _strings(variables["Primary_Investigator_VAR"][:])
            rows = variables["Primary_Investigator_row_size"][:].astype("int64")
            # Some files pad numberofpis past the casts' entries with empty ones
            # (wod_osd_1952: 1013 entries, row sizes summing to 1009).
            used = int(rows.sum())
            if used > len(names) or any(names[used:]) or any(what[used:]):
                raise ValueError(
                    f"{path}: Primary_Investigator_row_size sums to {used}, "
                    f"not the {len(names)} investigators"
                )
            names, what = names[:used], what[:used]
            labels = pd.Series([f"{n} ({w})" if w else n for n, w in zip(names, what)])
            joined = labels.groupby(np.repeat(np.arange(n_casts), rows)).agg("; ".join)
            pis[joined.index.to_numpy()] = joined.to_numpy()
        data["Primary_Investigator"] = ("profile", pis, DERIVED["Primary_Investigator"])
    times, quality = cast_times(data["date"][1], data["GMT_time"][1])
    data["time"] = ("profile", times, DERIVED["time"])
    data["time_quality"] = ("profile", quality, DERIVED["time_quality"])
    ds = xr.Dataset(data)

    order = np.argsort(times, kind="stable")
    old_starts = np.cumsum(z_rows) - z_rows
    counts = z_rows[order]
    ds = ds.isel(profile=order, level=_block_index(old_starts[order], counts))
    ds["profile_level_start"] = ("profile", np.cumsum(counts) - counts)
    ds["profile_level_count"] = ("profile", counts)
    for name in ("profile_level_start", "profile_level_count"):
        ds[name].attrs = dict(DERIVED[name])
    return ds


def to_dataset(
    table: xr.Dataset,
    year: int,
    file_name: str,
    md5: str,
    starts: Dict[str, int],
) -> xr.Dataset:
    """A file's table in the store's layout.

    Args:
        table: From :func:`read_wod`.
        year: The file's year.
        file_name: The bucket key.
        md5: Its checksum.
        starts: The group's lengths on ``profile``, ``level`` and ``edition``.

    Returns:
        Variables on ``profile``, ``level``, ``day`` and ``edition``.
    """
    ds = table.copy()
    edition = starts["edition"]
    n_profiles, n_levels = ds.sizes["profile"], ds.sizes["level"]
    ds["profile_level_start"] = ds["profile_level_start"] + starts["level"]
    ds["profile_edition"] = ("profile", np.full(n_profiles, edition, "int64"))
    days = ds["time"].values.astype("datetime64[D]").astype("datetime64[ns]")
    known = ~np.isnat(days)
    day_dates, first, counts = np.unique(days[known], return_index=True, return_counts=True)
    first = np.flatnonzero(known)[first]
    extra = {
        "day_date": ("day", day_dates),
        "day_start": ("day", (starts["profile"] + first).astype("int64")),
        "day_count": ("day", counts.astype("int64")),
        "day_edition": ("day", np.full(day_dates.size, edition, "int64")),
        "edition_year": ("edition", np.array([year], "int64")),
        "edition_file": ("edition", np.array([file_name], dtype=object)),
        "edition_md5": ("edition", np.array([md5], dtype=object)),
        "edition_profile_start": ("edition", np.array([starts["profile"]], "int64")),
        "edition_profile_count": ("edition", np.array([n_profiles], "int64")),
        "edition_level_start": ("edition", np.array([starts["level"]], "int64")),
        "edition_level_count": ("edition", np.array([n_levels], "int64")),
    }
    ds = ds.assign(extra)
    for name in ["profile_edition", *extra]:
        ds[name].attrs = dict(DERIVED[name])
    ds.attrs = dict(STORE_ATTRS)
    return ds


def _stored(
    repo: icechunk.Repository, group: str
) -> tuple[Dict[str, int], Dict[str, tuple[str, np.dtype, object]]]:
    """The group's lengths on each dimension, and its arrays (dimension, dtype, fill)."""
    sizes = dict.fromkeys(DIMS, 0)
    try:
        node = zarr.open_group(repo.readonly_session("main").store, path=group, mode="r")
    except (*STORE_READ_ERRORS, zarr.errors.GroupNotFoundError):
        return sizes, {}
    arrays = {}
    for name, array in node.arrays():
        dims = tuple(array.metadata.dimension_names or ())
        if dims and dims[0] in sizes:
            sizes[dims[0]] = int(array.shape[0])
            arrays[name] = (dims[0], array.dtype, array.attrs.get("_FillValue"))
    return sizes, arrays


def fill_absent(ds: xr.Dataset, arrays: Dict[str, tuple[str, np.dtype, object]]) -> xr.Dataset:
    """``ds`` with every stored array it lacks, as fill.

    Variables come and go between years. A stored integer array extended without values
    reads as its zarr fill (0), not its declared ``_FillValue``, so they are written out.
    """
    extra = {}
    for name, (dim, dtype, fill) in arrays.items():
        if name in ds.variables:
            continue
        n = ds.sizes.get(dim, 0)
        if dtype.kind in "OUST":
            extra[name] = (dim, np.full(n, "", dtype=object))
        elif dtype.kind == "f":
            extra[name] = (dim, np.full(n, np.nan, dtype))
        else:
            if isinstance(fill, str):
                fill = FillValueCoder.decode(fill, dtype)
            extra[name] = (dim, np.full(n, INT_FILL if fill is None else fill, dtype))
    return ds.assign(extra) if extra else ds


def _md5(path: pathlib.Path) -> str:
    digest = hashlib.md5(usedforsecurity=False)
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 24), b""):
            digest.update(block)
    return digest.hexdigest()


class WODProvider(BaseProvider):
    """One instrument type's year of WOD into its group of ``bkr/obs/wod.icechunk``.

    One writer at a time for the whole store: the Dagster assets share the ``wod``
    concurrency key, as rows point at absolute positions taken before the commit.
    """

    append_dim = "profile"
    store_prefix = STORE_PREFIX
    names_in_writer = True

    def __init__(self, instrument: str, config=None):
        """A provider for ``instrument``, one of :data:`INSTRUMENTS`."""
        if instrument not in INSTRUMENTS:
            raise ValueError(f"unknown WOD instrument type {instrument!r}")
        super().__init__(config=config)
        self.instrument = instrument
        self.name = f"wod_{instrument}"
        self.group = instrument
        self._md5sums: tuple[float, Dict[str, str]] | None = None

    def md5sums(self) -> Dict[str, str]:
        """The bucket's checksums, read at most once per :data:`MD5_TTL`."""
        if self._md5sums is None or time.monotonic() - self._md5sums[0] > MD5_TTL:
            raw = read_bytes(
                BASE_URI + "MD5SUMS", retries=5, backoff=5.0, storage_options=STORAGE_OPTIONS
            )
            if raw is None:
                raise FileNotFoundError(f"{self.name}: could not read {BASE_URI}MD5SUMS")
            self._md5sums = (time.monotonic(), parse_md5sums(raw.decode("utf-8", "replace")))
        return self._md5sums[1]

    def partition_key(self, year: int) -> str | None:
        """``"<year>:<md5>"`` of this type's file for ``year``; None if there is none."""
        md5 = self.md5sums().get(file_key(self.instrument, year))
        return None if md5 is None else f"{year}:{md5}"

    def missing_timesteps(self, desired) -> List[pd.Timestamp]:
        """Years with a file whose current checksum is not in the group's ledger."""
        done = multidim.ledger(self.get_icechunk_repo(), group=self.group)
        out = []
        for it in desired:
            key = self.partition_key(naive_utc(it).year)
            if key is not None and key not in done:
                out.append(it)
        return out

    def fetch(self, it: pd.Timestamp, temp_dir: pathlib.Path | None = None, **kwargs) -> List[str]:
        """The year's file, downloaded and checked; empty if the type has none that year.

        Raises:
            OSError: The download failed, or does not match ``MD5SUMS`` (NCEI is
                replacing it; the next run picks up the new file).
        """
        year = naive_utc(it).year
        key = file_key(self.instrument, year)
        md5 = self.md5sums().get(key)
        if md5 is None:
            logger.debug(f"{self.name}: no file for {year}")
            return []
        dest = pathlib.Path(temp_dir or self.config.data_dir / "wod") / key
        path = download_one(
            BASE_URI + key, dest, retries=5, backoff=10.0, storage_options=STORAGE_OPTIONS
        )
        if path is None:
            raise OSError(f"{self.name}: could not download {BASE_URI + key}")
        if _md5(path) != md5:
            path.unlink(missing_ok=True)
            raise OSError(f"{self.name}: {key} does not match MD5SUMS; it is being replaced")
        return [str(path)]

    def process(
        self,
        input_files: List[str],
        it: pd.Timestamp,
        temp_dir: pathlib.Path | None = None,
        **kwargs,
    ) -> xr.Dataset:
        """The year's casts and levels, casts ordered by time."""
        path = pathlib.Path(input_files[0])
        started = time.monotonic()
        table = read_wod(path)
        year = naive_utc(it).year
        table.attrs.update(
            wod_year=year,
            wod_file=file_key(self.instrument, year),
            wod_md5=self.md5sums().get(file_key(self.instrument, year), ""),
        )
        logger.info(
            f"{self.name}: {table.sizes['profile']} cast(s), {table.sizes['level']} level(s) "
            f"from {path.name} in {time.monotonic() - started:.0f} s"
        )
        return table

    def write_to_icechunk(self, repo: icechunk.Repository, processed: xr.Dataset) -> bool:
        """Append the year's casts, levels, day index and edition row."""
        year = int(processed.attrs.pop("wod_year"))
        file_name = processed.attrs.pop("wod_file")
        md5 = processed.attrs.pop("wod_md5")
        sizes, arrays = _stored(repo, self.group)
        ds = fill_absent(to_dataset(processed, year, file_name, md5, sizes), arrays)
        return multidim.append_partition(
            repo, ds, f"{year}:{md5}", label=self.name, group=self.group
        )


def open_wod(
    instrument: str,
    start,
    end,
    bbox: tuple[float, float, float, float] | None = None,
    variables: Iterable[str] | None = None,
    levels: bool = True,
    repo: icechunk.Repository | None = None,
) -> xr.Dataset:
    """Casts of one instrument type between two times, with their levels.

    Only the newest edition of each year is read, through the ``day`` index.

    Args:
        instrument: One of :data:`INSTRUMENTS`.
        start: First time, UTC, inclusive.
        end: Last time, UTC, exclusive.
        bbox: Keep only casts inside ``(west, south, east, north)``, degrees.
        variables: Variables to return besides ``time``, ``lat``, ``lon`` and ``z``;
            defaults to all.
        levels: Return the ``level`` rows too; ``profile_level_start`` then counts from
            the first returned level.
        repo: The store; defaults to :data:`STORE_PREFIX` under the configured bucket.

    Returns:
        A dataset on ``profile`` (ordered by time) and, with ``levels``, ``level``.
        Values are as stored: floats are NaN where missing, integers carry their fill
        (``_FillValue`` in the attributes, -1 where WOD declares none).
    """
    if repo is None:
        from planetary_datasets.config import get_config

        repo = get_config().icechunk_repo(STORE_PREFIX)
    store = xr.open_zarr(
        repo.readonly_session("main").store,
        group=instrument,
        consolidated=False,
        mask_and_scale=False,
    )
    years = store["edition_year"].values
    newest = pd.Series(np.arange(years.size)).groupby(years).max().to_numpy()
    t0 = np.datetime64(naive_utc(pd.Timestamp(start)), "ns")
    t1 = np.datetime64(naive_utc(pd.Timestamp(end)), "ns")
    days = store["day_date"].values
    wanted = (
        (days >= t0.astype("datetime64[D]").astype("datetime64[ns]"))
        & (days < t1)
        & np.isin(store["day_edition"].values, newest)
    )
    rows = _block_index(
        store["day_start"].values[wanted].astype("int64"),
        store["day_count"].values[wanted].astype("int64"),
    )
    by_dim = {dim: [n for n in store.variables if store[n].dims == (dim,)] for dim in DIMS}
    keep_names = ["time", "lat", "lon", "z", "profile_level_start", "profile_level_count"]
    pick = set(keep_names) | set(
        by_dim["profile"] + by_dim["level"] if variables is None else variables
    )
    profile_names = [n for n in by_dim["profile"] if n in pick]
    profiles = store[profile_names].isel(profile=rows).load()
    times = profiles["time"].values
    keep = (times >= t0) & (times < t1)
    if bbox is not None:
        west, south, east, north = bbox
        lat, lon = profiles["lat"].values, profiles["lon"].values
        inside = (lon >= west) & (lon <= east) if west <= east else (lon >= west) | (lon <= east)
        keep &= (lat >= south) & (lat <= north) & inside
    profiles = profiles.isel(profile=np.flatnonzero(keep))
    profiles = profiles.isel(profile=np.argsort(profiles["time"].values, kind="stable"))
    if not levels:
        return profiles
    starts = profiles["profile_level_start"].values.astype("int64")
    counts = profiles["profile_level_count"].values.astype("int64")
    level_names = [n for n in by_dim["level"] if n in pick]
    level_rows = _block_index(starts, counts)
    out = xr.merge([profiles, store[level_names].isel(level=level_rows).load()])
    out["profile_level_start"] = ("profile", np.cumsum(counts) - counts)
    return out


__all__ = [
    "FIRST_YEAR",
    "INSTRUMENTS",
    "STORE_PREFIX",
    "WODProvider",
    "cast_times",
    "file_key",
    "open_wod",
    "parse_md5sums",
    "read_wod",
    "to_dataset",
]
